using System.Buffers;
using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// Bytes a connection received, where the kernel put them (a piece of a buffer of its ring, or of a block), or in a block that is the
/// segment's own.
/// </summary>
[SupportedOSPlatform("linux")]
internal class InputSegment : ReadOnlySequenceSegment<byte>
{
    private ReceiveBuffers? _buffers;
    private int _buffer;
    private Block? _block;
    private bool _isPiece; // what is received next goes on behind it in the block

    /// <summary>The one received before it, among those the reader has not taken yet (<see cref="RingInput"/>).</summary>
    public InputSegment? Below;

    /// <summary>How many those are, with this one.</summary>
    public int Count;

    public int Length;

    public InputSegment? Following => (InputSegment?)Next;

    /// <summary>The position of its end in what the connection received.</summary>
    public long End => RunningIndex + Length;

    /// <summary>Whether it holds more memory than its bytes take: a buffer the ring lends to every connection, or a block that is received into.</summary>
    public bool Borrows => _buffers is not null || PieceOf is not null;

    /// <summary>The block that it is a piece of, and others may be too.</summary>
    public Block? PieceOf => _isPiece ? _block : null;

    /// <summary>Bytes at <paramref name="position"/> of what the connection received, in a buffer of the ring.</summary>
    public void Set(Memory<byte> memory, long position, ReceiveBuffers buffers, int buffer)
    {
        Memory = memory;
        Length = memory.Length;
        RunningIndex = position;
        _buffers = buffers;
        _buffer = buffer;
    }

    /// <summary>
    /// The next <paramref name="length"/> bytes of a block, whose hold it takes over. <paramref name="isPiece"/>: the ring received them
    /// there, and what it receives next may go behind them (<see cref="RingConnection"/>); otherwise the block is its own.
    /// </summary>
    public void Set(Block block, int length, long position, bool isPiece)
    {
        Memory = block.Free[..length];
        block.Written += length;
        Length = length;
        RunningIndex = position;
        _block = block;
        _isPiece = isPiece;
    }

    public void Append(InputSegment? next) => Next = next;

    /// <summary>Its reader keeps it for longer: its bytes, without the <paramref name="read"/> first, move to a block of its own.</summary>
    public void MoveToOwnBlock(int read, RingThread ring)
    {
        ReadOnlySpan<byte> left = Memory.Span[read..];
        Block block = Block.Rent(left.Length);
        left.CopyTo(block.FreeSpan);
        GiveBack(ring);
        Set(block, left.Length, RunningIndex + read, isPiece: false);
    }

    /// <summary>Adds the bytes of the segment that follows to its own block, if they fit.</summary>
    public bool TryAbsorb(InputSegment next)
    {
        if (_block is not { } block || block.Left < next.Length)
            return false;
        next.Memory.Span.CopyTo(block.FreeSpan);
        block.Written += next.Length;
        Length += next.Length;
        Memory = block.Filled;
        return true;
    }

    private void GiveBack(RingThread ring)
    {
        if (_buffers is { } buffers)
        {
            _buffers = null;
            buffers.GiveBack(_buffer, ring.IsCurrent);
        }
        else if (_block is { } block)
        {
            _block = null;
            block.Return();
        }
    }

    /// <summary>Any thread: its bytes were read, their memory goes back.</summary>
    public void Release(RingThread ring)
    {
        GiveBack(ring);
        Memory = default;
        Next = null;
        Below = null;
    }
}
