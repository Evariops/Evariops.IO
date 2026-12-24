using System.Buffers;
using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>Bytes a connection received, where the kernel put them (a piece of a buffer of its ring), or in a block of the connection's own.</summary>
[SupportedOSPlatform("linux")]
internal class InputSegment : ReadOnlySequenceSegment<byte>
{
    private ReceiveBuffers? _buffers;
    private int _buffer;
    private Block? _block;

    /// <summary>The one received before it, among those the reader has not taken yet (<see cref="RingInput"/>).</summary>
    public InputSegment? Below;

    public int Length;

    public InputSegment? Following => (InputSegment?)Next;

    /// <summary>The position of its end in what the connection received.</summary>
    public long End => RunningIndex + Length;

    /// <summary>Whether it holds a buffer the ring lends to every connection.</summary>
    public bool Borrows => _buffers is not null;

    /// <summary>Bytes at <paramref name="position"/> of what the connection received, in a buffer of the ring.</summary>
    public void Set(Memory<byte> memory, long position, ReceiveBuffers buffers, int buffer)
    {
        Memory = memory;
        Length = memory.Length;
        RunningIndex = position;
        _buffers = buffers;
        _buffer = buffer;
    }

    /// <summary>Bytes received into a block of the connection's own: its first <paramref name="length"/>.</summary>
    public void Set(Block block, int length, long position)
    {
        block.Written = length;
        Memory = block.Filled;
        Length = length;
        RunningIndex = position;
        _block = block;
    }

    public void Append(InputSegment? next) => Next = next;

    /// <summary>Its reader keeps it for longer: its bytes, without the <paramref name="read"/> first, move to a block of its own.</summary>
    public void MoveToOwnBlock(int read, RingThread ring)
    {
        ReadOnlySpan<byte> left = Memory.Span[read..];
        Block block = Block.Rent(left.Length);
        left.CopyTo(block.FreeSpan);
        GiveBack(ring);
        Set(block, left.Length, RunningIndex + read);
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
