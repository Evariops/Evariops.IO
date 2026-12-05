using System.Buffers;

namespace Evariops.IO.Rings;

/// <summary>
/// A ring-owned buffer holding the result of a read. Dispose it to give the buffer back to the ring (an
/// undisposed lease keeps a buffer out of circulation). Dispose exactly once.
/// </summary>
public readonly struct IoLease : IDisposable
{
    private readonly RingThread? _ring;
    private readonly int _lease; // the buffer and the generation of its lending (RingThread.LeaseOf)

    internal IoLease(RingThread ring, int lease, int length)
    {
        _ring = ring;
        _lease = lease;
        Length = length;
    }

    /// <summary>Bytes read (less than requested at end of file).</summary>
    public int Length { get; }

    /// <summary>The bytes read, in ring memory. Valid until the lease is disposed: then <see cref="ObjectDisposedException"/>.</summary>
    public Span<byte> Span => _ring is null ? default : RawMemory.Span(_ring.LeaseAddress(_lease), Length);

    /// <summary>The same bytes as <see cref="Memory{T}"/>: already pinned, so it can be written back with <see cref="RingFile.WriteAsync"/> without copy.</summary>
    public Memory<byte> Memory => _ring is null ? default : _ring.LeaseMemory(_lease)[..Length];

    /// <summary>
    /// Gives the buffer back to its ring. Dispose every lease exactly once: a second Dispose (of the lease or of a copy)
    /// throws <see cref="InvalidOperationException"/> and leaves the buffer to whoever has it now.
    /// </summary>
    public void Dispose() => _ring?.ReleaseLease(_lease);
}

/// <summary>One block of <see cref="RingFile.ScanAsync(long, long)"/> or <see cref="RingFile.ReadManyAsync"/>, borrowed until the enumeration moves on.</summary>
public readonly struct IoBlock
{
    private readonly RingThread? _ring;
    private readonly int _buffer;
    private readonly NativeMemoryManager? _chunk; // a chunk of a scan window, instead of a ring buffer

    internal IoBlock(NativeMemoryManager chunk, int index, long offset, int length)
    {
        _chunk = chunk;
        Index = index;
        Offset = offset;
        Length = length;
    }

    internal IoBlock(RingThread ring, int buffer, int index, long offset, int length)
    {
        _ring = ring;
        _buffer = buffer;
        Index = index;
        Offset = offset;
        Length = length;
    }

    /// <summary>Index of the offset (<see cref="RingFile.ReadManyAsync"/>) or chunk number (<see cref="RingFile.ScanAsync(long, long)"/>).</summary>
    public int Index { get; }

    /// <summary>File offset of the block.</summary>
    public long Offset { get; }

    /// <summary>Bytes in the block (less than asked for at the end of the file).</summary>
    public int Length { get; }

    /// <summary>The block's bytes, valid until the enumeration moves on.</summary>
    public ReadOnlySpan<byte> Span =>
        _chunk is not null ? _chunk.GetSpan()[..Length]
        : _ring is null ? default
        : RawMemory.ReadOnlySpan(_ring.BufferAddress(_buffer), Length);

    /// <summary>The block's bytes as memory, valid until the enumeration moves on.</summary>
    public ReadOnlyMemory<byte> Memory =>
        _chunk is not null ? _chunk.Memory[..Length]
        : _ring is null ? default
        : _ring.BufferMemory(_buffer)[..Length];
}

/// <summary>
/// 4 KiB-aligned native memory for I/O on unbuffered files. Already pinned: passing it to
/// <see cref="RingFile.ReadAsync(long, Memory{byte}, CancellationToken)"/> or <see cref="RingFile.WriteAsync"/> costs nothing extra.
/// </summary>
public sealed class RingMemory : MemoryManager<byte>
{
    private nint _address;
    private readonly int _length;

    private RingMemory(int length)
    {
        _address = RawMemory.AlignedAlloc((nuint)Math.Max(length, 1), 4096);
        _length = length;
        RawMemory.Clear(_address, (nuint)length);
    }

    /// <summary>Allocates <paramref name="length"/> bytes aligned on 4 KiB. Dispose to free them.</summary>
    public static RingMemory Allocate(int length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        return new RingMemory(length);
    }

    /// <inheritdoc/>
    public override Span<byte> GetSpan() => RawMemory.Span(_address, _length);

    /// <inheritdoc/>
    public override MemoryHandle Pin(int elementIndex = 0) => RawMemory.Pin(_address + elementIndex);

    /// <inheritdoc/>
    public override void Unpin()
    {
    }

    /// <summary>Frees the native memory.</summary>
    protected override void Dispose(bool disposing)
    {
        if (_address != 0)
        {
            RawMemory.AlignedFree(_address);
            _address = 0;
        }
    }
}
