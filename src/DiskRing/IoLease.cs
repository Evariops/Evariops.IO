using System.Buffers;
using System.Runtime.InteropServices;

namespace DiskRing;

/// <summary>
/// A ring-owned buffer holding the result of a read. Dispose it to give the buffer back to the ring (an
/// undisposed lease keeps a buffer out of circulation). Dispose exactly once.
/// </summary>
public readonly unsafe struct IoLease : IDisposable
{
    private readonly RingThread? _ring;
    private readonly int _buffer;

    internal IoLease(RingThread ring, int buffer, long offset, int length)
    {
        _ring = ring;
        _buffer = buffer;
        Offset = offset;
        Length = length;
    }

    public long Offset { get; }

    /// <summary>Bytes read (less than requested at end of file).</summary>
    public int Length { get; }

    public Span<byte> Span => _ring is null ? default : new Span<byte>(_ring.BufferPointer(_buffer), Length);

    /// <summary>The same bytes as <see cref="Memory{T}"/>: already pinned, so it can be written back with <see cref="RingFile.WriteAsync"/> without copy.</summary>
    public Memory<byte> Memory => _ring is null ? default : _ring.BufferMemory(_buffer)[..Length];

    public void Dispose() => _ring?.ReleaseBuffer(_buffer);
}

/// <summary>One block of a <see cref="BlockSequence"/>, borrowed until the enumeration moves on.</summary>
public readonly unsafe struct IoBlock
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

    /// <summary>Index of the offset (<see cref="RingFile.ReadManyAsync"/>) or chunk number (<see cref="RingFile.ScanAsync"/>).</summary>
    public int Index { get; }

    public long Offset { get; }

    public int Length { get; }

    public ReadOnlySpan<byte> Span =>
        _chunk is not null ? _chunk.GetSpan()[..Length]
        : _ring is null ? default
        : new ReadOnlySpan<byte>(_ring.BufferPointer(_buffer), Length);

    public ReadOnlyMemory<byte> Memory =>
        _chunk is not null ? _chunk.Memory[..Length]
        : _ring is null ? default
        : _ring.BufferMemory(_buffer)[..Length];
}

/// <summary>
/// 4 KiB-aligned native memory for I/O on unbuffered files. Already pinned: passing it to
/// <see cref="RingFile.ReadAsync(long, Memory{byte}, CancellationToken)"/> or <see cref="RingFile.WriteAsync"/> costs nothing extra.
/// </summary>
public sealed unsafe class RingMemory : MemoryManager<byte>
{
    private byte* _pointer;
    private readonly int _length;

    private RingMemory(int length)
    {
        _pointer = (byte*)NativeMemory.AlignedAlloc((nuint)Math.Max(length, 1), 4096);
        _length = length;
        NativeMemory.Clear(_pointer, (nuint)length);
    }

    /// <summary>Allocates <paramref name="length"/> bytes aligned on 4 KiB. Dispose to free them.</summary>
    public static RingMemory Allocate(int length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        return new RingMemory(length);
    }

    public override Span<byte> GetSpan() => new(_pointer, _length);

    public override MemoryHandle Pin(int elementIndex = 0) => new(_pointer + elementIndex);

    public override void Unpin()
    {
    }

    protected override void Dispose(bool disposing)
    {
        if (_pointer != null)
        {
            NativeMemory.AlignedFree(_pointer);
            _pointer = null;
        }
    }
}
