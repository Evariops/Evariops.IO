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

    /// <summary>Bytes read: fewer than requested when the read crosses the end of the file, 0 when it starts at or past it (then the lease holds no buffer).</summary>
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
        Interlocked.Add(ref s_liveBytes, length);
    }

    private static long s_liveBytes;

    /// <summary>Bytes of the blocks allocated and not disposed yet, in the process (RingMetrics).</summary>
    internal static long LiveBytes => Volatile.Read(ref s_liveBytes);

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

    /// <summary>
    /// Frees the native memory. The rings it was registered with forget it (the kernel keeps its own reference to the
    /// pages until then: freeing them first is safe).
    /// </summary>
    protected override void Dispose(bool disposing)
    {
        MemoryRegistration[]? registrations = Interlocked.Exchange(ref _registrations, s_disposed);
        if (registrations is not null && registrations != s_disposed)
        {
            foreach (MemoryRegistration registration in registrations)
            {
                if (registration.Index >= 0)
                    registration.Ring.ForgetMemory(registration.Index);
            }
        }

        if (_address != 0)
        {
            RawMemory.AlignedFree(_address);
            _address = 0;
            Interlocked.Add(ref s_liveBytes, -_length);
        }
    }

    // ---- Registration with the rings (Linux: READ_FIXED and WRITE_FIXED, RingThread.RegisterMemory) ----

    /// <summary>The rings this memory is registered with: an array replaced at each change (once per ring at most).</summary>
    private MemoryRegistration[]? _registrations;
    private static readonly MemoryRegistration[] s_disposed = [];

    /// <summary>
    /// Ring thread: the index of this memory in <paramref name="ring"/>'s registered buffers, registering it the first
    /// time; -1 when the ring cannot register it (that answer is kept too: a ring asks once).
    /// </summary>
    internal int RegisteredIndex(RingThread ring)
    {
        MemoryRegistration[]? registrations = Volatile.Read(ref _registrations);
        if (registrations is not null)
        {
            foreach (MemoryRegistration registration in registrations)
            {
                if (registration.Ring == ring)
                    return Math.Max(registration.Index, -1);
            }
        }

        return Register(ring);
    }

    private int Register(RingThread ring)
    {
        // Another ring of the pool registered it: its entry is cloned (the same pinned pages, counted once) when the kernel
        // can. Another ring is pinning it right now (rings that start together meet the block at once, and each pinned it
        // for itself): this operation goes without, and the next one clones. Otherwise this ring registers it, saying so
        bool pinnedElsewhere = false;
        foreach (MemoryRegistration other in Volatile.Read(ref _registrations) ?? [])
        {
            if (other.Ring == ring)
                continue;
            if (other.Index >= 0)
            {
                int cloned = ring.CloneMemory(other.Ring, other.Index, _length);
                if (cloned >= 0)
                    return Record(ring, cloned, replace: false);
            }
            else if (other.Index == MemoryRegistration.Pinning)
            {
                pinnedElsewhere = true;
            }
        }

        if (pinnedElsewhere && ring.ClonesMemory)
            return -1; // not recorded: the ring asks again with its next operation on this block

        if (Record(ring, MemoryRegistration.Pinning, replace: false) == -1)
            return -1; // disposed
        int index = _address != 0 ? ring.RegisterMemory(_address, _length) : -1;
        return Record(ring, index, replace: true);
    }

    /// <summary>Records this ring's answer (or replaces its <see cref="MemoryRegistration.Pinning"/> entry): its index, or -1 once disposed.</summary>
    private int Record(RingThread ring, int index, bool replace)
    {
        while (true)
        {
            MemoryRegistration[]? registrations = Volatile.Read(ref _registrations);
            if (registrations == s_disposed)
            {
                if (index >= 0)
                    ring.ForgetMemory(index); // disposed meanwhile (while in use: the caller's bug)
                return -1;
            }

            MemoryRegistration[] next = replace
                ? Array.ConvertAll(registrations!, r => r.Ring == ring ? new MemoryRegistration(ring, index) : r)
                : registrations is null ? [new(ring, index)] : [.. registrations, new(ring, index)];
            if (Interlocked.CompareExchange(ref _registrations, next, registrations) == registrations)
                return index;
        }
    }
}

/// <summary>A <see cref="RingMemory"/>'s index among one ring's registered buffers (-1: refused).</summary>
internal readonly record struct MemoryRegistration(RingThread Ring, int Index)
{
    /// <summary>The ring is registering the block now (its pages being pinned): the others wait for it to clone.</summary>
    public const int Pinning = -2;
}
