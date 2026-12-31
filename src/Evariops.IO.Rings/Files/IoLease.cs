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

    /// <summary>
    /// The same bytes as <see cref="Memory{T}"/>: they can be written back with <see cref="RingFile.WriteAsync"/> without copy. Each call makes an object.
    /// </summary>
    /// <remarks>
    /// Await what it was given to before the lease is disposed. An operation that pinned it, as those of this library do, goes on all the same, and nobody else gets the buffer before it
    /// ends. Whatever reads it later than that gets an <see cref="ObjectDisposedException"/>, and never the bytes of another: a socket of .NET does so on a thread of its own, where that
    /// exception ends the process.
    /// </remarks>
    public Memory<byte> Memory => _ring is null ? default : _ring.LeaseMemory(_lease, Length);

    /// <summary>
    /// Gives the buffer back to its ring. Dispose every lease exactly once: a second Dispose (of the lease or of a copy)
    /// throws <see cref="InvalidOperationException"/> and leaves the buffer to whoever has it now.
    /// </summary>
    public void Dispose() => _ring?.ReleaseLease(_lease);
}

/// <summary>
/// One block of <see cref="RingFile.ScanAsync(long, long)"/> or <see cref="RingFile.ReadManyAsync"/>, borrowed until the enumeration moves on: read later, it throws
/// <see cref="ObjectDisposedException"/>.
/// </summary>
public readonly struct IoBlock
{
    private readonly ScanChunk? _chunk; // of the sequence's window
    private readonly int _generation;   // of its lending

    internal IoBlock(ScanChunk chunk, int index, long offset, int length)
    {
        _chunk = chunk;
        _generation = chunk.Generation;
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
    public ReadOnlySpan<byte> Span => _chunk is null ? default : _chunk.Span(_generation, Length);

    /// <summary>
    /// The block's bytes as memory, valid until the enumeration moves on. An operation that is still under way with it then goes on, and nothing is read into that memory before it
    /// ends. Each call makes an object.
    /// </summary>
    public ReadOnlyMemory<byte> Memory => _chunk is null ? default : _chunk.Memory(_generation, Length);
}

/// <summary>
/// 4 KiB-aligned native memory for I/O on unbuffered files. Already pinned: passing it to
/// <see cref="RingFile.ReadAsync(long, Memory{byte}, CancellationToken)"/> or <see cref="RingFile.WriteAsync"/> costs nothing extra.
/// </summary>
public sealed class RingMemory : MemoryManager<byte>
{
    private nint _address;
    private readonly int _length;

    private RingMemory(int length, bool clear)
    {
        _address = RawMemory.AlignedAlloc((nuint)Math.Max(length, 1), 4096);
        _length = length;
        if (clear)
            RawMemory.Clear(_address, (nuint)length);
        Interlocked.Add(ref s_liveBytes, length);
    }

    private static long s_liveBytes;

    /// <summary>Bytes of the blocks allocated and not disposed yet, in the process (RingMetrics).</summary>
    internal static long LiveBytes => Volatile.Read(ref s_liveBytes);

    /// <summary>Allocates <paramref name="length"/> bytes aligned on 4 KiB, cleared. Dispose to free them.</summary>
    public static RingMemory Allocate(int length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        return new RingMemory(length, clear: true);
    }

    /// <summary>
    /// Allocates <paramref name="length"/> bytes aligned on 4 KiB, not cleared: they hold what the allocator had there, this
    /// process's own bytes of before as well as zeros. For memory the caller writes before it reads it, or hands to the
    /// kernel to fill: a read's destination, a pool of I/O buffers taken again without being cleared. Clearing a slab of a
    /// MiB went through each of its pages twice (the fault, then the clear), in the first requests that needed it (the
    /// object store's first GETs, a third of their cycles). Dispose to free them.
    /// </summary>
    public static RingMemory AllocateUninitialized(int length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        return new RingMemory(length, clear: false);
    }

    /// <inheritdoc/>
    public override Span<byte> GetSpan() => RawMemory.Span(Address, _length);

    /// <inheritdoc/>
    public override MemoryHandle Pin(int elementIndex = 0)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)elementIndex, (uint)_length, nameof(elementIndex));
        return RawMemory.Pin(Address + elementIndex);
    }

    // Once it is freed: an exception, where an access at address 0 or a little beyond stopped the process
    private nint Address
    {
        get
        {
            nint address = Volatile.Read(ref _address);
            ObjectDisposedException.ThrowIf(address == 0, this);
            return address;
        }
    }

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

        nint address = Interlocked.Exchange(ref _address, 0); // once, whoever else disposes it now
        if (address != 0)
        {
            RawMemory.AlignedFree(address);
            Interlocked.Add(ref s_liveBytes, -_length);
        }
    }

    // ---- Registration with the rings (Linux: READ_FIXED and WRITE_FIXED, RingThread.RegisterMemory) ----

    /// <summary>The rings this memory is registered with: an array replaced at each change (once per ring at most).</summary>
    private MemoryRegistration[]? _registrations;
    private static readonly MemoryRegistration[] s_disposed = [];
    private int _brought; // 1 once an operation brought this memory to a ring: the next one registers it

    /// <summary>
    /// Ring thread: the index of this memory in <paramref name="ring"/>'s registered buffers, registering it the first
    /// time the ring meets it after its first operation; -1 when the ring cannot register it (that answer is kept too: a
    /// ring asks once), and for the first operation that brings it. A block used once (a read's own buffer, allocated and
    /// freed around it) is never registered: its registration and its removal when it is freed are two system calls, for
    /// the pinning of one operation's pages that a plain read or write does as well. Each GET of the object store
    /// registered the journal read's buffer: 0.35 µs of a request in the system call, and as many again once the locked-
    /// memory limit refused it (the limit read, the refusal's message built).
    /// </summary>
    internal int RegisteredIndex(RingThread ring)
    {
        MemoryRegistration[]? registrations = Volatile.Read(ref _registrations);
        if (registrations is not null)
        {
            foreach (MemoryRegistration registration in registrations)
            {
                if (registration.Ring == ring)
                    return registration.Index;
            }
        }

        if (Volatile.Read(ref _brought) == 0 && Interlocked.CompareExchange(ref _brought, 1, 0) == 0)
            return -1; // its first operation: a plain one

        return Register(ring);
    }

    private int Register(RingThread ring)
    {
        int index = _address != 0 ? ring.RegisterMemory(_address, _length) : -1;
        while (true)
        {
            MemoryRegistration[]? registrations = Volatile.Read(ref _registrations);
            if (registrations == s_disposed)
            {
                if (index >= 0)
                    ring.ForgetMemory(index); // disposed meanwhile (while in use: the caller's bug)
                return -1;
            }

            MemoryRegistration[] grown = registrations is null ? [new(ring, index)] : [.. registrations, new(ring, index)];
            if (Interlocked.CompareExchange(ref _registrations, grown, registrations) == registrations)
                return index;
        }
    }
}

/// <summary>A <see cref="RingMemory"/>'s index among one ring's registered buffers (-1: refused).</summary>
internal readonly record struct MemoryRegistration(RingThread Ring, int Index);
