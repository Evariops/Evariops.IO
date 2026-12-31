using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

// Locals are not cleared on entry: every one is assigned before it is read (C# checks it), and native calls fill the
// structures passed to them. The hot methods cleared tens to hundreds of bytes of stack per call (a completion popped on
// Windows: 24 bytes for each one).
[module: SkipLocalsInit]

namespace Evariops.IO.Rings;

/// <summary>
/// An operation was refused because too many operations already wait for its ring
/// (<see cref="RingPoolOptions.QueueLimit"/>). Nothing was started: the caller can retry later, or shed the
/// request it was serving.
/// </summary>
public sealed class RingOverloadedException : IOException
{
    internal RingOverloadedException(int waiting, int limit)
        : base($"{waiting} operations already wait for this ring (QueueLimit: {limit}).")
    {
    }
}

/// <summary>An I/O operation that the kernel failed. <see cref="Exception.HResult"/> carries the error (a Windows HRESULT, or 0xA000xxxx for an errno of Linux or macOS).</summary>
public sealed class IoRingException : IOException
{
    /// <summary>Creates the exception for an operation at <paramref name="offset"/> that failed with <paramref name="hresult"/>.</summary>
    /// <param name="hresult">The error.</param>
    /// <param name="offset">Where, or -1.</param>
    /// <param name="lost">Whether the file may have lost writes that had completed, and makes nothing durable any more (<see cref="RingFile.FlushAsync(CancellationToken)"/>).</param>
    internal IoRingException(int hresult, long offset, bool lost = false)
        : base(Describe(hresult, offset) + (lost ? LostWrites : ""))
    {
        HResult = hresult;
        Offset = offset;
    }

    private const string LostWrites = " What was written to this file since its last flush that succeeded may be lost, and the system says so only once: nothing makes this RingFile durable any more. Open the file again and write that data again.";

    /// <summary>File offset of the failed operation, or -1 for ring-level failures.</summary>
    public long Offset { get; }

    private static string Describe(int hresult, long offset)
    {
        string reason = Interop.Linux.IsErrnoStatus(hresult)
            ? Interop.Linux.ErrorMessage(hresult & 0xFFFF)
            : Marshal.GetExceptionForHR(hresult)?.Message ?? "unknown error";
        return offset >= 0
            ? $"I/O ring operation at offset {offset} failed (0x{hresult:X8}): {reason}"
            : $"I/O ring call failed (0x{hresult:X8}): {reason}";
    }
}

/// <summary>
/// Read-ahead memory of one sequential scan: a few sector-aligned chunks, owned by the scan while it runs.
/// Scans do not use the ring's lease buffers, so a pool tuned for small random reads still scans in large
/// requests. Each chunk is allocated when first used, at the size the scan asks for then: a scan whose
/// consumer is slower than the device stays at one small chunk in flight, a fast one grows to a few large ones.
/// </summary>
/// <remarks>
/// One owner at a time: the ring thread of the scan that rented it (its consumer hands every chunk back to that
/// thread), then the pool's cache, whose atomic exchanges order the hand-over. Nothing here is shared.
/// </remarks>
internal sealed class ScanWindow
{
    /// <summary>First chunk of a scan that chooses its own chunk size.</summary>
    public const int StartChunk = 128 << 10;

    /// <summary>Largest chunk such a scan grows to (measured: 60 µs of CPU per MiB at 4 MiB, 97 at 1 MiB, 150 at 256 KiB, same throughput).</summary>
    public const int MaxAdaptiveChunk = 4 << 20;

    /// <summary>Largest chunk a caller may ask for.</summary>
    public const int MaxChunk = 8 << 20;

    /// <summary>
    /// A scan whose whole range is at most this long reads it in one request. Started at one chunk of 128 KiB, a file of
    /// 1 MiB took five requests and three or four round trips to the device, one after the other.
    /// </summary>
    public const int WholeRange = 1 << 20;

    private readonly ScanChunk[] _chunks;
    private readonly int[] _free;
    private int _freeCount;
    private int _freed;
    private readonly RingPool? _owner; // counts the window's memory (RingPool.NativeBytes)
    internal long KeptSince;           // when it went to the pool's cache (Stopwatch ticks)

    public ScanWindow(int count, RingPool? owner = null)
    {
        Count = count;
        _owner = owner;
        _chunks = new ScanChunk[count];
        _free = new int[count];
        for (int i = count - 1; i >= 0; i--)
        {
            _chunks[i] = new ScanChunk(owner);
            _free[_freeCount++] = i;
        }
    }

    ~ScanWindow() => Free(); // a scan that was never disposed

    public int Count { get; }

    /// <summary>Bytes currently allocated for this window.</summary>
    public long Bytes
    {
        get
        {
            long total = 0;
            foreach (ScanChunk chunk in _chunks)
                total += chunk.Capacity;
            return total;
        }
    }

    /// <summary>Requests in flight for a chunk size and a read-ahead in bytes: between 4 and 32 requests.</summary>
    public static int DepthFor(int chunkSize, int readAhead) => Math.Clamp(readAhead / chunkSize, 4, 32);

    public nint Address(int slot) => _chunks[slot].Address;

    public ScanChunk Chunk(int slot) => _chunks[slot];

    /// <summary>A free chunk of at least <paramref name="size"/> bytes, if any: chunks the consumer still holds are not free yet.</summary>
    public bool TryTake(int size, out int slot)
    {
        if (_freeCount == 0)
        {
            slot = -1;
            return false;
        }

        slot = _free[_freeCount - 1];
        _chunks[slot].Begin(size);
        _freeCount--; // once it has its memory: an allocation that fails leaves the chunk free
        return true;
    }

    public void Return(int slot)
    {
        if (!_chunks[slot].TryEnd()) // an operation of the consumer's still holds that memory: it is freed as that one ends
            _chunks[slot] = new ScanChunk(_owner);
        _free[_freeCount++] = slot;
    }

    public void Free()
    {
        if (Interlocked.Exchange(ref _freed, 1) != 0)
            return;
        foreach (ScanChunk chunk in _chunks)
            chunk.Free();
        GC.SuppressFinalize(this);
    }
}

/// <summary>
/// The memory of one block of a scan or of a read of many, lent to its consumer until the enumeration moves on (<see cref="Lending"/>). Its window alone
/// lends it; whoever holds it last frees it, when the window has let it go.
/// </summary>
/// <param name="owner">Counts the memory.</param>
internal sealed class ScanChunk(RingPool? owner)
{
    private int _state;
    private const int AllBits = (1 << 20) - 1;

    public nint Address { get; private set; }

    public int Capacity { get; private set; }

    /// <summary>Of the lending that lasts.</summary>
    public int Generation => Lending.Generation(Volatile.Read(ref _state));

    /// <summary>Its window lends it, with room for <paramref name="size"/> bytes.</summary>
    public void Begin(int size)
    {
        if (Capacity < size)
        {
            FreeMemory(); // nothing in its place meanwhile: an allocation that fails must leave neither memory freed twice nor a size without it
            RaceWindow.At(RaceWindow.ChunkAllocating);
            Address = LargeBuffers.Allocate((nuint)size);
            Capacity = size;
            owner?.AddNativeBytes(size);
        }

        Lending.Begin(ref _state);
    }

    /// <summary>Its window takes it back. False when an operation holds it still: it is that one's then.</summary>
    public bool TryEnd()
    {
        Lending.TryEnd(ref _state, Generation, AllBits, out bool isFree, out _);
        return isFree;
    }

    /// <summary>Its window is over.</summary>
    public void Free()
    {
        if (TryEnd())
            FreeMemory();
    }

    private void FreeMemory()
    {
        LargeBuffers.Free(Address, (nuint)Capacity);
        owner?.AddNativeBytes(-Capacity);
        (Address, Capacity) = (0, 0);
    }

    private void ThrowUnlessLent(int generation)
    {
        if (!Lending.Is(Volatile.Read(ref _state), generation, AllBits))
            ThrowMovedOn();
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowMovedOn() => throw new ObjectDisposedException(nameof(IoBlock), "The enumeration has moved on: the memory of this block has other bytes. Copy those that are to outlive it.");

    public Span<byte> Span(int generation, int length)
    {
        ThrowUnlessLent(generation);
        return RawMemory.Span(Address, length);
    }

    public Memory<byte> Memory(int generation, int length)
    {
        ThrowUnlessLent(generation);
        return LentMemoryManager.Of(new MemoryOfBlock(this, generation, length), length);
    }

    private sealed class MemoryOfBlock(ScanChunk chunk, int generation, int length) : LentMemoryManager
    {
        public override Span<byte> GetSpan() => chunk.Span(generation, length);

        public override MemoryHandle Pin(int elementIndex = 0)
        {
            ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)elementIndex, (uint)length, nameof(elementIndex));
            if (!Lending.TryPin(ref chunk._state, generation, AllBits))
                ThrowMovedOn();
            return RawMemory.Pin(chunk.Address + elementIndex, this);
        }

        public override void Unpin()
        {
            if (Lending.Unpin(ref chunk._state, out _))
                chunk.FreeMemory();
        }
    }
}

/// <summary>
/// Memory for large I/O (scan chunks, writer buffers). On Linux a block of 2 MiB or more is aligned on 2 MiB and
/// asked to be backed by transparent huge pages (honoured in the usual "madvise" mode): a 4 MiB read then pins
/// 2 pages and maps 2 segments instead of 1,024.
/// </summary>
/// <remarks>
/// On Linux it is mapped for itself, and unmapped when freed. The allocator of glibc does that too for large blocks, until
/// the first of them is freed: it then keeps blocks up to that size, 32 MiB at most, in heaps that seldom shrink. A process
/// that scanned files in bursts stayed at 205 MiB for 43 MiB of buffers.
/// </remarks>
internal static class LargeBuffers
{
    private const nuint HugePage = 2 << 20;

    /// <param name="size">In bytes.</param>
    /// <param name="huge">From 2 MiB: in huge pages where the system allows it.</param>
    public static nint Allocate(nuint size, bool huge = true)
    {
        if (!OperatingSystem.IsLinux() || size < Mapped)
            return RawMemory.AlignedAlloc(size, 4096);
        if (size < HugePage || !huge)
            return Map(size);

        // Room to align it, the rest unmapped at once
        nuint length = Pages(size);
        nint room = Map(length + HugePage);
        nint memory = (nint)(((nuint)room + HugePage - 1) & ~(HugePage - 1));
        nuint before = (nuint)(memory - room);
        if (before > 0)
            Interop.Linux.munmap(room, before);
        Interop.Linux.munmap(memory + (nint)length, HugePage - before);
        Interop.Linux.madvise(memory, size & ~(HugePage - 1), Interop.Linux.MADV_HUGEPAGE);
        return memory;
    }

    /// <summary>Frees memory from <see cref="Allocate"/>, given its size; 0 is ignored.</summary>
    public static void Free(nint memory, nuint size)
    {
        if (!OperatingSystem.IsLinux() || size < Mapped)
            RawMemory.AlignedFree(memory);
        else if (memory != 0)
            Interop.Linux.munmap(memory, Pages(size));
    }

    private const nuint Mapped = 128 << 10; // below, the allocator's own heaps

    private static nuint Pages(nuint size) => (size + 4095) & ~(nuint)4095;

    private static nint Map(nuint size)
    {
        nint memory = Interop.Linux.mmap(0, Pages(size), Interop.Linux.PROT_READ | Interop.Linux.PROT_WRITE,
            Interop.Linux.MAP_PRIVATE | Interop.Linux.MAP_ANONYMOUS, -1, 0);
        return memory != Interop.Linux.MAP_FAILED ? memory : throw new OutOfMemoryException();
    }
}

/// <summary>
/// The one place where an address becomes memory: native allocations, spans over them, pins of them. The rest of the
/// library carries addresses as <see cref="nint"/>, the same machine word as a pointer, and never dereferences them.
/// Each method is one expression, inlined: the code generated is that of the pointer code it replaces.
/// </summary>
/// <remarks>
/// Nothing here checks an address: a span over memory that was freed, or over the wrong length, is still a bug. What
/// this buys is a short list of places to read when looking for one. Memory that the kernel reads or writes after the
/// call that handed it over must stay allocated until the operation completes (see the engines' Dispose).
/// </remarks>
internal static class RawMemory
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint AlignedAlloc(nuint size, nuint alignment)
    {
        unsafe { return (nint)NativeMemory.AlignedAlloc(size, alignment); }
    }

    /// <summary>Frees memory from <see cref="AlignedAlloc"/>; 0 is ignored.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void AlignedFree(nint address)
    {
        unsafe { NativeMemory.AlignedFree((void*)address); }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint AllocZeroed(nuint size)
    {
        unsafe { return (nint)NativeMemory.AllocZeroed(size); }
    }

    /// <summary>Frees memory from <see cref="AllocZeroed"/>; 0 is ignored.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void Free(nint address)
    {
        unsafe { NativeMemory.Free((void*)address); }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void Clear(nint address, nuint length)
    {
        unsafe { NativeMemory.Clear((void*)address, length); }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static Span<byte> Span(nint address, int length)
    {
        unsafe { return new Span<byte>((void*)address, length); }
    }

    /// <summary>The address a pin holds.</summary>
    /// <remarks>By ref, not in: MemoryHandle is not a readonly struct, and reading it through an in parameter copies it first.</remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint Address(ref MemoryHandle pin)
    {
        unsafe { return (nint)pin.Pointer; }
    }

    /// <summary>The address of the first element of an array allocated on the pinned heap (GC.AllocateArray with pinned: true): it never moves.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint AddressOfPinned<T>(T[] array) where T : unmanaged
    {
        unsafe { return (nint)Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(array)); }
    }

    /// <summary>A pin of native memory: nothing to release.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static MemoryHandle Pin(nint address)
    {
        unsafe { return new MemoryHandle((void*)address); }
    }

    /// <summary>A pin of native memory that <paramref name="holder"/> is told the end of.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static MemoryHandle Pin(nint address, IPinnable holder)
    {
        unsafe { return new MemoryHandle((void*)address, pinnable: holder); }
    }
}
