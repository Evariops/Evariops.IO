using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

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
