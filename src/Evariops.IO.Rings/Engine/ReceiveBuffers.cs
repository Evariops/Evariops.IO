using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings;

/// <summary>
/// The buffers that the sockets of a ring receive into: the kernel takes one when it has bytes to put there, so a
/// connection that waits for its peer holds none. What it received is read there, without a copy, by whoever reads the
/// connection, on any thread, and the buffer goes back to the kernel once all of it was read.
/// </summary>
/// <remarks>
/// Linux 6.12 fills a buffer with one receive after the other: small requests lie side by side in a few buffers, which stay
/// in the processor's cache, and a body gets a large one. Before, a receive takes a whole buffer, however little it brings:
/// there are more of them, smaller. How many are lent at once follows the need: it doubles when the kernel ran out.
/// </remarks>
internal sealed class ReceiveBuffers
{
    private const int Entries = 256;         // of the ring shared with the kernel (a power of 2), and buffers at most
    private const int PerChunk = 8;          // buffers allocated together
    private const int LargeSize = 64 * 1024; // filled by several receives
    private const int SmallSize = 16 * 1024; // one receive each

    private readonly RingThread _ring;
    private readonly unsafe io_uring_buf* _entries;
    private ushort _tail;
    private readonly int _size;
    private int _wanted;                     // buffers to keep lent to the kernel
    private int _lent;
    private int _count;                      // buffers allocated so far

    private readonly byte[]?[] _chunks = new byte[]?[Entries / PerChunk]; // pinned arrays
    private readonly nint[] _addresses = new nint[Entries / PerChunk];
    private readonly int[] _filled = new int[Entries];                    // bytes the kernel put in the buffer lent
    private readonly int[] _given = new int[Entries];                     // pieces of it handed to readers
    private readonly int[] _back = new int[Entries];                      // those read, given back on the ring's thread...
    private readonly int[] _backElsewhere = new int[Entries];             // ... and on another thread
    private readonly int[] _free = new int[Entries];                      // a stack: the last used first, its bytes still in the cache
    private int _freeCount;
    private readonly int[] _read = new int[Entries];                      // the kernel is done with them, not all their readers
    private int _readCount;

    private unsafe ReceiveBuffers(RingThread ring, nint entries, bool incremental, int size)
    {
        _ring = ring;
        _entries = (io_uring_buf*)entries;
        Incremental = incremental;
        _size = size != 0 ? size : incremental ? LargeSize : SmallSize;
        _wanted = size != 0 ? Entries : incremental ? 2 : 16;
        TopUp();
    }

    /// <summary>Whether one buffer is filled by several receives (Linux 6.12).</summary>
    public bool Incremental { get; }

    /// <summary>The memory of the buffers (diagnostics).</summary>
    public long Bytes => (long)Volatile.Read(ref _count) * _size;

    /// <summary>Ring thread: null when the kernel refuses (its sockets then receive into memory of their own). <paramref name="size"/>: that of a buffer, all of them lent at once; 0, the usual ones.</summary>
    public static unsafe ReceiveBuffers? Create(RingThread ring, UringEngine uring, out string? refusal, int size = 0)
    {
        refusal = null;
        // 256 entries of 16 bytes, on a page of their own: the kernel asks for one of its pages, of 16 or 64 KiB on some arm64 systems.
        // Aligned on 4 KiB, they were refused there 3 times in 4, or 15 in 16, and each connection then kept 64 KiB while it waited
        nuint page = (nuint)Environment.SystemPageSize;
        nint entries = RawMemory.AlignedAlloc(page, page);
        NativeMemory.Clear((void*)entries, page);
        if (uring.RegisterReceiveBuffers(entries, Entries, incremental: true))
            return new ReceiveBuffers(ring, entries, incremental: true, size);
        if (uring.RegisterReceiveBuffers(entries, Entries, incremental: false))
            return new ReceiveBuffers(ring, entries, incremental: false, size);
        refusal = Linux.ErrorMessage(Marshal.GetLastPInvokeError());
        RawMemory.AlignedFree(entries);
        return null;
    }

    /// <summary>Frees what the kernel shared, once it no longer can (the ring is closed). The buffers themselves belong to the collector: a reader may still hold one.</summary>
    public unsafe void Free() => RawMemory.AlignedFree((nint)_entries);

    /// <summary>
    /// Ring thread: where the <paramref name="length"/> bytes of a completion are. Whoever reads them gives the buffer back,
    /// once (<see cref="GiveBack"/>).
    /// </summary>
    public Memory<byte> Take(uint flags, int length, out int buffer)
    {
        buffer = (int)(flags >> Linux.IORING_CQE_BUFFER_SHIFT);
        int at = _filled[buffer];
        _filled[buffer] = at + length;
        _given[buffer]++;
        if ((flags & Linux.IORING_CQE_F_BUF_MORE) == 0)
        {
            _lent--;
            _read[_readCount++] = buffer;
        }

        return MemoryMarshal.CreateFromPinnedArray(_chunks[buffer / PerChunk]!, buffer % PerChunk * _size + at, length);
    }

    /// <summary>Any thread: a piece of the buffer was read.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void GiveBack(int buffer)
    {
        if (_ring.IsCurrent) // not the connection's, which may live on another since it received this
            _back[buffer]++;
        else
            Interlocked.Increment(ref _backElsewhere[buffer]);
    }

    /// <summary>Ring thread, after a batch of completions: lends the kernel as many buffers as it should have.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Refill()
    {
        if (_lent < _wanted)
            TopUp();
    }

    /// <summary>Ring thread: the kernel found no buffer for a receive. False when none can be lent now: all of them are being read.</summary>
    public bool RanOut()
    {
        if (_lent == 0)
            _wanted = Math.Min(_wanted * 2, Entries);
        TopUp();
        return _lent > 0;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void TopUp()
    {
        for (int i = _readCount - 1; i >= 0; i--)
        {
            int buffer = _read[i];
            if (_given[buffer] != _back[buffer] + Volatile.Read(ref _backElsewhere[buffer]))
                continue;
            _read[i] = _read[--_readCount];
            _given[buffer] = _back[buffer] = _backElsewhere[buffer] = _filled[buffer] = 0;
            _free[_freeCount++] = buffer;
        }

        int before = _lent;
        while (_lent < _wanted && (_freeCount > 0 || Allocate()))
            Lend(_free[--_freeCount]);
        if (_lent != before)
        {
            unsafe { Volatile.Write(ref _entries->tail, _tail); } // release: the kernel reads the entries only after it sees the tail
        }
    }

    private bool Allocate()
    {
        if (_count == Entries)
            return false;
        int chunk = _count / PerChunk;
        byte[] memory = GC.AllocateUninitializedArray<byte>(PerChunk * _size, pinned: true); // its pages come when they are written
        _chunks[chunk] = memory;
        unsafe { _addresses[chunk] = (nint)Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(memory)); }
        for (int i = PerChunk - 1; i >= 0; i--)
            _free[_freeCount++] = _count + i;
        Volatile.Write(ref _count, _count + PerChunk);
        return true;
    }

    private unsafe void Lend(int buffer)
    {
        io_uring_buf* entry = &_entries[_tail & (Entries - 1)];
        entry->addr = (ulong)(_addresses[buffer / PerChunk] + buffer % PerChunk * _size); // field by field: the tail lives in the first entry
        entry->len = (uint)_size;
        entry->bid = (ushort)buffer;
        _tail++;
        _lent++;
    }
}
