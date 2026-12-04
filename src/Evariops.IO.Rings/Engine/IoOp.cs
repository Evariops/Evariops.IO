using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

internal enum OpKind : byte
{
    Read,
    Write,
    Flush,
    ReadScatter,
    WriteGather,
}

/// <summary>
/// One pooled I/O operation and its awaitable. Recycled once its result is read (or by its target), so a
/// steady stream of operations allocates nothing.
/// </summary>
internal sealed class IoOp : RingWorkItem, IValueTaskSource, IValueTaskSource<int>, IValueTaskSource<IoLease>, IPoolCarrier
{
    private IPoolCarrier? _nextCaptive;

    ref IPoolCarrier? IPoolCarrier.NextCaptive => ref _nextCaptive;

    /// <summary>The ring the operation runs on. Set again when an idle operation is rented for another ring (<see cref="OpCache"/>).</summary>
    public RingThread Ring;

    /// <summary>The ring that created it: its index in that ring's registry links it in that ring's shared stack.</summary>
    public readonly RingThread Home;
    public readonly int PoolIndex;

    public RingCompletionCore Core;

    public OpKind Kind;
    public bool WantsBuffer;          // read into a slab buffer of the ring
    public RingFile? File;
    public long Offset;
    public int Length;
    public int Buffer = -1;           // slab buffer, -1 when the caller provides the memory
    public int Slot = -1;             // chunk of a scan window (the memory is then Address)
    public bool Direct;               // completed by a synchronous call on the ring thread (see RingThread.TryDirect)
    public nint Address;              // caller memory when Buffer == -1 (scatter/gather: the segment list)
    public MemoryHandle Pin;
    public bool WriteThrough;
    public int FlushMode;
    public bool AfterPreceding;
    public IOpTarget? Target;
    public int Tag;
    public int Result;                // HRESULT
    public int Bytes;
    public bool Done;
    public int InflightId = -1;
    public CancellationToken CancellationToken;
    public object? Watch;             // the ring's watch of its token (RingThread.Watch): one registration per token and ring

    // Ordering of a flush "after preceding operations" when the engine does not order it (RingThread.TryHoldFlush)
    public long Seq;                  // ring sequence number given when the operation started
    public int Waits;                 // a held flush: operations on its file, started before it, not completed yet
    public bool Released;             // a held flush whose preceding operations have completed

    // Concurrent flushes of a file share one flush (RingThread.TryShareFlush): the flush in flight is the leader; the
    // flushes issued meanwhile wait for the next one, whose leader serves them as its followers (linked by FlushNext)
    public bool FlushLeader;
    public IoOp? FlushFollowers;
    public IoOp? FlushNext;

    /// <summary>What the operation does when its ring takes it from the inbox: start (it was posted by its caller), or the end of a wait for a shared flush.</summary>
    internal enum Posted : byte { Operation, SharedFlushStart, SharedFlushDone }

    private Posted _posted;

    // scatter/gather: segment list (pinned array, reused) and the pins that keep the pages in place
    private ulong[]? _segments;
    private MemoryHandle[]? _pagePins;
    private int _pinned;

    /// <summary>Entries in the segment list: one per page on Windows, one per run of contiguous pages on Linux.</summary>
    public int Segments;

    public IoOp(RingThread ring)
    {
        Ring = ring;
        Home = ring;
        PoolIndex = ring.OpRegistry.Register(this);
    }

    public bool Succeeded => Result >= 0;

    /// <summary>Reads into chunk <paramref name="slot"/> of a scan window.</summary>
    public void UseChunk(ScanWindow window, int slot)
    {
        Slot = slot;
        Address = window.Address(slot);
    }

    /// <summary>
    /// Pins each 4 KiB page and points <see cref="Address"/> at their list: one address per page on Windows
    /// (FILE_SEGMENT_ELEMENT[]); on Linux one iovec per run of pages that follow each other in memory (pages of
    /// one RingMemory block are one iovec, which also keeps the request under the device's segment limit).
    /// </summary>
    public void SetPages(ReadOnlySpan<Memory<byte>> pages)
    {
        bool linux = OperatingSystem.IsLinux();
        int stride = linux ? 2 : 1;
        if (_segments is null || _segments.Length < pages.Length * stride)
        {
            int capacity = Math.Max(16, (int)System.Numerics.BitOperations.RoundUpToPowerOf2((uint)pages.Length));
            _segments = GC.AllocateUninitializedArray<ulong>(capacity * stride, pinned: true);
            _pagePins = new MemoryHandle[capacity];
        }

        int segments = 0;
        for (int i = 0; i < pages.Length; i++)
        {
            if (pages[i].Length != 4096)
                ThrowBadPage(i);
            MemoryHandle pin = pages[i].Pin();
            _pagePins![_pinned++] = pin;
            if ((RawMemory.Address(ref pin) & 4095) != 0)
                ThrowBadPage(i);
            ulong address = (ulong)RawMemory.Address(ref pin);
            if (!linux)
            {
                _segments[segments++] = address;
            }
            else if (segments > 0 && _segments[segments * 2 - 2] + _segments[segments * 2 - 1] == address)
            {
                _segments[segments * 2 - 1] += 4096; // contiguous with the previous run
            }
            else
            {
                _segments[segments * 2] = address;
                _segments[segments * 2 + 1] = 4096;
                segments++;
            }
        }

        Segments = segments;
        Address = RawMemory.AddressOfPinned(_segments);
    }

    private static void ThrowBadPage(int index) =>
        throw new ArgumentException($"Page {index} must be exactly 4096 bytes and 4 KiB-aligned (use RingMemory).");

    public void UnpinPages()
    {
        for (int i = 0; i < _pinned; i++)
        {
            _pagePins![i].Dispose();
            _pagePins[i] = default;
        }

        _pinned = 0;
    }

    /// <summary>An operation requested from outside the ring arrives here, on the ring thread.</summary>
    public override void Execute()
    {
        Note(Ev.Execute);
        if (!Ring.IsCurrent)
            ThrowWrongRing();
        if (File is null)
            ThrowReset();
        if (_posted == Posted.Operation)
            Ring.IssuePosted(this);
        else
            ExecuteShared();
    }

    /// <summary>
    /// Any thread: a flush parked on its ring waiting for a shared flush (it is in no inbox) is posted there to start
    /// (it leads the next flush) or to complete with the leader's <paramref name="status"/>. The operation is its own
    /// work item: nothing is allocated per flush.
    /// </summary>
    internal void PostShared(Posted what, int status)
    {
        _posted = what;
        Result = status; // read by the ring after it takes the inbox (the post's CAS publishes it)
        Ring.Post(this);
    }

    private void ExecuteShared()
    {
        Posted what = _posted;
        _posted = Posted.Operation;
        Ring.Unpark(this);
        if (what == Posted.SharedFlushStart)
            Ring.Issue(this);
        else
            Complete(Result, 0);
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowWrongRing() =>
        throw new InvalidOperationException($"I/O operation of ring {Ring.Index} executed on ring {RingThread.Current?.Index}.");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowReset() =>
        throw new InvalidOperationException($"A reset I/O operation was executed on ring {Ring.Index} (version {Core.Version}). Last reset:{Environment.NewLine}{LastReset}");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowCompletedTwice() =>
        throw new InvalidOperationException($"I/O operation completed twice (ring {Ring.Index}, offset {Offset}).{History()}");

    // Diagnostics for lifetime bugs: EVARIOPS_IO_RINGS_TRACE_OPS=1 records where each operation was last reset, and
    // keeps a cheap history of its last 64 events (event, version, thread, in-flight id).
    internal static readonly bool TraceResets = Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_TRACE_OPS") == "1";
    internal string? LastReset;

    internal enum Ev : byte { Rent = 1, Post, Execute, Start, Complete, OnCompleted, GetResult, Recycle, Pending }

    private readonly long[]? _history = TraceResets ? new long[64] : null;
    private int _historyCount;

    /// <summary>
    /// Records an event when tracing (eight per operation). The test is on a static read-only field, which tiered
    /// compilation turns into a constant: the call disappears. On an instance field it stayed a call wherever the
    /// profile did not inline the whole body.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void Note(Ev e)
    {
        if (TraceResets)
            NoteTraced(e);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void NoteTraced(Ev e)
    {
        if (_history is null)
            return;
        int i = Interlocked.Increment(ref _historyCount) - 1;
        _history[i & 63] = (long)e | ((long)(ushort)Core.Version << 8) | ((long)(Environment.CurrentManagedThreadId & 0xFFFF) << 24)
            | ((long)(ushort)InflightId << 40) | ((long)(RingThread.Current?.Index ?? 0xFF) << 56);
    }

    internal string History()
    {
        if (_history is null)
            return "(set EVARIOPS_IO_RINGS_TRACE_OPS=1 for the history)";
        var lines = new System.Text.StringBuilder();
        int count = Volatile.Read(ref _historyCount);
        for (int i = Math.Max(0, count - 64); i < count; i++)
        {
            long h = _history[i & 63];
            lines.Append($"{Environment.NewLine}  #{i} {(Ev)(h & 0xFF)} v{(ushort)(h >> 8)} thread {(h >> 24) & 0xFFFF} id {(short)((h >> 40) & 0xFFFF)} ring {(h >> 56) & 0xFF}");
        }

        return lines.ToString();
    }

    /// <summary>Ring thread: the operation finished (or could not start).</summary>
    public void Complete(int hr, int bytes)
    {
        Note(Ev.Complete);
        if (Done)
            ThrowCompletedTwice();
        Result = hr;
        Bytes = bytes;
        Done = true;
        Pin.Dispose();
        Pin = default;
        if (_pinned != 0)
            UnpinPages();

        if (Target is { } target)
        {
            target.OnOpCompleted(this);
            return;
        }

        if (TraceResets)
        {
            SignalTraced(hr);
            return;
        }

        if (hr < 0)
            Core.SetException(ToException(), Ring, this);
        else
            Core.SetResult(Ring, this);
    }

    /// <summary>The signal with the operation's history added to a failure (EVARIOPS_IO_RINGS_TRACE_OPS=1): no exception handler on the usual path.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void SignalTraced(int hr)
    {
        try
        {
            if (hr < 0)
                Core.SetException(ToException(), Ring, this);
            else
                Core.SetResult(Ring, this);
        }
        catch (InvalidOperationException e)
        {
            throw new InvalidOperationException(e.Message + History(), e);
        }
    }

    /// <summary>Thread pool: the awaiter's continuation, when the ring handed it over instead of running it inline.</summary>
    void IThreadPoolWorkItem.Execute() => Core.RunQueued();

    public Exception ToException()
    {
        if (Result == HRESULT_OPERATION_ABORTED && CancellationToken.IsCancellationRequested)
            return new OperationCanceledException(CancellationToken);
        return new IoRingException(Result, Offset);
    }

    /// <summary>Clears the operation before it goes back to a pool.</summary>
    public void Reset()
    {
        File = null;
        Target = null;
        Buffer = -1;
        Slot = -1;
        Direct = false;
        Address = 0;
        WantsBuffer = false;
        WriteThrough = false;
        AfterPreceding = false;
        Waits = 0;
        Released = false;
        FlushLeader = false;
        FlushFollowers = null;
        FlushNext = null;
        Segments = 0;
        Done = false;
        Result = 0;
        Bytes = 0;
        Tag = 0;
        CancellationToken = default;
        Watch = null;
        Core.Reset();
    }

    // ---- IValueTaskSource -----------------------------------------------------------------------

    public ValueTaskSourceStatus GetStatus(short token) => Core.GetStatus(token);

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        Note(Ev.OnCompleted);
        Core.OnCompleted(Ring, this, continuation, state, token, flags);
    }

    void IValueTaskSource.GetResult(short token)
    {
        Note(Ev.GetResult);
        Core.ValidateCompleted(token); // a pending operation must never be recycled
        try
        {
            Core.ThrowIfFailed();
        }
        finally
        {
            Ring.Recycle(this);
        }
    }

    int IValueTaskSource<int>.GetResult(short token)
    {
        Note(Ev.GetResult);
        Core.ValidateCompleted(token); // a pending operation must never be recycled
        try
        {
            Core.ThrowIfFailed();
            return Bytes;
        }
        finally
        {
            Ring.Recycle(this);
        }
    }

    IoLease IValueTaskSource<IoLease>.GetResult(short token)
    {
        Note(Ev.GetResult);
        Core.ValidateCompleted(token); // a pending operation must never be recycled
        int buffer = Buffer;
        Buffer = -1;
        try
        {
            if (!Succeeded && buffer >= 0)
                Ring.ReleaseBuffer(buffer);
            Core.ThrowIfFailed();
            return new IoLease(Ring, buffer, Bytes);
        }
        finally
        {
            Ring.Recycle(this);
        }
    }
}

/// <summary>
/// A few idle operations kept by each thread outside the rings. An operation recycled off-ring (its awaiter
/// resumed on the thread pool) is rented again by that thread's next operation, for whatever ring, without
/// touching the ring's shared stack.
/// </summary>
internal static class OpCache
{
    private const int Capacity = 8;

    [ThreadStatic]
    private static Cache? t_cache;

    public static IoOp? TryTake()
    {
        Cache? cache = t_cache;
        if (cache is null || cache.Count == 0)
            return null;
        int i = --cache.Count;
        IoOp op = cache.Ops[i]!;
        cache.Ops[i] = null;
        return op;
    }

    public static bool TryAdd(IoOp op)
    {
        Cache cache = t_cache ??= new Cache();
        if (cache.Count == Capacity)
            return false;
        cache.Ops[cache.Count++] = op;
        return true;
    }

    /// <summary>
    /// The cache of one thread. A ring keeps every operation it created (its registry gives them the index that links
    /// them in its lock-free stack): an operation dropped with the cache of a thread that ended would never be used
    /// again and never be collected. When the thread ends, they go back to their rings.
    /// </summary>
    private sealed class Cache
    {
        public readonly IoOp?[] Ops = new IoOp?[Capacity];
        public int Count;

        ~Cache()
        {
            for (int i = 0; i < Count; i++)
            {
                if (Ops[i] is { } op)
                    op.Home.ReturnShared(op);
            }
        }
    }
}

/// <summary>
/// The flushes of one file and one mode, across the rings: at most one in flight. Flushes issued while it runs wait
/// for the next one, started as soon as it ends: one flush serves them all, and each of them is still started after
/// it was issued, so it covers every write completed before it (RingThread.TryShareFlush).
/// </summary>
/// <remarks>
/// One word, changed by CAS: null when no flush runs, <see cref="Running"/> when one runs and none waits, otherwise
/// the latest flush that waits, on a stack linked by <see cref="IoOp.FlushNext"/>. Flushes push themselves; the leader
/// that ends takes the whole stack (no ABA: nothing else pops).
/// </remarks>
internal sealed class FlushGroup
{
    public static readonly object Running = new();

    public object? State;
}
