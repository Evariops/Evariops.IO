using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using DiskRing.Interop;
using static DiskRing.Interop.Native;

namespace DiskRing;

/// <summary>
/// One executor: a dedicated thread that owns one I/O ring. Code running on it (continuations of its
/// own operations, bodies passed to <see cref="RingPool.Run{T}(Func{ValueTask{T}})"/>) issues operations
/// directly into the ring; any other thread goes through the inbox.
/// </summary>
/// <remarks>
/// One turn of the loop: drain the inbox, reap completions (which resumes awaiters inline, and they
/// issue new operations), submit everything built during the turn in one syscall, then sleep on
/// "completion OR inbox" when there is nothing left to do.
/// </remarks>
internal sealed unsafe class RingThread
{
    private const nuint CancelUserData = 0xFFFF_FFFE; // above any in-flight id
    private const int CancelReserve = 8;

    [ThreadStatic]
    private static RingThread? t_current;

    private readonly RingEngine _engine;
    private readonly RingSynchronizationContext _context;
    private readonly Thread _thread;
    private readonly int _depth;
    private readonly int _submitBatch;
    private readonly long _spinTicks;
    private readonly bool _batchedWaits;
    private readonly nint _pinMask;

    // Adaptive resumption: inline continuations of awaiters that are not bound to this ring
    private const int InlineBackoff = 100; // an overrun of d suspends inlining for 100 d: at most ~1 % of the ring's time
    private const int OverrunFactor = 4;   // a continuation is an overrun beyond 4 budgets (a preemption or a DPC is not one)
    private readonly long _inlineBudget;   // Stopwatch ticks per turn
    private readonly long _poolStallTicks; // handed-over continuations not started for this long: the thread pool is stuck
    private long _inlineStamp;             // last timestamp taken in this turn (0: none yet)
    private long _inlineTurnStart;
    private long _noInlineUntil;
    private long _shedRun;                 // handed-over continuations started by the thread pool (written by its threads)
    private long _shedRunSeen;
    private long _shedProgressStamp;
    private bool _poolStalled;
    private int _buffersWanted;            // operations are waiting for a slab buffer: returning one must wake the ring

    // Direct I/O: single operations issued one after the other on an idle ring run as synchronous calls
    private const int DirectAfter = 4;     // consecutive operations issued on an empty ring before going direct
    private readonly bool _directIo;
    private readonly long _directSlowTicks; // a direct call longer than this (1 ms) sends the ring back to the I/O ring for a second
    private int _soloStreak;

    // The ring's state belongs to whoever holds _turn: the ring thread whenever it is awake, and, while it
    // sleeps, a caller that submits its own operation (TryIssueFromCaller).
    private readonly object _turn = new();

    // Admission: operations waiting for this ring (posted and not taken yet, or behind a slot or a buffer)
    private readonly int _queueLimit;
    private long _postedOps;   // by the threads that post
    private long _takenOps;    // by the ring thread
    internal long Refused;
    private readonly bool _callerSubmits;
    private bool _callerInside;
    private int _unconsumedDirect;         // direct results not read yet: an operation issued now is not a dependent one
    private long _directOffUntil;

    // in-flight table: userData = id
    private readonly IoOp?[] _inflight;
    private readonly int[] _freeIds;
    private int _freeIdCount;
    private int _cancelsInFlight;

    // slab buffers
    private readonly int[] _freeBuffers;
    private int _freeBufferCount;
    private readonly byte[] _bufferLent;
    private NativeMemoryManager?[]? _bufferMemory;

    // operations waiting for an in-flight slot or a buffer (FIFO)
    private IoOp[] _pending = new IoOp[64];
    private int _pendingHead;
    private int _pendingCount;

    // pools
    private readonly Stack<IoOp> _ops = new();
    private readonly Stack<IoOp> _sharedOps = new(); // guarded by itself (rented and returned off-ring)

    // cross-thread
    private readonly ConcurrentQueue<RingWorkItem> _inbox = new();
    private readonly ConcurrentQueue<int> _returnedBuffers = new();
    private int _sleeping;
    private volatile bool _stopping;
    private readonly TaskCompletionSource _exited = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // counters (single writer: the ring thread)
    internal long Turns;
    internal long Sleeps;
    internal long Submits;
    internal long PartialSubmits;
    internal long Completions;
    internal long Inlined;
    internal long Shed;
    internal long InlineOverruns;
    internal long PoolStalls;
    internal long DirectOps;
    internal long CallerSubmits;

    /// <summary>Snapshot for stall diagnostics (racy reads, good enough to see where a ring is stuck).</summary>
    internal string DebugState =>
        $"ring {Index}: turns {Turns:N0}, sleeps {Sleeps:N0}, submits {Submits:N0} (partial {PartialSubmits}), completions {Completions:N0}, " +
        $"inlined {Inlined:N0}, shed {Shed:N0}, overruns {InlineOverruns:N0}, pool stalls {PoolStalls:N0}, direct {DirectOps:N0}, by callers {CallerSubmits:N0}, " +
        $"in flight {_engine.InFlight}, unsubmitted {_engine.Unsubmitted}, pending {_pendingCount}, inbox {_inbox.Count}, " +
        $"returned buffers {_returnedBuffers.Count}, free ids {_freeIdCount}/{_depth}, free buffers {_freeBufferCount}/{_engine.BufferCount}, " +
        $"sleeping {Volatile.Read(ref _sleeping)}, stopping {_stopping}";

    public RingThread(RingPool pool, int index, RingPoolOptions options, nint pinMask)
    {
        Pool = pool;
        Index = index;
        _depth = options.Depth;
        _submitBatch = options.SubmitBatch > 0 ? Math.Min(options.SubmitBatch, _depth) : Math.Max(1, _depth / 2);
        _spinTicks = (long)(options.SpinBeforeSleep.TotalSeconds * Stopwatch.Frequency);
        _batchedWaits = options.WaitMode == RingWaitMode.Batched;
        ExternalMode = options.ExternalContinuations;
        _inlineBudget = Math.Max(1, (long)(options.InlineBudget.TotalSeconds * Stopwatch.Frequency));
        _poolStallTicks = Stopwatch.Frequency / 1000; // 1 ms
        _directIo = options.DirectIo;
        _queueLimit = options.QueueLimit;
        _directSlowTicks = Stopwatch.Frequency / 1000;
        _pinMask = pinMask;

        _engine = RingEngine.Create(_depth + CancelReserve, options);
        _callerSubmits = options.CallerSubmits && !_batchedWaits && _engine.AcceptsOtherSubmitters;
        _inflight = new IoOp?[_depth];
        _freeIds = new int[_depth];
        for (int i = _depth - 1; i >= 0; i--)
            _freeIds[_freeIdCount++] = i;
        _freeBuffers = new int[options.Buffers];
        _bufferLent = new byte[options.Buffers];
        for (int i = options.Buffers - 1; i >= 0; i--)
            _freeBuffers[_freeBufferCount++] = i;

        _context = new RingSynchronizationContext(this);
        _thread = new Thread(Loop, maxStackSize: 1 << 20)
        {
            IsBackground = true,
            Name = $"DiskRing ring {index}",
            Priority = options.Priority,
        };
    }

    public RingPool Pool { get; }

    public int Index { get; }

    public static RingThread? Current => t_current;

    public bool IsCurrent => t_current == this;

    /// <summary>Operations in the kernel (read from any thread: approximate).</summary>
    public int InFlight => _engine.InFlight;

    /// <summary>Operations waiting for this ring (read from any thread: approximate).</summary>
    public int Waiting => (int)(Volatile.Read(ref _postedOps) - Volatile.Read(ref _takenOps)) + Volatile.Read(ref _pendingCount);

    /// <summary>Any thread, before an operation is prepared: refuses it when too many already wait (QueueLimit).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Admit()
    {
        if (_queueLimit > 0 && Waiting >= _queueLimit)
            Refuse();
    }

    private void Refuse()
    {
        Interlocked.Increment(ref Refused);
        throw new RingOverloadedException(Waiting, _queueLimit);
    }

    /// <summary>Any thread: hands an operation to the ring thread.</summary>
    public void PostOperation(IoOp op)
    {
        Interlocked.Increment(ref _postedOps);
        Post(op);
    }

    /// <summary>Ring thread: an operation posted by <see cref="PostOperation"/> arrives.</summary>
    public void IssuePosted(IoOp op)
    {
        Volatile.Write(ref _takenOps, _takenOps + 1);
        Issue(op);
    }

    /// <summary>Where awaiters that are not bound to this ring resume.</summary>
    public ExternalContinuations ExternalMode { get; }

    public int BufferSize => _engine.BufferSize;

    public int BufferCount => _engine.BufferCount;

    public int Depth => _depth;

    public Task Exited => _exited.Task;

    /// <summary>Cycles consumed by the ring thread so far (kernel time on its behalf included). Linux: nanoseconds of CPU time.</summary>
    public ulong CycleTime
    {
        get
        {
            if (OperatingSystem.IsLinux())
                return _tid != 0 ? (ulong)Linux.ClockNanoseconds(Linux.ThreadCpuClock(_tid)) : 0;
            ulong cycles = 0;
            if (_threadHandle != 0)
                QueryThreadCycleTime(_threadHandle, &cycles);
            return cycles;
        }
    }

    private nint _threadHandle;
    private int _tid;

    public void Start() => _thread.Start();

    // =============================================================================================
    // Loop
    // =============================================================================================

    private void Loop()
    {
        t_current = this;
        SynchronizationContext.SetSynchronizationContext(_context);
        if (OperatingSystem.IsLinux())
            AttachLinuxThread();
        else
            AttachWindowsThread();

        Monitor.Enter(_turn);
        try
        {
            _engine.Attach();
            while (true)
            {
                Turns++;
                _inlineStamp = 0; // a new turn: a new inline budget
                bool progress = DrainInbox();
                progress |= DrainReturnedBuffers();
                if (_pendingCount > 0)
                    IssuePending();

                if (Reap() > 0 || progress)
                {
                    if (_pendingCount > 0)
                        IssuePending();
                    if (_engine.Unsubmitted >= _submitBatch)
                        Submit();
                    continue;
                }

                if (_engine.Unsubmitted > 0)
                {
                    Submit();
                    if (_engine.Unsubmitted > 0)
                    {
                        // The kernel took only part of the queue: never sleep on operations it has not seen.
                        PartialSubmits++;
                        continue;
                    }
                }

                if (_stopping && _engine.InFlight == 0 && _pendingCount == 0 && _inbox.IsEmpty)
                    break;

                Sleep();
            }
        }
        finally
        {
            // _turn is never released again: callers go back to the inbox, which nobody drains any more
            _engine.Dispose();
            if (_threadHandle != 0)
                CloseHandle(_threadHandle);
            _threadHandle = 0;
            t_current = null;
            _exited.TrySetResult();
        }
    }

    // Platform calls live in their own methods: the JIT binds a [SuppressGCTransition] import when it compiles the
    // calling method, even in a branch that never runs, and kernel32 does not exist on Linux.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void AttachWindowsThread()
    {
        if (_pinMask != 0)
            SetThreadAffinityMask(GetCurrentThread(), (nuint)_pinMask);
        _threadHandle = OpenOwnThreadHandle();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void AttachLinuxThread()
    {
        _tid = Linux.gettid();
        ulong mask = (ulong)_pinMask;
        if (mask != 0)
            Linux.sched_setaffinity(0, sizeof(ulong), &mask);
    }

    private static nint OpenOwnThreadHandle()
    {
        // GetCurrentThread returns a pseudo-handle valid only on this thread; duplicate a real one.
        nint process = GetCurrentProcess();
        nint real;
        return DuplicateHandle(process, GetCurrentThread(), process, &real, 0x0400 /* THREAD_QUERY_INFORMATION */, 0, 0) != 0 ? real : 0;
    }

    [System.Runtime.InteropServices.DllImport("kernel32.dll", ExactSpelling = true)]
    private static extern int DuplicateHandle(nint sourceProcess, nint source, nint targetProcess, nint* target, uint access, int inherit, uint options);

    private void Submit()
    {
        Submits++;
        _engine.Submit();
    }

    // =============================================================================================
    // Adaptive resumption
    // =============================================================================================

    /// <summary>
    /// Ring thread: may the continuation of an awaiter that is not bound to this ring run inline now?
    /// Yes while this turn has spent less than the budget in such continuations, and the ring is not paying
    /// for an earlier overrun.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryBeginInline()
    {
        long now = _inlineStamp;
        if (now == 0)
        {
            now = Stopwatch.GetTimestamp();
            _inlineStamp = now;
            _inlineTurnStart = now;
            ObservePool(now);
        }

        // A stuck thread pool (starved by blocking code elsewhere in the application) would hold every
        // continuation handed to it: the turn budget no longer applies. The backoff after an overrun still does.
        if (now < _noInlineUntil || (now - _inlineTurnStart >= _inlineBudget && !_poolStalled))
        {
            Shed++;
            return false;
        }

        return true;
    }

    /// <summary>Once per turn: is the thread pool starting the continuations this ring handed to it?</summary>
    private void ObservePool(long now)
    {
        long run = Volatile.Read(ref _shedRun);
        if (run != _shedRunSeen || run == Shed)
        {
            _shedRunSeen = run;
            _shedProgressStamp = now;
            _poolStalled = false;
        }
        else if (now - _shedProgressStamp > _poolStallTicks)
        {
            if (!_poolStalled)
                PoolStalls++;
            _poolStalled = true;
        }
    }

    /// <summary>Thread pool: a continuation handed over by this ring starts running.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void NoteShedRun() => Interlocked.Increment(ref _shedRun);

    /// <summary>
    /// Ring thread: runs a continuation inline, without the ring's context (what it awaits next does not come
    /// back here on its own), and charges its duration to the turn.
    /// </summary>
    public void RunInline(Action<object?> continuation, object? state)
    {
        Inlined++;
        SynchronizationContext.SetSynchronizationContext(null);
        try
        {
            continuation(state);
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(_context);
        }

        long now = Stopwatch.GetTimestamp();
        long burst = now - _inlineStamp;
        _inlineStamp = now;
        if (burst > _inlineBudget * OverrunFactor)
        {
            InlineOverruns++;
            _noInlineUntil = now + burst * InlineBackoff;
        }
    }

    private bool DrainInbox()
    {
        int budget = 1024;
        bool any = false;
        while (budget-- > 0 && _inbox.TryDequeue(out RingWorkItem? item))
        {
            any = true;
            item.Execute();
        }

        return any;
    }

    private bool DrainReturnedBuffers()
    {
        bool any = false;
        while (_returnedBuffers.TryDequeue(out int buffer))
        {
            any = true;
            FreeBuffer(buffer);
        }

        return any;
    }

    private int Reap()
    {
        int reaped = 0;
        IoOp?[] inflight = _inflight;
        while (_engine.TryPop(out RingCompletion cqe))
        {
            reaped++;
            nuint userData = cqe.UserData;
            if (userData >= (nuint)inflight.Length)
            {
                if (userData == CancelUserData)
                    _cancelsInFlight--;
                continue;
            }

            int id = (int)userData;
            IoOp? op = inflight[id];
            if (op is null || op.InflightId != id)
                throw new InvalidOperationException($"Ring {Index}: completion for id {id} but the slot holds {(op is null ? "nothing" : $"an operation with id {op.InflightId}")}.");
            inflight[id] = null;
            _freeIds[_freeIdCount++] = id;
            op.InflightId = -1;
            op.Complete(LinuxEndOfFile(cqe.Status, cqe.Bytes, op), cqe.Bytes); // may resume an awaiter inline
        }

        Completions += reaped;
        return reaped;
    }

    /// <summary>
    /// A read that starts at or beyond the end of the file fails with ERROR_HANDLE_EOF on Windows and transfers
    /// 0 bytes on Linux: the library reports the Windows error on both (a read that crosses the end stays short).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int LinuxEndOfFile(int status, int bytes, IoOp op) =>
        OperatingSystem.IsLinux() && status == 0 && bytes == 0 && op.Length != 0 && op.Kind is OpKind.Read or OpKind.ReadScatter
            ? HRESULT_HANDLE_EOF
            : status;

    private void Sleep()
    {
        if (_spinTicks > 0 && _engine.InFlight > 0)
        {
            // Completions are visible in user mode: polling the queue for a while saves the wake-up latency.
            long until = Stopwatch.GetTimestamp() + _spinTicks;
            do
            {
                if (!_inbox.IsEmpty || Reap() > 0)
                    return;
                Thread.SpinWait(1);
            }
            while (Stopwatch.GetTimestamp() < until);
        }

        if (_engine.PrepareSleep() && Reap() > 0)
            return;

        Sleeps++;
        if (_batchedWaits && _engine.InFlight > 0)
        {
            // One syscall that wakes once a batch is ready; the inbox waits at most 1 ms.
            _engine.SubmitAndWait(Math.Max(1, _engine.InFlight / 4), 1);
            return;
        }

        Volatile.Write(ref _sleeping, 1);
        Interlocked.MemoryBarrier();
        if (!_inbox.IsEmpty || !_returnedBuffers.IsEmpty)
        {
            Volatile.Write(ref _sleeping, 0);
            return;
        }

        // Asleep, the ring is free for a caller to submit its own operation into it: wait on completions too,
        // whatever is in flight now.
        Monitor.Exit(_turn);
        _engine.Sleep();
        Monitor.Enter(_turn);
        Volatile.Write(ref _sleeping, 0);
    }

    /// <summary>
    /// Any thread: the ring thread sleeps and nothing waits before this operation, so the caller builds and
    /// submits it itself. That saves a wake-up of the ring thread (and the syscall that asks for it), and the
    /// kernel's submission work runs on the caller's processor, as it would with a plain ReadFile. Returns
    /// false when the ring is awake or busy: the inbox is then the cheap path (the ring batches).
    /// </summary>
    public bool TryIssueFromCaller(IoOp op)
    {
        if (!_callerSubmits || Volatile.Read(ref _sleeping) != 1 || op.Target is not null || !Monitor.TryEnter(_turn))
            return false;
        try
        {
            if (_stopping || _pendingCount != 0 || !_inbox.IsEmpty)
                return false; // first in, first out: the ring thread takes them in order
            _callerInside = true;
            if (op.WantsBuffer && _freeBufferCount == 0)
                DrainReturnedBuffers();
            if (!TryStart(op))
                return false; // no slot or no buffer: the ring thread queues it
            CallerSubmits++;
            if (_engine.Unsubmitted > 0)
            {
                Submit();
                if (_engine.Unsubmitted > 0)
                    Wake(); // the kernel took only part of the queue: the ring thread finishes
            }

            return true;
        }
        finally
        {
            _callerInside = false;
            Monitor.Exit(_turn);
        }
    }

    // =============================================================================================
    // Cross-thread entry points
    // =============================================================================================

    public void Post(RingWorkItem item)
    {
        _inbox.Enqueue(item);
        Wake();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Wake()
    {
        if (Volatile.Read(ref _sleeping) == 1 && Interlocked.Exchange(ref _sleeping, 0) == 1)
            _engine.Wake();
    }

    public void Stop()
    {
        _stopping = true;
        Post(new NoOp());
    }

    private sealed class NoOp : RingWorkItem
    {
        public override void Execute()
        {
        }
    }

    // =============================================================================================
    // Operations
    // =============================================================================================

    /// <summary>Rents an operation for the ring thread (no lock).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public IoOp RentOp()
    {
        Debug.Assert(IsCurrent);
        if (_ops.TryPop(out IoOp? op))
            return op;
        return RentOpSlow();
    }

    private IoOp RentOpSlow()
    {
        lock (_sharedOps)
        {
            if (_sharedOps.TryPop(out IoOp? op))
                return op;
        }

        return new IoOp(this);
    }

    /// <summary>Rents an operation from any thread.</summary>
    public IoOp RentSharedOp()
    {
        lock (_sharedOps)
        {
            if (_sharedOps.TryPop(out IoOp? op))
                return op;
        }

        return new IoOp(this);
    }

    /// <summary>Returns an operation to a pool, from any thread.</summary>
    public void Recycle(IoOp op)
    {
        op.Note(IoOp.Ev.Recycle);
        if (op.File is null)
            throw new InvalidOperationException("An I/O operation was recycled twice." + op.History());
        if (op.Direct)
            Interlocked.Decrement(ref _unconsumedDirect);
        op.Reset();
        if (IsCurrent)
        {
            _ops.Push(op);
        }
        else
        {
            lock (_sharedOps)
                _sharedOps.Push(op);
        }
    }

    /// <summary>Ring thread: starts the operation, or queues it until a slot or a buffer frees up.</summary>
    public void Issue(IoOp op)
    {
        Debug.Assert(IsCurrent);
        if (_pendingCount == 0 && TryStart(op))
            return;
        EnqueuePending(op);
    }

    private bool TryStart(IoOp op)
    {
        if (op.InflightId >= 0 || op.Done || op.File is null)
            throw new InvalidOperationException($"Ring {Index}: starting an operation that is in flight ({op.InflightId}), done ({op.Done}) or reset ({op.File is null}).{op.History()}");
        if (op.CancellationToken.IsCancellationRequested)
        {
            op.Complete(HRESULT_OPERATION_ABORTED, 0);
            return true;
        }

        // An operation issued while nothing else is in flight, several times in a row, each one after the
        // result of the previous one was read: a dependent flow (a commit loop, a chain of lookups). The I/O
        // ring has nothing to batch for it; a synchronous call is the shortest path through the kernel.
        if (_engine.InFlight == 0 && _pendingCount == 0)
        {
            if (++_soloStreak > DirectAfter && _directIo && TryDirect(op))
                return true;
        }
        else
        {
            _soloStreak = 0;
        }

        if (_freeIdCount == 0)
            return false;
        if (op.WantsBuffer && op.Buffer < 0)
        {
            if (_freeBufferCount == 0)
            {
                _buffersWanted = 1; // read by other threads after they enqueue a buffer; Sleep re-checks that queue behind a barrier
                return false;
            }

            op.Buffer = TakeBuffer();
        }

        int id = _freeIds[--_freeIdCount];
        RingFile file = op.File!;
        IORING_HANDLE_REF handle = file.RefFor(this);
        int hr = op.Kind switch
        {
            OpKind.Read => _engine.TryBuildRead(handle, op.Offset, op.Buffer, op.Address, op.Length, (nuint)id),
            OpKind.Write => _engine.TryBuildWrite(handle, op.Offset, op.Buffer, op.Address, op.Length, op.WriteThrough, (nuint)id),
            OpKind.ReadScatter or OpKind.WriteGather => _engine.TryBuildScatterGather(handle, op.Offset, (ulong*)op.Address, op.Length / 4096, op.Kind == OpKind.WriteGather, op.WriteThrough, (nuint)id),
            _ => _engine.TryBuildFlush(handle, op.FlushMode, op.AfterPreceding, (nuint)id),
        };

        if (hr < 0)
        {
            _freeIds[_freeIdCount++] = id;
            op.Complete(hr, 0);
            return true;
        }

        _inflight[id] = op;
        op.InflightId = id;
        op.Note(IoOp.Ev.Start);
        if (op.CancellationToken.CanBeCanceled)
            op.Registration = op.CancellationToken.UnsafeRegister(static s => ((IoOp)s!).RequestCancel(), op);
        return true;
    }

    private bool TryDirect(IoOp op)
    {
        if (_callerInside || op.Target is not null || (op.Kind != OpKind.Read && op.Kind != OpKind.Write) || op.CancellationToken.CanBeCanceled
            || Volatile.Read(ref _unconsumedDirect) != 0 || !_inbox.IsEmpty)
            return false;
        if (_directOffUntil != 0 && Stopwatch.GetTimestamp() < _directOffUntil)
            return false;
        nint handle = op.File!.DirectHandleFor(this, op.WriteThrough); // opens the file object the first time
        if (handle == 0)
            return false;
        long t0 = Stopwatch.GetTimestamp();
        if (op.WantsBuffer && op.Buffer < 0)
        {
            if (_freeBufferCount == 0)
                return false;
            op.Buffer = TakeBuffer();
        }

        byte* memory = op.Buffer >= 0 ? _engine.Buffer(op.Buffer) : op.Address;
        (int hr, int transferred) = OperatingSystem.IsLinux() ? DirectLinux(op, (int)handle, memory) : DirectWindows(op, handle, memory);

        long t1 = Stopwatch.GetTimestamp();
        if (t1 - t0 > _directSlowTicks)
            _directOffUntil = t1 + Stopwatch.Frequency; // a slow device must not hold the ring: back to the I/O ring for a second
        _inlineStamp = t1;      // the wait is not CPU time of the caller's continuation
        _inlineTurnStart = t1;
        Completions++;
        DirectOps++;
        op.Direct = true;
        Interlocked.Increment(ref _unconsumedDirect);
        op.Complete(hr, transferred);
        return true;
    }

    private static (int Status, int Bytes) DirectWindows(IoOp op, nint handle, byte* memory)
    {
        NativeOverlapped position = default;
        position.OffsetLow = (int)op.Offset;
        position.OffsetHigh = (int)(op.Offset >> 32);
        uint transferred = 0;
        int ok = op.Kind == OpKind.Write
            ? WriteFile(handle, memory, (uint)op.Length, &transferred, &position)
            : ReadFile(handle, memory, (uint)op.Length, &transferred, &position);
        return (ok != 0 ? 0 : unchecked((int)0x80070000 | System.Runtime.InteropServices.Marshal.GetLastPInvokeError()), (int)transferred);
    }

    /// <summary>pread / pwritev2 (RWF_DSYNC for a write-through write: the Linux FUA) on the ring's descriptor of the file.</summary>
    private static (int Status, int Bytes) DirectLinux(IoOp op, int fd, byte* memory)
    {
        nint result;
        if (op.Kind == OpKind.Write)
        {
            IoVec vector = new() { iov_base = memory, iov_len = (nuint)op.Length };
            result = Linux.pwritev2(fd, &vector, 1, op.Offset, op.WriteThrough ? (int)Linux.RWF_DSYNC : 0);
        }
        else
        {
            result = Linux.pread(fd, memory, (nuint)op.Length, op.Offset);
        }

        if (result < 0)
            return (Linux.StatusFromErrno(System.Runtime.InteropServices.Marshal.GetLastPInvokeError()), 0);
        return (LinuxEndOfFile(0, (int)result, op), (int)result);
    }

    private void EnqueuePending(IoOp op)
    {
        if (_pendingCount == _pending.Length)
        {
            var bigger = new IoOp[_pending.Length * 2];
            for (int i = 0; i < _pendingCount; i++)
                bigger[i] = _pending[(_pendingHead + i) % _pending.Length];
            _pending = bigger;
            _pendingHead = 0;
        }

        _pending[(_pendingHead + _pendingCount) % _pending.Length] = op;
        _pendingCount++;
    }

    private void IssuePending()
    {
        while (_pendingCount > 0)
        {
            IoOp op = _pending[_pendingHead];
            if (!TryStart(op))
                break;
            _pending[_pendingHead] = null!;
            _pendingHead = (_pendingHead + 1) % _pending.Length;
            _pendingCount--;
        }

        if (_pendingCount == 0)
            _buffersWanted = 0;
    }

    /// <summary>Ring thread: asks the kernel to cancel an operation still in flight.</summary>
    public void Cancel(IoOp op, short version)
    {
        if (op.Core.Version != version || op.Done)
            return;

        if (op.InflightId < 0)
            return; // still pending: TryStart will see the token

        if (_cancelsInFlight >= CancelReserve)
        {
            Post(new RetryCancel(op, version)); // try again next turn
            return;
        }

        if (_engine.TryBuildCancel(op.File!.RefFor(this), (nuint)op.InflightId, CancelUserData) >= 0)
            _cancelsInFlight++;
    }

    private sealed class RetryCancel(IoOp op, short version) : RingWorkItem
    {
        public override void Execute() => op.Ring.Cancel(op, version);
    }

    // =============================================================================================
    // Buffers
    // =============================================================================================

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int TakeBuffer()
    {
        int buffer = _freeBuffers[--_freeBufferCount];
        _bufferLent[buffer] = 1;
        return buffer;
    }

    private void FreeBuffer(int buffer)
    {
        if (_bufferLent[buffer] == 0)
            throw new InvalidOperationException("A buffer was released twice (an IoLease disposed twice?).");
        _bufferLent[buffer] = 0;
        _freeBuffers[_freeBufferCount++] = buffer;
    }

    /// <summary>Gives a slab buffer back, from any thread.</summary>
    public void ReleaseBuffer(int buffer)
    {
        if (IsCurrent)
        {
            FreeBuffer(buffer);
        }
        else
        {
            // The ring picks returned buffers up at its next turn. Waking it is only worth a syscall (and a
            // context switch) when operations are waiting for a buffer.
            _returnedBuffers.Enqueue(buffer);
            if (Volatile.Read(ref _buffersWanted) != 0)
                Wake();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public byte* BufferPointer(int buffer) => _engine.Buffer(buffer);

    public Memory<byte> BufferMemory(int buffer)
    {
        NativeMemoryManager?[] managers = Volatile.Read(ref _bufferMemory) ?? InitBufferMemory();
        return (managers[buffer] ??= new NativeMemoryManager(_engine.Buffer(buffer), _engine.BufferSize)).Memory;
    }

    private NativeMemoryManager?[] InitBufferMemory()
    {
        Interlocked.CompareExchange(ref _bufferMemory, new NativeMemoryManager?[_engine.BufferCount], null);
        return _bufferMemory!;
    }
}
