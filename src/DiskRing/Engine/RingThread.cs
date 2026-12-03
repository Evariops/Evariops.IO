using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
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
/// "completion OR inbox" when there is nothing left to do (on Linux the sleep is the submission).
/// </remarks>
internal sealed unsafe class RingThread
{
    private const nuint CancelUserData = 0xFFFF_FFFE; // above any in-flight id
    private const int CancelReserve = 8;
    private const int ReapBatch = 32;

    [ThreadStatic]
    private static RingThread? t_current;

    private readonly RingEngine _engine;
    private readonly RingSynchronizationContext _context;
    private readonly Thread _thread;
    private readonly int _depth;
    private readonly int _submitBatch;
    private readonly bool _batchedWaits;
    private readonly nint _pinMask;
    private readonly ThreadPriority _priority;

    // Waiting for work: a fixed spin (SpinBeforeSleep), or a spin as long as the next event usually takes (P2)
    private readonly long _fixedSpinTicks;
    private readonly long _adaptiveSpinLimit;  // 0: no adaptive spin
    private long _waitEstimate;                 // ticks from "nothing to do" to the next event, moving average
    private readonly bool _minWait;             // batched sleeps under load (RingPoolOptions.MinWait)

    // Adaptive resumption: inline continuations of awaiters that are not bound to this ring
    private const int InlineBackoff = 100; // an overrun of d suspends inlining for 100 d: at most ~1 % of the ring's time
    private const int OverrunFactor = 4;   // a continuation is an overrun beyond 4 budgets (a preemption or a DPC is not one)
    private readonly long _inlineBudget;   // Stopwatch ticks per turn
    private readonly long _poolStallTicks; // handed-over continuations not started for this long: the thread pool is stuck
    private long _inlineStamp;             // last timestamp taken in this turn (0: none yet)
    private long _inlineTurnStart;
    private long _noInlineUntil;
    private long _shedRunSeen;
    private long _shedProgressStamp;
    private bool _poolStalled;

    // Direct I/O: single operations issued one after the other on an idle ring run as synchronous calls
    private const int DirectAfter = 4;     // consecutive operations issued on an empty ring before going direct
    private readonly bool _directIo;
    private readonly bool _shareFlushes;
    private readonly long _directSlowTicks; // a direct call longer than this (1 ms) sends the ring back to the I/O ring for a second
    private int _soloStreak;

    // The ring's state belongs to whoever holds _turn: the ring thread whenever it is awake, and, while it
    // sleeps, a caller that submits its own operation (TryIssueFromCaller; not on io_uring).
    private readonly object _turn = new();

    // Admission
    private readonly int _queueLimit;
    private long _takenOps;    // by the ring thread
    private readonly bool _callerSubmits;
    private bool _callerInside;
    private long _directOffUntil;

    // Fields that other threads write (or read often), kept off the cache lines of the ring's own state
    private Shared _shared;

    [StructLayout(LayoutKind.Explicit, Size = 192)]
    private struct Shared
    {
        [FieldOffset(64)] public long PostedOps;       // by the threads that post
        [FieldOffset(72)] public long ShedRun;         // handed-over continuations started by the thread pool
        [FieldOffset(80)] public long Refused;         // operations refused by QueueLimit
        [FieldOffset(88)] public int Sleeping;         // 1 while the ring thread sleeps (or is about to)
        [FieldOffset(92)] public int UnconsumedDirect; // direct results not read yet: an operation issued now is not a dependent one
        [FieldOffset(96)] public long IdleTicks;       // time spent waiting for work (sleeping, spinning, in a direct call)
        [FieldOffset(104)] public long IdleSince;      // start of the current wait, 0 when working
        [FieldOffset(112)] public int BuffersWanted;   // operations wait for a slab buffer: returning one must wake the ring
        [FieldOffset(120)] public long Preemptions;    // times the ring thread was preempted (Linux, sampled every 10 ms)
    }

    private long _nextContentionSample;

    // in-flight table: userData = id
    private readonly IoOp?[] _inflight;
    private readonly int[] _freeIds;
    private int _freeIdCount;
    private int _cancelsInFlight;
    private long _startSeq;

    // flushes "after preceding operations" held back until those complete (engines that do not order them, B1)
    private readonly List<IoOp> _heldFlushes = [];
    private int _parkedFlushes;           // flushes of this ring waiting for a shared flush (TryShareFlush)

    // P11: one registration per token and ring, not one per operation (a token shared by many callers would make
    // every operation register on the same source's lock: -30 % at 256 callers)
    private readonly Dictionary<CancellationToken, TokenWatch> _watches = [];
    private readonly Stack<TokenWatch> _freeWatches = new();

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
    private readonly int _opsCap;                    // beyond this, operations recycled on the ring go to the shared stack (B2)
    private readonly Stack<IoOp> _sharedOps = new(); // guarded by itself (rented and returned off-ring)

    // cross-thread
    private readonly ConcurrentQueue<RingWorkItem> _inbox = new();
    private readonly ConcurrentQueue<int> _returnedBuffers = new();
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
    internal long SharedFlushes;          // flushes served by a flush another one led (counted by the ring that elects the leader)
    internal long CallerSubmits;

    /// <summary>Snapshot for stall diagnostics (racy reads, good enough to see where a ring is stuck).</summary>
    internal string DebugState =>
        $"ring {Index}: turns {Turns:N0}, sleeps {Sleeps:N0}, submits {Submits:N0} (partial {PartialSubmits}), completions {Completions:N0}, " +
        $"inlined {Inlined:N0}, shed {Shed:N0}, overruns {InlineOverruns:N0}, pool stalls {PoolStalls:N0}, direct {DirectOps:N0}, by callers {CallerSubmits:N0}, " +
        $"kernel calls {KernelCalls:N0}, wake-ups {WakesSent:N0}, timeouts {WaitTimeouts:N0}, " +
        $"in flight {_engine.InFlight}, unsubmitted {_engine.Unsubmitted}, pending {_pendingCount}, held flushes {_heldFlushes.Count}, parked flushes {_parkedFlushes}, shared flushes {SharedFlushes:N0}, inbox {_inbox.Count}, " +
        $"returned buffers {_returnedBuffers.Count}, free ids {_freeIdCount}/{_depth}, free buffers {_freeBufferCount}/{_engine.BufferCount}, " +
        $"sleeping {Volatile.Read(ref _shared.Sleeping)}, stopping {_stopping}";

    public RingThread(RingPool pool, int index, RingPoolOptions options, nint pinMask)
    {
        Pool = pool;
        Index = index;
        _depth = options.Depth;
        _submitBatch = options.SubmitBatch > 0 ? Math.Min(options.SubmitBatch, _depth) : Math.Max(1, _depth / 2);
        _fixedSpinTicks = (long)(options.SpinBeforeSleep.TotalSeconds * Stopwatch.Frequency);
        _adaptiveSpinLimit = (long)(options.AdaptiveSpinLimit.TotalSeconds * Stopwatch.Frequency);
        _minWait = options.MinWait > TimeSpan.Zero;
        _batchedWaits = options.WaitMode == RingWaitMode.Batched;
        ExternalMode = options.ExternalContinuations;
        _inlineBudget = Math.Max(1, (long)(options.InlineBudget.TotalSeconds * Stopwatch.Frequency));
        _poolStallTicks = Stopwatch.Frequency / 1000; // 1 ms
        _directIo = options.DirectIo && options.SpinBeforeSleep == TimeSpan.Zero; // B3: a ring asked to spin must not block in a direct call
        _shareFlushes = options.ShareFlushes;
        _queueLimit = options.QueueLimit;
        _directSlowTicks = Stopwatch.Frequency / 1000;
        _pinMask = pinMask;
        _priority = options.Priority;
        _opsCap = 4 * _depth + 64;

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
    public int Waiting => (int)(Volatile.Read(ref _shared.PostedOps) - Volatile.Read(ref _takenOps)) + Volatile.Read(ref _pendingCount);

    public string Backend => _engine.Description;

    internal long Refused => Volatile.Read(ref _shared.Refused);

    /// <summary>Idle operations kept by this ring (its own stack and the shared one): bounded (tests, B2).</summary>
    internal int IdleOps
    {
        get
        {
            lock (_sharedOps)
                return _ops.Count + _sharedOps.Count; // _ops: racy read, good enough for a bound
        }
    }

    internal long KernelCalls => Volatile.Read(ref _engine.KernelCalls);

    internal long WakesSent => Volatile.Read(ref _engine.WakesSent);

    internal long WaitTimeouts => Volatile.Read(ref _engine.WaitTimeouts);

    /// <summary>Any thread, before an operation is prepared: refuses it when too many already wait (QueueLimit).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Admit()
    {
        if (_queueLimit > 0 && Waiting >= _queueLimit)
            Refuse();
    }

    private void Refuse()
    {
        Interlocked.Increment(ref _shared.Refused);
        throw new RingOverloadedException(Waiting, _queueLimit);
    }

    /// <summary>Any thread: hands an operation to the ring thread.</summary>
    public void PostOperation(IoOp op)
    {
        Interlocked.Increment(ref _shared.PostedOps);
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

    /// <summary>Times the ring thread was preempted, as last sampled (any thread: approximate).</summary>
    internal long Preemptions => Volatile.Read(ref _shared.Preemptions);

    /// <summary>
    /// Ring thread: samples how often it was preempted (one getrusage every 10 ms at most), then lets the pool
    /// adapt. A ring thread that the scheduler preempts competes with other threads for the processors: the pool
    /// must not give rings up nor spin then (P1, P2).
    /// </summary>
    private void Regulate(long now)
    {
        if (OperatingSystem.IsLinux() && now >= _nextContentionSample && Pool.Options.AdaptiveRings)
        {
            _nextContentionSample = now + Stopwatch.Frequency / 100;
            SampleContention();
        }

        Pool.MaybeRegulate(now);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void SampleContention()
    {
        long switches = Linux.InvoluntarySwitches();
        if (switches >= 0)
            Volatile.Write(ref _shared.Preemptions, switches);
    }

    /// <summary>Time this ring has spent waiting for work, up to <paramref name="now"/> (any thread: approximate).</summary>
    internal long IdleTicksAt(long now)
    {
        long since = Volatile.Read(ref _shared.IdleSince);
        long idle = Volatile.Read(ref _shared.IdleTicks);
        return since != 0 && now > since ? idle + (now - since) : idle;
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
                if ((++Turns & 63) == 0)
                    Regulate(Stopwatch.GetTimestamp()); // a ring that never sleeps still lets the pool adapt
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

                // P5: where the engine submits in the same call as it sleeps (io_uring), submitting first would
                // cost a second system call per cycle.
                if (_engine.Unsubmitted > 0 && !_engine.SleepSubmits)
                {
                    Submit();
                    if (_engine.Unsubmitted > 0)
                    {
                        // The kernel took only part of the queue: never sleep on operations it has not seen.
                        PartialSubmits++;
                        continue;
                    }
                }

                if (_stopping && _engine.InFlight == 0 && _pendingCount == 0 && _heldFlushes.Count == 0 && _parkedFlushes == 0 && _inbox.IsEmpty)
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

        // B5: .NET does not apply Thread.Priority on Linux; a nice value per thread is the counterpart. Going below
        // 0 needs CAP_SYS_NICE (or RLIMIT_NICE): refused silently otherwise, the thread keeps the default.
        int nice = _priority switch
        {
            ThreadPriority.Highest => -10,
            ThreadPriority.AboveNormal => -5,
            ThreadPriority.BelowNormal => 5,
            ThreadPriority.Lowest => 10,
            _ => 0,
        };
        if (nice != 0)
            Linux.setpriority(Linux.PRIO_PROCESS, (uint)_tid, nice);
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
        long run = Volatile.Read(ref _shared.ShedRun);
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
    public void NoteShedRun() => Interlocked.Increment(ref _shared.ShedRun);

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
        Span<RingCompletion> batch = stackalloc RingCompletion[ReapBatch];
        int n;
        while ((n = _engine.TryPopMany(batch)) > 0)
        {
            reaped += n;
            for (int i = 0; i < n; i++)
            {
                RingCompletion cqe = batch[i];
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
                RingFile file = op.File!;
                long seq = op.Seq;
                int held = _heldFlushes.Count; // flushes held from now on (by the awaiter resumed below) did not count this operation
                if (op.Watched)
                    Unwatch(op);
                int status = LinuxEndOfFile(cqe.Status, cqe.Bytes, op);
                if (op.FlushLeader)
                    FlushLeaderDone(op, status);
                op.Complete(status, cqe.Bytes); // may resume an awaiter inline (and recycle op)
                if (held > 0)
                    ReleaseHeldFlushes(file, seq, held); // after: a released flush may complete at once (direct call)
            }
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
        long t0 = Stopwatch.GetTimestamp();
        Volatile.Write(ref _shared.IdleSince, t0);
        WaitForWork(t0);
        long t1 = Stopwatch.GetTimestamp();
        Volatile.Write(ref _shared.IdleSince, 0);
        Volatile.Write(ref _shared.IdleTicks, _shared.IdleTicks + (t1 - t0));
        Regulate(t1);
    }

    private void WaitForWork(long t0)
    {
        long spin = SpinTicks();
        if (spin > 0)
        {
            // Completions are visible in user mode: polling for a while saves the sleep and the wake-up.
            if (_engine.Unsubmitted > 0)
                Submit(); // never wait for operations the kernel has not seen
            long until = t0 + spin;
            long now;
            do
            {
                if (!_inbox.IsEmpty || !_returnedBuffers.IsEmpty || _engine.HasCompletions || Reap() > 0)
                {
                    NoteWait(Stopwatch.GetTimestamp() - t0);
                    return;
                }

                Thread.SpinWait(1);
                now = Stopwatch.GetTimestamp();
            }
            while (now < until);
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

        Volatile.Write(ref _shared.Sleeping, 1);
        Interlocked.MemoryBarrier();
        if (!_inbox.IsEmpty || !_returnedBuffers.IsEmpty)
        {
            Volatile.Write(ref _shared.Sleeping, 0);
            return;
        }

        // P9: under load, with nothing posted, the engine may wait for a batch of completions (min_wait).
        int batch = _minWait && _engine.InFlight >= 8 ? Math.Min(_engine.InFlight / 4, 16) : 1;

        // Asleep, the ring is free for a caller to submit its own operation into it (engines that allow it):
        // wait on completions too, whatever is in flight now.
        if (_callerSubmits)
        {
            Monitor.Exit(_turn);
            _engine.Sleep(batch);
            Monitor.Enter(_turn);
        }
        else
        {
            _engine.Sleep(batch);
        }

        Volatile.Write(ref _shared.Sleeping, 0);
        if (_engine.InFlight > 0)
            NoteWait(Stopwatch.GetTimestamp() - t0);
    }

    /// <summary>
    /// How long to poll before sleeping. An explicit <see cref="RingPoolOptions.SpinBeforeSleep"/> is a fixed spin.
    /// Otherwise (P2) a ring with several operations in flight polls about as long as the next event usually takes,
    /// when that is short (a fast device): its operations complete together, so the spin catches the whole burst.
    /// Only while the pool keeps rings in reserve (light or moderate load): with every ring active the processors
    /// are busy, rings rarely sleep anyway, and a spin takes time from the continuations and the thread pool
    /// (measured at 256 callers: unstable, 717K to 1.06M reads/s, against 1.03M to 1.08M without).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private long SpinTicks()
    {
        if (_fixedSpinTicks > 0)
            return _engine.InFlight > 0 ? _fixedSpinTicks : 0;
        if (_adaptiveSpinLimit == 0 || _engine.InFlight < 2 || !Pool.HasSpareRings)
            return 0;
        long estimate = _waitEstimate;
        return estimate <= _adaptiveSpinLimit ? estimate + estimate / 4 : 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void NoteWait(long ticks)
    {
        if (_adaptiveSpinLimit == 0)
            return;
        long sample = Math.Min(ticks, _adaptiveSpinLimit * 4); // a timeout or a long idle period must not dominate
        _waitEstimate += (sample - _waitEstimate) / 8;
    }

    /// <summary>
    /// Any thread: the ring thread sleeps and nothing waits before this operation, so the caller builds and
    /// submits it itself. That saves a wake-up of the ring thread (and the syscall that asks for it), and the
    /// kernel's submission work runs on the caller's processor, as it would with a plain ReadFile. Returns
    /// false when the ring is awake or busy: the inbox is then the cheap path (the ring batches).
    /// </summary>
    public bool TryIssueFromCaller(IoOp op)
    {
        if (!_callerSubmits || Volatile.Read(ref _shared.Sleeping) != 1 || op.Target is not null || !Monitor.TryEnter(_turn))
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
        if (Volatile.Read(ref _shared.Sleeping) == 1 && Interlocked.Exchange(ref _shared.Sleeping, 0) == 1)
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
        return RentSharedOp();
    }

    /// <summary>Rents an operation from any thread: the thread's own cache first (no lock), then the ring's shared stack.</summary>
    public IoOp RentSharedOp()
    {
        IoOp? op = OpCache.TryTake();
        if (op is not null)
        {
            op.Ring = this;
            return op;
        }

        lock (_sharedOps)
        {
            if (_sharedOps.TryPop(out op))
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
            Interlocked.Decrement(ref _shared.UnconsumedDirect);
        op.Reset();
        if (IsCurrent)
        {
            // B2: operations rented off-ring whose awaiter resumed here would pile up for ever in the ring's own
            // stack (flows that end after one operation): beyond a working set, they go back to the shared stack.
            if (_ops.Count < _opsCap)
            {
                op.Ring = this;
                _ops.Push(op);
                return;
            }
        }
        else if (OpCache.TryAdd(op))
        {
            return;
        }

        op.Ring = this;
        lock (_sharedOps)
            _sharedOps.Push(op);
    }

    /// <summary>Ring thread: starts the operation, or queues it until a slot or a buffer frees up.</summary>
    public void Issue(IoOp op)
    {
        Debug.Assert(IsCurrent || _callerInside);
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

        // B1: a flush that must follow the operations issued before it, on an engine that does not order it.
        if (op.Kind == OpKind.Flush && op.AfterPreceding && !op.Released && !_engine.KernelOrdersFlushes && TryHoldFlush(op))
            return true;

        // A flush issued while another flush of its file runs waits for the next one, which serves them all.
        if (op.Kind == OpKind.Flush && _shareFlushes && !op.FlushLeader && !op.AfterPreceding && !op.CancellationToken.CanBeCanceled && TryShareFlush(op))
            return true;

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
                _shared.BuffersWanted = 1; // read by other threads after they enqueue a buffer; Sleep re-checks that queue behind a barrier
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
            OpKind.ReadScatter or OpKind.WriteGather => _engine.TryBuildScatterGather(handle, op.Offset, (ulong*)op.Address, op.Segments, op.Length, op.Kind == OpKind.WriteGather, op.WriteThrough, (nuint)id),
            _ => _engine.TryBuildFlush(handle, op.FlushMode, op.AfterPreceding, (nuint)id),
        };

        if (hr < 0)
        {
            _freeIds[_freeIdCount++] = id;
            if (op.FlushLeader)
                FlushLeaderDone(op, hr);
            op.Complete(hr, 0);
            return true;
        }

        _inflight[id] = op;
        op.InflightId = id;
        op.Seq = _startSeq++;
        op.Note(IoOp.Ev.Start);
        if (op.CancellationToken.CanBeCanceled)
            Watch(op);
        return true;
    }

    /// <summary>The ring watches the operation's token: registered with it once for all the ring's operations that carry it.</summary>
    private void Watch(IoOp op)
    {
        CancellationToken token = op.CancellationToken;
        if (!_watches.TryGetValue(token, out TokenWatch? watch))
        {
            watch = _freeWatches.TryPop(out TokenWatch? free) ? free : new TokenWatch();
            watch.Token = token;
            _watches[token] = watch;
            // The callback gets the token itself, not the watch (recycled for other tokens). It may run at once.
            watch.Registration = token.UnsafeRegister(static (s, t) => { var ring = (RingThread)s!; ring.Post(new WatchedCancel(ring, t)); }, this);
        }

        watch.Count++;
        op.Watched = true;
    }

    private void Unwatch(IoOp op)
    {
        op.Watched = false;
        if (_watches.TryGetValue(op.CancellationToken, out TokenWatch? watch) && --watch.Count == 0)
        {
            _watches.Remove(watch.Token);
            watch.Registration.Unregister();
            watch.Registration = default;
            watch.Token = default;
            _freeWatches.Push(watch);
        }
    }

    /// <summary>Ring thread: a watched token was cancelled: cancel the ring's operations in flight that carry it.</summary>
    private void CancelWatched(CancellationToken token)
    {
        foreach (IoOp? op in _inflight)
        {
            if (op is not null && op.Watched && op.CancellationToken.Equals(token))
                Cancel(op, op.Core.Version);
        }
    }

    private sealed class TokenWatch
    {
        public CancellationToken Token;
        public CancellationTokenRegistration Registration;
        public int Count;
    }

    private sealed class WatchedCancel(RingThread ring, CancellationToken token) : RingWorkItem
    {
        public override void Execute() => ring.CancelWatched(token);
    }

    /// <summary>
    /// Holds a flush back while operations on its file, started before it on this ring, are in flight; it starts
    /// when the last of them completes (<see cref="ReleaseHeldFlushes"/>). Operations started after it do not
    /// wait for it, and other files are not held either: unlike io_uring's drain, nothing else stops.
    /// </summary>
    private bool TryHoldFlush(IoOp flush)
    {
        int waits = 0;
        foreach (IoOp? op in _inflight)
        {
            if (op is not null && op.File == flush.File)
                waits++;
        }

        if (waits == 0)
            return false;
        flush.Waits = waits;
        flush.Seq = _startSeq; // whatever starts from now on is not "preceding"
        _heldFlushes.Add(flush);
        return true;
    }

    /// <summary>
    /// Concurrent flushes of a file share one flush. When no flush of the file (and mode) is in flight, this
    /// one leads: it starts now. Otherwise it waits (returns true) for the next flush, which starts as soon as the
    /// running one ends and serves every flush that waited for it (<see cref="FlushLeaderDone"/>). A flush that
    /// started before this one was issued may not cover the writes completed just before it; the next one does.
    /// </summary>
    private bool TryShareFlush(IoOp flush)
    {
        Debug.Assert(flush.Ring == this);
        FlushGroup group = flush.File!.FlushGroupFor(flush.FlushMode);
        lock (group.Lock)
        {
            if (!group.Running)
            {
                group.Running = true;
                flush.FlushLeader = true;
                return false;
            }

            group.Waiting.Add(flush);
        }

        _parkedFlushes++;
        return true;
    }

    /// <summary>
    /// A leading flush ended, before it completes (it may be recycled then): the flushes it served complete with its
    /// result, each on its own ring; the flushes issued while it ran elect the next leader, which starts on its ring.
    /// </summary>
    private void FlushLeaderDone(IoOp leader, int status)
    {
        leader.FlushLeader = false;
        if (leader.FlushFollowers is { } followers)
        {
            leader.FlushFollowers = null;
            foreach (IoOp follower in followers)
                follower.Ring.Post(new SharedFlushDone(follower, status));
        }

        FlushGroup group = leader.File!.FlushGroupFor(leader.FlushMode);
        List<IoOp> next;
        lock (group.Lock)
        {
            if (group.Waiting.Count == 0)
            {
                group.Running = false;
                return;
            }

            next = group.Waiting; // the group stays running: the next leader starts now
            group.Waiting = [];
        }

        IoOp nextLeader = next[0];
        next.RemoveAt(0);
        nextLeader.FlushLeader = true;
        nextLeader.FlushFollowers = next.Count > 0 ? next : null;
        SharedFlushes += next.Count;
        nextLeader.Ring.Post(new SharedFlushStart(nextLeader));
    }

    /// <summary>Ring thread of <paramref name="flush"/>: the flush no longer waits for a shared flush.</summary>
    private void Unpark(IoOp flush)
    {
        Debug.Assert(flush.Ring == this && IsCurrent);
        _parkedFlushes--;
    }

    private sealed class SharedFlushStart(IoOp flush) : RingWorkItem
    {
        public override void Execute()
        {
            flush.Ring.Unpark(flush);
            flush.Ring.Issue(flush);
        }
    }

    private sealed class SharedFlushDone(IoOp flush, int status) : RingWorkItem
    {
        public override void Execute()
        {
            flush.Ring.Unpark(flush);
            flush.Complete(status, 0);
        }
    }

    /// <summary>An operation on <paramref name="file"/> completed: the first <paramref name="held"/> held flushes counted it if they followed it.</summary>
    private void ReleaseHeldFlushes(RingFile file, long seq, int held)
    {
        // Held flushes are appended: the first `held` ones were held before this completion (Issue below appends none:
        // a released flush is never held again).
        for (int i = held - 1; i >= 0; i--)
        {
            IoOp flush = _heldFlushes[i];
            if (flush.File == file && seq < flush.Seq && --flush.Waits == 0)
            {
                _heldFlushes.RemoveAt(i);
                flush.Released = true;
                Issue(flush);
            }
        }
    }

    private bool TryDirect(IoOp op)
    {
        bool linux = OperatingSystem.IsLinux();
        if (_callerInside || op.Target is not null || op.CancellationToken.CanBeCanceled || !(op.Kind is OpKind.Read or OpKind.Write || (linux && op.Kind == OpKind.Flush))
            || Volatile.Read(ref _shared.UnconsumedDirect) != 0 || !_inbox.IsEmpty)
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
        (int hr, int transferred) = linux ? DirectLinux(op, (int)handle, memory) : DirectWindows(op, handle, memory);

        long t1 = Stopwatch.GetTimestamp();
        if (t1 - t0 > _directSlowTicks)
            _directOffUntil = t1 + Stopwatch.Frequency; // a slow device must not hold the ring: back to the I/O ring for a second
        Volatile.Write(ref _shared.IdleTicks, _shared.IdleTicks + (t1 - t0)); // the ring waited for the device, it did not work
        _inlineStamp = t1;      // the wait is not CPU time of the caller's continuation
        _inlineTurnStart = t1;
        Regulate(t1); // a chain of direct calls can last a whole run inside one turn: the pool must still adapt
        Completions++;
        DirectOps++;
        op.Direct = true;
        Interlocked.Increment(ref _shared.UnconsumedDirect);
        if (op.FlushLeader)
            FlushLeaderDone(op, hr);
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

    /// <summary>
    /// pread / pwritev2 (RWF_DSYNC for a write-through write: the Linux FUA) / fsync, fdatasync or sync_file_range
    /// (a flush: io_uring would hand it to a worker thread) on the ring's descriptor of the file.
    /// </summary>
    private static (int Status, int Bytes) DirectLinux(IoOp op, int fd, byte* memory)
    {
        nint result;
        if (op.Kind == OpKind.Write)
        {
            IoVec vector = new() { iov_base = memory, iov_len = (nuint)op.Length };
            result = Linux.pwritev2(fd, &vector, 1, op.Offset, op.WriteThrough ? (int)Linux.RWF_DSYNC : 0);
        }
        else if (op.Kind == OpKind.Flush)
        {
            result = (FlushMode)op.FlushMode switch
            {
                FlushMode.Full => Linux.fsync(fd),
                FlushMode.NoSync => Linux.sync_file_range(fd, 0, 0, Linux.SYNC_FILE_RANGE_WRITE),
                _ => Linux.fdatasync(fd),
            };
            if (result >= 0)
                return (0, 0);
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
            _shared.BuffersWanted = 0;
    }

    /// <summary>Ring thread: asks the kernel to cancel an operation still in flight.</summary>
    public void Cancel(IoOp op, short version)
    {
        if (op.Core.Version != version || op.Done)
            return;

        if (op.InflightId < 0)
            return; // still pending or held: TryStart will see the token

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
            if (Volatile.Read(ref _shared.BuffersWanted) != 0)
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
