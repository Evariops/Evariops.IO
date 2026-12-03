using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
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
/// The ring's state belongs to its thread alone; other threads reach it only through lock-free structures
/// (the inbox, the bitmap of returned buffers, the shared stack of operations).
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
    private int _collectionsSeen;          // garbage collections so far, as last read by this ring
    private int _collectionsObserved;      // the same, when this ring last thought the thread pool had stopped
    private long _handedOver;              // continuations this thread handed to the thread pool (every kind)
    private long _captureStamp;            // when this ring last asked for a drainer
    private long _shedRunSeen;
    private long _shedProgressStamp;
    private bool _poolStalled;

    // Direct I/O: single operations issued one after the other on an idle ring run as synchronous calls
    private const int DirectAfter = 4;     // consecutive operations issued on an empty ring before going direct
    private readonly bool _directIo;
    private readonly bool _shareFlushes;
    private readonly long _directSlowTicks; // a direct call longer than this (1 ms) sends the ring back to the I/O ring for a second
    private int _soloStreak;

    // Admission
    private long _takenOps;    // by the ring thread
    private long _directOffUntil;

    // Fields that other threads write (or read often), kept off the cache lines of the ring's own state
    private Shared _shared;

    // Written once, read by every thread that issues an operation or gives a buffer back: lines of their own. Kept among
    // the ring's fields, the queue limit shared a line with the count of free ids, and the buffer size (in the engine)
    // one with its count of operations in flight: every caller then took a line the ring writes with each operation.
    private CallerView _view;

    [StructLayout(LayoutKind.Explicit, Size = 192)]
    private struct CallerView
    {
        [FieldOffset(64)] public RingPool Pool;
        [FieldOffset(72)] public IndexRegistry<IoOp> OpRegistry;
        [FieldOffset(80)] public long[] ReturnedBuffers;
        [FieldOffset(88)] public NativeMemoryManager?[]? BufferMemory;
        [FieldOffset(96)] public nint Slab;
        [FieldOffset(104)] public int BufferSize;
        [FieldOffset(108)] public int QueueLimit;
        [FieldOffset(112)] public int Index;
    }

    // (Grouping these by writer, 128 bytes apart, was measured in phase 13: no difference at 16 or 256 callers.)
    [StructLayout(LayoutKind.Explicit, Size = 256)]
    private struct Shared
    {
        [FieldOffset(64)] public long PostedOps;       // by the threads that post
        [FieldOffset(72)] public long ShedRun;         // handed-over continuations started (by the thread pool, or a drainer)
        [FieldOffset(80)] public long Refused;         // operations refused by QueueLimit
        [FieldOffset(88)] public int Sleeping;         // 1 while the ring thread sleeps (or is about to)
        [FieldOffset(92)] public int UnconsumedDirect; // direct results not read yet: an operation issued now is not a dependent one
        [FieldOffset(96)] public long IdleTicks;       // time spent waiting for work (sleeping, spinning, in a direct call)
        [FieldOffset(104)] public long IdleSince;      // start of the current wait, 0 when working
        [FieldOffset(112)] public int BuffersWanted;   // operations wait for a slab buffer: returning one must wake the ring
        [FieldOffset(120)] public long Preemptions;    // times the ring thread was preempted (Linux, sampled every 10 ms)

        // The inbox: a lock-free stack (Treiber) that any thread pushes onto with one CAS; the ring thread takes
        // it whole and reverses it (first in, first out). On a line of its own: every poster writes it.
        [FieldOffset(128)] public RingWorkItem? InboxHead;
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

    // operations waiting for an in-flight slot or a buffer (FIFO; the size is a power of 2)
    private IoOp[] _pending = new IoOp[64];
    private int _pendingHead;
    private int _pendingCount;

    // completions popped in one batch (Reap is never re-entered: continuations it runs do not reap). A buffer of the
    // ring rather than a stackalloc: a method with a stackalloc in a loop skips tiered compilation (no PGO, the engine
    // call stays virtual) and cleared 512 bytes of stack on every call.
    private readonly RingCompletion[] _reaped = new RingCompletion[ReapBatch];

    // pools
    private readonly IoOp[] _ops;                    // idle operations of the ring thread (a stack)
    private int _opsCount;
    private readonly int _opsCap;                    // beyond this, operations recycled on the ring go to the shared stack (B2)
    private IndexStack _sharedOps;                   // idle operations of this home, rented and returned from any thread

    /// <summary>Operations created for this ring (their home).</summary>
    internal IndexRegistry<IoOp> OpRegistry => _view.OpRegistry;

    // cross-thread
    private RingWorkItem? _inboxBatch;               // ring thread: what is left of the inbox taken last (FIFO)
    private readonly int _returnedWords;             // words of the bitmap of buffers given back by other threads (_view.ReturnedBuffers)
    private const int ReturnedPad = 8;               // the bitmap starts and ends with 64 bytes that nothing uses: alone on its lines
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
    internal long InlinePauses;           // long inline continuations that sat through a garbage collection: not charged
    internal long PoolStalls;
    internal long DirectOps;
    internal long SharedFlushes;          // flushes served by a flush another one led (counted by the ring that elects the leader)

    /// <summary>Snapshot for stall diagnostics (racy reads, good enough to see where a ring is stuck).</summary>
    internal string DebugState =>
        $"ring {Index}: turns {Turns:N0}, sleeps {Sleeps:N0}, submits {Submits:N0} (partial {PartialSubmits}), completions {Completions:N0}, " +
        $"inlined {Inlined:N0}, shed {Shed:N0}, overruns {InlineOverruns:N0} (and {InlinePauses:N0} collections not charged), pool stalls {PoolStalls:N0}, direct {DirectOps:N0}, " +
        $"kernel calls {KernelCalls:N0}, wake-ups {WakesSent:N0}, timeouts {WaitTimeouts:N0}, " +
        $"in flight {_engine.InFlight}, unsubmitted {_engine.Unsubmitted}, pending {_pendingCount}, held flushes {_heldFlushes.Count}, parked flushes {_parkedFlushes}, shared flushes {SharedFlushes:N0}, " +
        $"inbox {(InboxEmpty ? "empty" : "not empty")}, buffers returned {(ReturnedBuffersEmpty ? "none" : "some")}, free ids {_freeIdCount}/{_depth}, free buffers {_freeBufferCount}/{_engine.BufferCount}, " +
        $"sleeping {Volatile.Read(ref _shared.Sleeping)}, stopping {_stopping}";

    public RingThread(RingPool pool, int index, RingPoolOptions options, nint pinMask)
    {
        _view.Pool = pool;
        _view.Index = index;
        _view.QueueLimit = options.QueueLimit;
        _view.OpRegistry = new IndexRegistry<IoOp>();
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
        _directSlowTicks = Stopwatch.Frequency / 1000;
        _pinMask = pinMask;
        _priority = options.Priority;
        _opsCap = 4 * _depth + 64;
        _ops = new IoOp[_opsCap];

        _engine = RingEngine.Create(_depth + CancelReserve, options);
        _view.Slab = (nint)_engine.Buffer(0);
        _view.BufferSize = _engine.BufferSize;
        _returnedWords = (options.Buffers + 63) / 64;
        _view.ReturnedBuffers = new long[ReturnedPad + _returnedWords + ReturnedPad];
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

    public RingPool Pool => _view.Pool;

    public int Index => _view.Index;

    public static RingThread? Current => t_current;

    public bool IsCurrent => t_current == this;

    /// <summary>Operations in the kernel (read from any thread: approximate).</summary>
    public int InFlight => _engine.InFlight;

    /// <summary>Operations waiting for this ring (read from any thread: approximate).</summary>
    public int Waiting => (int)(Volatile.Read(ref _shared.PostedOps) - Volatile.Read(ref _takenOps)) + Volatile.Read(ref _pendingCount);

    public string Backend => _engine.Description;

    internal long Refused => Volatile.Read(ref _shared.Refused);

    /// <summary>Idle operations kept by this ring (its own stack and the shared one): bounded (tests, B2). Racy reads, good enough for a bound.</summary>
    internal int IdleOps => Volatile.Read(ref _opsCount) + _sharedOps.CountApproximately(OpRegistry);

    internal long KernelCalls => Volatile.Read(ref _engine.KernelCalls);

    internal long WakesSent => Volatile.Read(ref _engine.WakesSent);

    internal long WaitTimeouts => Volatile.Read(ref _engine.WaitTimeouts);

    /// <summary>Any thread, before an operation is prepared: refuses it when too many already wait (QueueLimit).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Admit()
    {
        int limit = _view.QueueLimit;
        if (limit > 0 && Waiting >= limit)
            Refuse();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Refuse()
    {
        Interlocked.Increment(ref _shared.Refused);
        throw new RingOverloadedException(Waiting, _view.QueueLimit);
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

    public int BufferSize => _view.BufferSize;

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
        _collectionsSeen = GC.CollectionCount(0); // a collection from now on is one that an inline continuation may have sat through
        if (OperatingSystem.IsLinux() && now >= _nextContentionSample && Pool.Options.AdaptiveRings)
        {
            _nextContentionSample = now + Stopwatch.Frequency / 100;
            SampleContention();
        }

        Pool.MaybeRegulate(now, Index);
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

                if (_stopping && _engine.InFlight == 0 && _pendingCount == 0 && _heldFlushes.Count == 0 && _parkedFlushes == 0 && InboxEmpty)
                    break;

                Sleep();
            }
        }
        finally
        {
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

    /// <summary>
    /// Once per turn, and after a sleep that left continuations with the pool: is the thread pool starting what
    /// this ring handed to it? Every continuation handed over on this thread counts, whatever carries it (an
    /// operation, a log record, the consumer of a scan, a writer), and each start is counted back.
    /// </summary>
    private void ObservePool(long now)
    {
        long started = Volatile.Read(ref _shared.ShedRun);
        if (started != _shedRunSeen || started == _handedOver)
        {
            _shedRunSeen = started;
            _shedProgressStamp = now;
            _poolStalled = false;
        }
        else if (now - _shedProgressStamp > _poolStallTicks)
        {
            // The garbage collector stopped every thread meanwhile: the pool's workers did not have that time either
            // (taken for a stall, each collection started a drainer: -40 % with a collection every 200 ms)
            int collections = GC.CollectionCount(0);
            if (collections != _collectionsObserved)
            {
                _collectionsObserved = collections;
                _shedProgressStamp = now;
                return;
            }

            if (!_poolStalled)
                PoolStalls++;
            _poolStalled = true;

            // Nothing started for a hundred times as long: the pool's workers are blocked (starvation). Short of that
            // they are only late, and that ends by itself: with every ring at full load the ring threads, which run
            // above normal priority, leave the workers no processor for 10 to 30 ms at a time (traced: 50 items
            // pending in the pool, none completed, no collection). A drainer started then is one more thread fighting
            // for a processor: measured, -25 %. From now on continuations are kept for a drainer, a thread no blocking
            // work item takes away. One for every ring at first; one more each time this ring still sees nothing
            // start that long after.
            if (now - _shedProgressStamp > CaptureAfter * _poolStallTicks && now - _captureStamp > CaptureAfter * _poolStallTicks)
            {
                _captureStamp = now;
                PoolContinuations.Capture(Pool, another: PoolContinuations.IsCaptive);
            }
        }
    }

    private const int CaptureAfter = 100; // stall periods (1 ms) without a start before a drainer is asked for

    /// <summary>
    /// Ring thread: a continuation goes to the thread pool. The pool is looked at first (once per turn), before
    /// this one counts: a continuation handed over after a long idle time is not a pool that stopped. The ring
    /// remembers its last ones: a drainer takes those the pool never started.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void NoteHandedOver(IPoolCarrier carrier)
    {
        Debug.Assert(IsCurrent);
        if (_inlineStamp == 0)
        {
            long now = Stopwatch.GetTimestamp();
            _inlineStamp = now;
            _inlineTurnStart = now;
            ObservePool(now);
        }

        RecentlyHandedOver[(int)_handedOver & (RecentlyHandedOver.Length - 1)] = carrier;
        _handedOver++;
    }

    /// <summary>The last continuations this ring handed to the thread pool (read by drainers: racy, and a carrier that was served holds nothing).</summary>
    internal readonly IPoolCarrier?[] RecentlyHandedOver = new IPoolCarrier?[64];

    /// <summary>Thread pool: a continuation handed over by this ring starts running.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void NoteStarted() => Interlocked.Increment(ref _shared.ShedRun);

    /// <summary>Continuations this ring handed to the thread pool that have not started yet (any thread: approximate while the ring works).</summary>
    internal long HandedOverNotStarted => Volatile.Read(ref _handedOver) - Volatile.Read(ref _shared.ShedRun);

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
            NoteOverrun(now, burst);
    }

    /// <summary>
    /// Ring thread: the time just spent is the library's own (opening this ring's handle of a file, the first time an
    /// operation on that file reaches it), not the caller's continuation that issued the operation. Charged to the
    /// continuation, one such open (hundreds of µs behind a file-system filter) was an overrun on every ring: each
    /// file opened suspended inlining on each ring for 100 times as long.
    /// </summary>
    internal void ExcludeFromInline()
    {
        if (_inlineStamp == 0)
            return;
        long now = Stopwatch.GetTimestamp();
        _inlineStamp = now;
        _inlineTurnStart = now;
    }

    /// <summary>
    /// A continuation held the ring for more than four budgets. If the garbage collector ran since this ring last
    /// looked (<see cref="Regulate"/>, a few turns ago at most), the time is its pause, during which every thread
    /// was stopped, not the continuation's. Charged, each collection suspended inlining for 100 times its pause on
    /// every ring that was running a continuation: with a 16 to 21 ms collection eight times per second, 256 callers
    /// read 650K blocks per second instead of 921K (p50 266 to 381 µs instead of 168 to 178).
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void NoteOverrun(long now, long burst)
    {
        int collections = GC.CollectionCount(0);
        if (collections != _collectionsSeen)
        {
            _collectionsSeen = collections;
            InlinePauses++;
            return;
        }

        InlineOverruns++;
        _noInlineUntil = now + burst * InlineBackoff;
    }

    private bool DrainInbox()
    {
        int budget = 1024;
        bool any = false;
        while (budget-- > 0)
        {
            RingWorkItem? item = _inboxBatch;
            if (item is null)
            {
                if (Volatile.Read(ref _shared.InboxHead) is null)
                    break;
                item = TakeInbox();
            }

            _inboxBatch = item.NextInInbox;
            item.NextInInbox = null; // before it runs: it may be posted again
            any = true;
            item.Execute();
        }

        return any;
    }

    /// <summary>Takes every item posted so far, in the order they were posted.</summary>
    private RingWorkItem TakeInbox()
    {
        RingWorkItem? lifo = Interlocked.Exchange(ref _shared.InboxHead, null);
        RingWorkItem? fifo = null;
        while (lifo is not null)
        {
            RingWorkItem? next = lifo.NextInInbox;
            lifo.NextInInbox = fifo;
            fifo = lifo;
            lifo = next;
        }

        return fifo!;
    }

    /// <summary>Nothing posted waits for the ring (exact on the ring thread, a hint elsewhere).</summary>
    private bool InboxEmpty => _inboxBatch is null && Volatile.Read(ref _shared.InboxHead) is null;

    private bool ReturnedBuffersEmpty
    {
        get
        {
            foreach (ref long word in _view.ReturnedBuffers.AsSpan(ReturnedPad, _returnedWords))
            {
                if (Volatile.Read(ref word) != 0)
                    return false;
            }

            return true;
        }
    }

    private bool DrainReturnedBuffers()
    {
        bool any = false;
        long[] returned = _view.ReturnedBuffers;
        for (int w = 0; w < _returnedWords; w++)
        {
            ref long word = ref returned[ReturnedPad + w];
            if (Volatile.Read(ref word) == 0)
                continue;
            long bits = Interlocked.Exchange(ref word, 0);
            while (bits != 0)
            {
                FreeBuffer(w * 64 + BitOperations.TrailingZeroCount(bits));
                bits &= bits - 1;
                any = true;
            }
        }

        return any;
    }

    private int Reap()
    {
        int reaped = 0;
        IoOp?[] inflight = _inflight;
        Span<RingCompletion> batch = _reaped;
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
                    ThrowUnexpectedCompletion(id, op);
                inflight[id] = null;
                _freeIds[_freeIdCount++] = id;
                op.InflightId = -1;
                RingFile file = op.File!;
                long seq = op.Seq;
                int held = _heldFlushes.Count; // flushes held from now on (by the awaiter resumed below) did not count this operation
                if (op.Watch is not null)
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

    // Failures that cannot happen unless the library is broken, thrown out of line: the interpolated messages kept
    // in the hot methods cost a stack frame cleared on every call.
    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowUnexpectedCompletion(int id, IoOp? op) =>
        throw new InvalidOperationException($"Ring {Index}: completion for id {id} but the slot holds {(op is null ? "nothing" : $"an operation with id {op.InflightId}")}.");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowNotStartable(IoOp op) =>
        throw new InvalidOperationException($"Ring {Index}: starting an operation that is in flight ({op.InflightId}), done ({op.Done}) or reset ({op.File is null}).{op.History()}");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowRecycledTwice(IoOp op) =>
        throw new InvalidOperationException("An I/O operation was recycled twice." + op.History());

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowReleasedTwice() =>
        throw new InvalidOperationException("A buffer was released twice (an IoLease disposed twice?).");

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
        if (_handedOver != _shedRunSeen)
            ObservePool(t1); // continuations are with the pool: a ring that only sleeps would never see that it stopped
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
                // An engine that can look at its queue says so; the others are looked at by popping
                if (!InboxEmpty || !ReturnedBuffersEmpty || (_engine.PeeksCompletions ? _engine.HasCompletions : Reap() > 0))
                {
                    if (_adaptiveSpinLimit != 0)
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

        // Against a lost wake-up: a poster pushes (a full fence) then reads Sleeping; the ring writes Sleeping, then
        // reads the inbox behind a full fence. One of the two sees the other.
        Volatile.Write(ref _shared.Sleeping, 1);
        Interlocked.MemoryBarrier();
        if (!InboxEmpty || !ReturnedBuffersEmpty)
        {
            Volatile.Write(ref _shared.Sleeping, 0);
            return;
        }

        // P9: under load, with nothing posted, the engine may wait for a batch of completions (min_wait).
        // A ring that left continuations with the thread pool sleeps briefly, then looks whether they started.
        int batch = _minWait && _engine.InFlight >= 8 ? Math.Min(_engine.InFlight / 4, 16) : 1;
        _engine.Sleep(batch, brief: _handedOver != _shedRunSeen);

        Volatile.Write(ref _shared.Sleeping, 0);
        if (_adaptiveSpinLimit != 0 && _engine.InFlight > 0)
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

    /// <summary>Only with an adaptive spin (the caller checks: the timestamp is not free).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void NoteWait(long ticks)
    {
        long sample = Math.Min(ticks, _adaptiveSpinLimit * 4); // a timeout or a long idle period must not dominate
        _waitEstimate += (sample - _waitEstimate) / 8;
    }

    // =============================================================================================
    // Cross-thread entry points
    // =============================================================================================

    /// <summary>
    /// Any thread: hands work to the ring thread (one CAS) and wakes it if it sleeps. An item is in one inbox at a
    /// time: an item that is reused must not be posted again before it has started running.
    /// </summary>
    public void Post(RingWorkItem item)
    {
        Debug.Assert(item.NextInInbox is null && Volatile.Read(ref _shared.InboxHead) != item, "A work item was posted twice.");
        RingWorkItem? head = Volatile.Read(ref _shared.InboxHead);
        while (true)
        {
            item.NextInInbox = head;
            RingWorkItem? seen = Interlocked.CompareExchange(ref _shared.InboxHead, item, head);
            if (seen == head)
                break;
            head = seen;
        }

        Wake();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Wake()
    {
        if (Volatile.Read(ref _shared.Sleeping) == 1)
            WakeSleeping();
    }

    /// <summary>
    /// Out of line: the system call keeps its GC transition, and inlined into the caller it made every post (asleep or
    /// not) set up a P/Invoke frame and save eight registers.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void WakeSleeping()
    {
        if (Interlocked.Exchange(ref _shared.Sleeping, 0) == 1)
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
        int count = _opsCount;
        if (count > 0)
        {
            _opsCount = count - 1;
            return _ops[count - 1]; // the slot keeps its reference: every operation stays reachable from the registry anyway
        }

        return RentSharedOp();
    }

    /// <summary>Rents an operation from any thread: the thread's own cache first, then the ring's shared stack (lock-free).</summary>
    public IoOp RentSharedOp()
    {
        IoOp? op = OpCache.TryTake();
        if (op is not null)
        {
            if (op.Home.Pool == Pool)
            {
                op.Ring = this;
                return op;
            }

            // An operation of another pool, used by this thread before: it goes home. Used here, it would keep that
            // pool's ring (and everything the ring holds) alive for as long as it circulates in this pool.
            op.Home.ReturnShared(op);
        }

        if (_sharedOps.TryPop(OpRegistry, out int index))
        {
            op = OpRegistry[index];
            op.Ring = this;
            return op;
        }

        return new IoOp(this);
    }

    /// <summary>Any thread (the finalizer thread too): an idle operation of this home goes back to its shared stack.</summary>
    internal void ReturnShared(IoOp op)
    {
        Debug.Assert(op.Home == this);
        op.Ring = this;
        _sharedOps.Push(OpRegistry, op.PoolIndex);
    }

    /// <summary>Returns an operation to a pool, from any thread.</summary>
    public void Recycle(IoOp op)
    {
        op.Note(IoOp.Ev.Recycle);
        if (op.File is null)
            ThrowRecycledTwice(op);
        if (op.Direct)
            Interlocked.Decrement(ref _shared.UnconsumedDirect);
        op.Reset();
        if (IsCurrent)
        {
            // B2: operations rented off-ring whose awaiter resumed here would pile up for ever in the ring's own
            // stack (flows that end after one operation): beyond a working set, they go back to the shared stack.
            int count = _opsCount;
            if (count < _opsCap)
            {
                op.Ring = this;
                _ops[count] = op;
                _opsCount = count + 1;
                return;
            }
        }
        else if (OpCache.TryAdd(op))
        {
            return;
        }

        op.Home.ReturnShared(op);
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
            ThrowNotStartable(op);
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
        // Operations of one flow (or one request) usually carry the same token: the last one looked up is kept
        CancellationToken token = op.CancellationToken;
        TokenWatch? watch = _lastWatch;
        if (watch is null || !watch.Token.Equals(token))
        {
            if (!_watches.TryGetValue(token, out watch))
            {
                watch = _freeWatches.TryPop(out TokenWatch? free) ? free : new TokenWatch();
                watch.Token = token;
                _watches[token] = watch;
                // The callback gets the token itself, not the watch (recycled for other tokens). It may run at once.
                watch.Registration = token.UnsafeRegister(static (s, t) => { var ring = (RingThread)s!; ring.Post(new WatchedCancel(ring, t)); }, this);
            }

            _lastWatch = watch;
        }

        watch.Count++;
        op.Watch = watch; // completion finds it without looking the token up again
    }

    private void Unwatch(IoOp op)
    {
        var watch = (TokenWatch)op.Watch!;
        op.Watch = null;
        if (--watch.Count == 0)
        {
            _watches.Remove(watch.Token);
            if (_lastWatch == watch)
                _lastWatch = null;
            watch.Registration.Unregister();
            watch.Registration = default;
            watch.Token = default;
            _freeWatches.Push(watch);
        }
    }

    private TokenWatch? _lastWatch;

    /// <summary>Ring thread: a watched token was cancelled: cancel the ring's operations in flight that carry it.</summary>
    private void CancelWatched(CancellationToken token)
    {
        foreach (IoOp? op in _inflight)
        {
            if (op is not null && op.Watch is not null && op.CancellationToken.Equals(token))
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
        object? state = Volatile.Read(ref group.State);
        while (true)
        {
            if (state is null)
            {
                // no flush of the file runs: this one leads
                object? seen = Interlocked.CompareExchange(ref group.State, FlushGroup.Running, null);
                if (seen is null)
                {
                    flush.FlushLeader = true;
                    return false;
                }

                state = seen;
                continue;
            }

            // one runs: wait for the next one, on the stack of waiting flushes
            flush.FlushNext = state as IoOp; // null under the Running sentinel
            object? previous = Interlocked.CompareExchange(ref group.State, flush, state);
            if (previous == state)
                break;
            state = previous;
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
        for (IoOp? follower = leader.FlushFollowers; follower is not null;)
        {
            IoOp? next = follower.FlushNext; // read before it may complete and be recycled
            follower.FlushNext = null;
            follower.PostShared(IoOp.Posted.SharedFlushDone, status); // a parked flush is in no inbox: it carries itself
            follower = next;
        }

        leader.FlushFollowers = null;
        FlushGroup group = leader.File!.FlushGroupFor(leader.FlushMode);
        object? state = Volatile.Read(ref group.State);
        while (true)
        {
            if (state == FlushGroup.Running)
            {
                object? seen = Interlocked.CompareExchange(ref group.State, null, FlushGroup.Running);
                if (seen == FlushGroup.Running)
                    return; // nobody waited: the group is idle
                state = seen;
                continue;
            }

            // take every waiting flush; the group stays running: the next leader starts now
            object? previous = Interlocked.CompareExchange(ref group.State, FlushGroup.Running, state);
            if (previous == state)
                break;
            state = previous;
        }

        IoOp? waiting = (IoOp)state!, first = null; // the stack, latest first: reversed into issue order
        int count = 0;
        while (waiting is not null)
        {
            IoOp? next = waiting.FlushNext;
            waiting.FlushNext = first;
            first = waiting;
            waiting = next;
            count++;
        }

        IoOp nextLeader = first!;
        nextLeader.FlushLeader = true;
        nextLeader.FlushFollowers = nextLeader.FlushNext;
        nextLeader.FlushNext = null;
        SharedFlushes += count - 1;
        nextLeader.PostShared(IoOp.Posted.SharedFlushStart, 0);
    }

    /// <summary>Ring thread of <paramref name="flush"/>: the flush no longer waits for a shared flush.</summary>
    internal void Unpark(IoOp flush)
    {
        Debug.Assert(flush.Ring == this && IsCurrent);
        _parkedFlushes--;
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
        if (op.Target is not null || op.CancellationToken.CanBeCanceled || !(op.Kind is OpKind.Read or OpKind.Write || (linux && op.Kind == OpKind.Flush))
            || Volatile.Read(ref _shared.UnconsumedDirect) != 0 || !InboxEmpty)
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
                bigger[i] = _pending[(_pendingHead + i) & (_pending.Length - 1)];
            _pending = bigger;
            _pendingHead = 0;
        }

        _pending[(_pendingHead + _pendingCount) & (_pending.Length - 1)] = op;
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
            _pendingHead = (_pendingHead + 1) & (_pending.Length - 1);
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
            ThrowReleasedTwice();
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
            // context switch) when operations are waiting for a buffer. The bit is set with a full fence before
            // BuffersWanted is read; the ring sets BuffersWanted before it looks at the bits behind a fence.
            long bit = 1L << (buffer & 63);
            if ((Interlocked.Or(ref _view.ReturnedBuffers[ReturnedPad + (buffer >> 6)], bit) & bit) != 0)
                ThrowReleasedTwice();
            if (Volatile.Read(ref _shared.BuffersWanted) != 0)
                Wake();
        }
    }

    /// <summary>Any thread: the memory of a slab buffer (read from the callers' view, not from the engine the ring works on).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public byte* BufferPointer(int buffer) => (byte*)_view.Slab + (nint)buffer * _view.BufferSize;

    public Memory<byte> BufferMemory(int buffer)
    {
        NativeMemoryManager?[] managers = Volatile.Read(ref _view.BufferMemory) ?? InitBufferMemory();
        return (managers[buffer] ??= new NativeMemoryManager(BufferPointer(buffer), _view.BufferSize)).Memory;
    }

    private NativeMemoryManager?[] InitBufferMemory()
    {
        Interlocked.CompareExchange(ref _view.BufferMemory, new NativeMemoryManager?[_engine.BufferCount], null);
        return _view.BufferMemory!;
    }
}
