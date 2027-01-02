using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

/// <summary>
/// One executor: a dedicated thread that owns one I/O ring, for life. A service ring carries the operations of
/// ordinary code and resumes that code inline while it is short, handing the rest to the thread pool
/// (RingThread.Resumption). A code ring hosts the bodies passed
/// to <see cref="RingPool.Run{T}(Func{ValueTask{T}})"/>: their awaits resume on it inline, and the operations they
/// issue go directly into it. Any other thread goes through the inbox.
/// </summary>
/// <remarks>
/// One turn of the loop: drain the inbox, reap completions (which resumes the awaiters of code that lives on the ring
/// inline, and they issue new operations), submit everything built during the turn in one syscall, then sleep on
/// "completion OR inbox" when there is nothing left to do (on Linux the sleep is the submission).
/// The ring's state belongs to its thread alone; other threads reach it only through lock-free structures
/// (the inbox, the bitmap of returned buffers, the shared stack of operations).
/// </remarks>
internal sealed partial class RingThread
{
    private const nuint CancelBase = 0x4000_0000; // a cancellation's id: this plus its target's (above any in-flight id, below the engines' own)
    private const int CancelReserve = 8;
    private const int ReapBatch = 32;

    [ThreadStatic]
    private static RingThread? t_current;

    private readonly RingEngine _engine;
    private readonly RingSynchronizationContext _context;
    private readonly int _depth;
    private readonly int _submitBatch;
    private readonly ThreadPriority _priority;
    private readonly long _sliceNanoseconds; // Linux: the scheduler slice the thread asks for (0: the system's)

    // Adaptive resumption: inline continuations of awaiters that are not bound to this ring
    private readonly int _inlineBackoff;   // an overrun of d suspends inlining for 100 d: at most ~1 % of the ring's time (RingPoolOptions.InlineBackoffFactor)
    private readonly long _inlineBudget;   // Stopwatch ticks per turn
    private readonly long _overrunTicks;   // a continuation is an overrun beyond 4 budgets (a preemption or a DPC is not one; Tuning.OverrunFactor)
    private readonly long _poolStallTicks; // handed-over continuations not started for this long: the thread pool is stuck
    private long _inlineStamp;             // last timestamp taken in this turn (0: none yet)
    private long _inlineTurnStart;
    private long _noInlineUntil;
    private int _collectionsObserved;      // GC.CollectionCount(0), when this ring last thought the thread pool had stopped
    private long _handedOver;              // continuations this thread handed to the thread pool (every kind)
    private long _captureStamp;            // when this ring last asked for a drainer
    private long _shedRunSeen;
    private long _shedProgressStamp;
    private bool _poolStalled;
    private bool _stallLooked; // since the thread pool last started something this ring handed over, it was looked at once
    private long _stallPaused; // the collector's total pause time at that look (RingPool.PausedTicks)

    // Direct I/O: single operations issued one after the other on an idle ring run as synchronous calls
    private static readonly int DirectAfter = Tuning.DirectAfter; // consecutive operations issued on an empty ring before going direct (4)
    private static readonly long s_directOffTicks = Tuning.Ticks(Tuning.DirectOffMilliseconds); // a slow device: no direct call for a second
    private readonly bool _directIo;       // this ring's thread makes direct calls (code rings; service rings in the inline modes)
    private readonly bool _codeRing;       // hosts code started with RingPool.Run, and carries only its operations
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
        [FieldOffset(96)] public nint Slab;
        [FieldOffset(104)] public int BufferSize;
        [FieldOffset(108)] public int QueueLimit;
        [FieldOffset(112)] public int Index;
        [FieldOffset(116)] public int LeaseIndexBits;
        [FieldOffset(120)] public int[] BufferStates;      // per buffer (Lending)
    }

    // (Grouping these by writer, 128 bytes apart, made no difference at 16 or 256 callers.)
    [StructLayout(LayoutKind.Explicit, Size = 320)]
    private struct Shared
    {
        [FieldOffset(64)] public long PostedOps;       // by the threads that post
        [FieldOffset(72)] public long ShedRun;         // handed-over continuations started (by the thread pool, or a drainer)
        [FieldOffset(80)] public long Refused;         // operations refused by QueueLimit
        [FieldOffset(88)] public int Sleeping;         // 1 while the ring thread sleeps (or is about to), 2 while it looks for work (RingThread.Loop)
        [FieldOffset(92)] public int UnconsumedDirect; // direct results not read yet: an operation issued now is not a dependent one
        [FieldOffset(96)] public long IdleTicks;       // time spent waiting for work (sleeping, or in a direct call)
        [FieldOffset(104)] public long IdleSince;      // start of the current wait, 0 when working
        [FieldOffset(112)] public int BuffersWanted;   // operations wait for a slab buffer: returning one must wake the ring
        [FieldOffset(120)] public int Offers;          // 1 while it sleeps and would take a connection from another ring, 2 once it was called for one, 0 awake (RingThread.Balance)
        [FieldOffset(124)] public int LeftQuietly;     // 1 once something that is in no hurry was given to it without waking it, until it is about to sleep again (RingThread.Loop)
        [FieldOffset(116)] public int Crowd;           // completions of sockets per wake-up lately, in 16ths (RingThread.Streams)

        // The inbox: a lock-free stack (Treiber) that any thread pushes onto with one CAS; the ring thread takes
        // it whole and reverses it (first in, first out). On a line of its own: every poster writes it.
        [FieldOffset(128)] public RingWorkItem? InboxHead;
        [FieldOffset(136)] public long WokenAt;       // when a thread last woke it: that one has just posted something, and has this line

        // Linux: the ring thread's time waiting for a processor (schedstat run delay, ns) at its last sample, -1 before the
        // first: a hold is qualified against it (RingThread.Held). With it, the time the thread had run and when that was:
        // a wait that has not ended yet is what is missing between them.
        [FieldOffset(208)] public long WaitedAtSample;
        [FieldOffset(232)] public long RanAtSample;
        [FieldOffset(240)] public long SampledAt;

        // Linux, adaptive rings: the same run delay and the times the thread got a processor, as of the 10 ms sample only
        // (a pair from one read: RingPool.Regulate divides one by the other), -1 before the first
        [FieldOffset(216)] public long SampledWait;
        [FieldOffset(224)] public long SampledSlices;

        // A code ring held by its code (RingThread.Held): written by the ring before and after each piece, read by observers
        [FieldOffset(256)] public long HeldSince;       // when the piece of ring code running now started, 0 when none runs
        [FieldOffset(264)] public object? HeldBy;       // what it is (a state machine, a delegate, a work item), for the report; on a service ring, the inline continuation running now
        [FieldOffset(288)] public int InDirectCall;     // 1 while the ring's thread is in a direct call (it waits for the device)
        [FieldOffset(292)] public int Blocked;          // 1 while a piece of a request blocks, and the ring serves from inside its wait (RingThread.Requests)
        [FieldOffset(272)] public long ReportedSince;   // the start of the last piece reported while it lasted (once per piece)
        [FieldOffset(280)] public long HoldReports;     // holds reported, by whoever saw them
    }

    private long _nextContentionSample;

    // in-flight table: userData = id
    private readonly IoOp?[] _inflight;
    private readonly nint[] _inflightFiles;          // the handle each operation in flight was built with: what its cancellation names
    private readonly int[] _freeIds;
    private int _freeIdCount;
    private int _cancelsInFlight;
    private int _cancelsWanted;                      // operations in flight marked for a cancellation that waits for a place (CancelDone)
    private int _parkedFlushes;           // flushes of this ring waiting for a shared flush (TryShareFlush)

    // One registration per token and ring, not one per operation (a token shared by many callers would make
    // every operation register on the same source's lock: -30 % at 256 callers)
    private readonly Dictionary<CancellationToken, TokenWatch> _watches = [];
    private readonly Stack<TokenWatch> _freeWatches = new();

    // slab buffers
    private readonly int[] _freeBuffers;
    private int _freeBufferCount;
    private int _orphans;                                  // buffers still lent when the ring stopped (RingThread.Buffers)

    // operations waiting for an in-flight slot or a buffer (FIFO; the size is a power of 2)
    private OpQueue _slotWaits = new(64, IoOp.WaitsFor.Slot);
    private OpQueue _bufferWaits = new(16, IoOp.WaitsFor.Buffer);
    private readonly List<IoOp> _cancelledWaits = [];  // CancelWatched: the waiting operations of a cancelled token

    // completions popped in one batch (Reap is never re-entered: continuations it runs do not reap). A buffer of the
    // ring rather than a stackalloc: a method with a stackalloc in a loop skips tiered compilation (no PGO, the engine
    // call stays virtual) and cleared 512 bytes of stack on every call.
    private readonly RingCompletion[] _reaped = new RingCompletion[ReapBatch];

    // pools
    private readonly IoOp[] _ops;                    // idle operations of the ring thread (a stack)
    private int _opsCount;
    private readonly int _opsCap;                    // beyond this, operations recycled on the ring go to the shared stack
    private readonly int _maxRegistered;             // RegisteredOps
    private IndexStack _sharedOps;                   // idle operations of this home, rented and returned from any thread

    /// <summary>
    /// How many operations a ring registers: its working set (4,096 at the default depth). Beyond it, operations are
    /// ordinary objects, collected once dropped: a burst does not stay for the life of the pool, and a ValueTask
    /// dropped without being awaited does not keep its operation for ever.
    /// </summary>
    internal static int RegisteredOps(int depth) => 64 * depth;

    /// <summary>Operations created for this ring (their home).</summary>
    internal IndexRegistry<IoOp> OpRegistry => _view.OpRegistry;

    // cross-thread
    private RingWorkItem? _inboxBatch;               // ring thread: what is left of the inbox taken last (FIFO)
    private readonly int _returnedWords;             // words of the bitmap of buffers given back by other threads (_view.ReturnedBuffers)
    private const int ReturnedPad = 8;               // the bitmap starts and ends with 64 bytes that nothing uses: alone on its lines
    private volatile bool _stopping;
    private long _stopAt;                            // when Stop was called
    private bool _abandoned;                         // a second after Stop: the operations in flight were cancelled, those waiting failed

    // Set in the inbox when the ring has stopped: posting fails from then on
    private static readonly RingWorkItem s_closed = new NoOp();
    private readonly TaskCompletionSource _exited = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private object? _lastInlined; // the state of the last inline continuation (InlineSwitches)

    /// <summary>
    /// Set by the regulation (RingPool.Regulate): several flows of ordinary code crowd this service ring while other active rings have room, those of this set (bit i: ring i; 0: none).
    /// Each time the regulation asks (a new <see cref="SpreadEpoch"/>), <see cref="SpreadOperations"/> operations go there with their flows, each of them whole (RingForFlow).
    /// </summary>
    internal long SpreadRoom;
    internal int SpreadOperations;
    internal int SpreadEpoch;

    private const int Movers = 32;                 // those that keep several operations in flight are fewer. Any number of others may move in an epoch
    private (object? Flow, int To)[] _movers = []; // the last flows that moved in this epoch (the state of their continuations), and where each went
    private int _moverEpoch, _moverCount, _movesLeft, _lastRoom;

    // What serves the network on the rings counts here, for the metrics of the pool (RingMetrics): at the ends of a connection's life, and not at what it receives or sends.
    // Single writer: the ring thread. A connection may begin on one ring and end on another: only their sum tells how many there are
    internal static readonly string[] ConnectionKinds = ["accepted", "made"];
    internal static readonly string[] ConnectionEnds = ["closed", "reset", "cut", "lost"];
    internal readonly long[] ConnectionsBegun = new long[ConnectionKinds.Length];
    internal readonly long[] ConnectionsEnded = new long[ConnectionKinds.Length * ConnectionEnds.Length]; // by kind, then by end
    internal long AcceptFailures;
    internal long DatagramsReceived;
    internal long DatagramsNotTaken; // interlocked: the kernel dropped them, for their receiver did not follow
    internal long DatagramsNotSent;  // interlocked: any thread sends

    private long _tookInAt;

    /// <summary>When the ring last took completions from the kernel (<see cref="Stopwatch.GetTimestamp"/>), before it did anything of them; any thread.</summary>
    internal long TookInAt => Volatile.Read(ref _tookInAt);

    // counters (single writer: the ring thread)
    internal long Turns;
    internal long Posted; // items taken from the inbox: work handed to this ring by another thread (or posted to itself)
    internal long Sleeps;
    internal long Submits;
    internal long PartialSubmits;
    internal long Completions;
    internal long Inlined;
    internal long InlineSwitches;         // inline continuations of another flow (state) than the one before: several flows share the ring
    internal long Spread;                 // operations of ordinary code sent to another ring, so that their flow moves there (RingForFlow)
    internal long FlowsSpread;            // their flows
    internal long Shed;
    internal long InlineOverruns;
    internal long OverrunTicks;           // the time those overruns held the ring
    internal long MaxOverrunTicks;        // the longest of them (diagnostics)
    internal long InlineDebts;            // continuations over the budget on a dense ring, which suspended inlining for 100 times their excess
    internal long PenaltyHandOffs;        // continuations handed over by a penalty of the ring (a debt, an overrun, a faulty method), whose flow keeps the ring (RingPool.RingForCaller)
    internal long FaultyHandOffs;         // continuations handed over because their async method overran (FaultyCode)
    internal long InlinePauses;          // long inline continuations that sat through a garbage collection: not charged
    internal long InlineExcused;         // long inline continuations short of an overrun once compilations and waits for a processor are taken off
    internal long PoolStalls;
    internal long DirectOps;
    internal long DirectCutoffs;          // times a slow device sent the ring's direct calls back to the I/O ring for a second
    internal long SharedFlushes;          // flushes served by a flush another one led (counted by the ring that elects the leader)

    // Direct calls by kind (DirectKind), with their time in Stopwatch ticks (the ring is their single writer)
    internal readonly long[] DirectCalls = new long[4];
    internal readonly long[] DirectTicks = new long[4];

    /// <summary>The kinds of direct call, in the order of <see cref="DirectKind"/> (the values of the meter's tag).</summary>
    internal static readonly string[] DirectKindNames = ["read", "write", "write_through", "flush"];

    internal static int DirectKind(OpKind kind, bool writeThrough) => kind switch
    {
        OpKind.Read => 0,
        OpKind.Write => writeThrough ? 2 : 1,
        _ => 3,
    };

    /// <summary>Snapshot for stall diagnostics (racy reads, good enough to see where a ring is stuck).</summary>
    internal string DebugState =>
        $"ring {Index}: turns {Turns:N0}, sleeps {Sleeps:N0}, submits {Submits:N0} (partial {PartialSubmits}, while fetching {_engine.FetchSubmits}), completions {Completions:N0}, " +
        $"inlined {Inlined:N0}, shed {Shed:N0}, overruns {InlineOverruns:N0} (and {InlinePauses:N0} collections, {InlineExcused:N0} compilations or waits for a processor not charged), debts {InlineDebts:N0}, handed over by a penalty {PenaltyHandOffs:N0}, pool stalls {PoolStalls:N0}, direct {DirectOps:N0}, " +
        $"kernel calls {KernelCalls:N0}, wake-ups {WakesSent:N0}, timeouts {WaitTimeouts:N0}, " +
        $"in flight {_engine.InFlight}, unsubmitted {_engine.Unsubmitted}, waiting for a slot {_slotWaits.Count}, for a buffer {_bufferWaits.Count}, parked flushes {_parkedFlushes}, shared flushes {SharedFlushes:N0}, connections given {Given:N0}, taken {Taken:N0}, " +
        $"inbox {(InboxEmpty ? "empty" : "not empty")}, buffers returned {(ReturnedBuffersEmpty ? "none" : "some")}, free ids {_freeIdCount}/{_depth}, free buffers {_freeBufferCount}/{_engine.BufferCount}, " +
        $"sleeping {Volatile.Read(ref _shared.Sleeping)}, stopping {_stopping}";

    /// <param name="pool">The pool.</param>
    /// <param name="index">The ring's number in the pool.</param>
    /// <param name="options">The pool's options.</param>
    /// <param name="threadsReason">Linux: why the ring must run on worker threads (see RingEngine.Create), or null.</param>
    /// <param name="codeRing">A code ring (it hosts code started with RingPool.Run), or a service ring.</param>
    /// <param name="streams">Whether sockets will live on it (RingThread.Streams).</param>
    public RingThread(RingPool pool, int index, RingPoolOptions options, string? threadsReason = null, bool codeRing = false, bool streams = false)
    {
        _codeRing = codeRing;
        _view.Pool = pool;
        _view.Index = index;
        _view.QueueLimit = options.QueueLimit;
        _view.OpRegistry = new IndexRegistry<IoOp>();
        _depth = options.Depth;
        _submitBatch = options.SubmitBatch > 0 ? Math.Min(options.SubmitBatch, _depth) : Math.Max(1, _depth / 2);
        ExternalMode = options.ExternalContinuations;
        _inlineBudget = Math.Max(1, (long)(options.InlineBudget.TotalSeconds * Stopwatch.Frequency));
        _overrunTicks = (long)(_inlineBudget * Tuning.OverrunFactor);
        _inlineBackoff = options.InlineBackoffFactor;
        _poolStallTicks = Tuning.Ticks(Tuning.PoolStallMilliseconds); // 1 ms
        _shared.WaitedAtSample = -1;
        _shared.SampledWait = -1;
        _shared.SampledSlices = -1;
        // Who makes the synchronous call of a single operation on an idle ring. With ResumeMode.Ring (and the measurement
        // mode), the code that issued it resumes on the ring anyway: the ring makes the call. With ResumeMode.ThreadPool, a
        // service ring runs no ordinary code and must not hold its other operations behind one device: no direct call (the
        // callers' own, on their threads, blocked the thread pool's workers under load). Code rings always make theirs.
        // DirectAfter at its most: never a direct call, and no operation timed for one (two clock reads per solo operation)
        _directIo = options.DirectIo && DirectAfter != int.MaxValue && (codeRing || options.ExternalContinuations != ExternalContinuations.ThreadPool);
        _shareFlushes = options.ShareFlushes;
        _directSlowTicks = Math.Max(1, Stopwatch.Frequency * options.DirectSlowMicroseconds / 1_000_000);
        _priority = options.Priority;
        _lookTicks = options.MaxPerformance && OperatingSystem.IsLinux() ? Tuning.Ticks(Tuning.LookMicroseconds / 1000) : 0;
        _sliceNanoseconds = options.RingSlice.Ticks * 100;
        _opsCap = 4 * _depth + 64;
        _maxRegistered = RegisteredOps(_depth);
        _ops = new IoOp[_opsCap];

        _engine = RingEngine.Create(_depth + CancelReserve, options, threadsReason, streams);
        _engine.SubmitWhenFetching = codeRing; // a code ring's own code is all that waits behind it
        _view.Slab = (nint)_engine.Buffer(0);
        _view.BufferSize = _engine.BufferSize;
        _returnedWords = (options.Buffers + 63) / 64;
        _view.ReturnedBuffers = new long[ReturnedPad + _returnedWords + ReturnedPad];
        _inflight = new IoOp?[_depth];
        _inflightFiles = new nint[_depth];
        _freeIds = new int[_depth];
        _cancelPending = new byte[_depth];
        for (int i = _depth - 1; i >= 0; i--)
            _freeIds[_freeIdCount++] = i;
        _freeBuffers = new int[options.Buffers];
        _view.BufferStates = new int[options.Buffers];
        _view.LeaseIndexBits = System.Numerics.BitOperations.Log2((uint)Math.Max(options.Buffers, 1)) + 1;
        for (int i = options.Buffers - 1; i >= 0; i--)
            _freeBuffers[_freeBufferCount++] = i;

        _context = new RingSynchronizationContext(this);
        _shared.IdleSince = Stopwatch.GetTimestamp(); // without a thread it waits for work, as one that sleeps does
    }

    /// <summary>Whether this ring hosts code started with <see cref="RingPool.Run{T}(Func{ValueTask{T}})"/> (a code ring) rather than serving ordinary callers.</summary>
    public bool IsCodeRing => _codeRing;

    public RingPool Pool => _view.Pool;

    public int Index => _view.Index;

    public static RingThread? Current => t_current;

    // The service ring whose ordinary code this thread runs because a penalty of the ring handed it over (ResumeMode.Ring):
    // what it issues goes back to that ring, as it would have from the ring's thread (RingPool.RingForCaller)
    [ThreadStatic]
    private static RingThread? t_handedBy;

    internal static RingThread? HandedBy => t_handedBy;

    /// <summary>
    /// A thread of the pool or a drainer, before a continuation that a penalty of <paramref name="ring"/> handed over
    /// (null: any other): its next operations go to that ring. Returns what to restore after it (<see cref="LeaveHandedOver"/>).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static RingThread? EnterHandedOver(RingThread? ring)
    {
        RingThread? outer = t_handedBy;
        t_handedBy = ring;
        return outer;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void LeaveHandedOver(RingThread? outer) => t_handedBy = outer;

    public bool IsCurrent => t_current == this;

    /// <summary>Operations in the kernel (read from any thread: approximate).</summary>
    public int InFlight => _engine.InFlight;

    /// <summary>Code rings on io_uring: the calls that fetched completions and submitted a batch too (UringEngine.SubmitsWhenFetching).</summary>
    internal long FetchSubmits => Volatile.Read(ref _engine.FetchSubmits);

    /// <summary>Whether this ring submits in the call that fetches its completions: code rings only (tests).</summary>
    internal bool SubmitsWhileFetching => _engine.SubmitWhenFetching;

    /// <summary>Operations waiting for this ring (read from any thread: approximate).</summary>
    public int Waiting => (int)(Volatile.Read(ref _shared.PostedOps) - Volatile.Read(ref _takenOps)) + Volatile.Read(ref _slotWaits.Count) + Volatile.Read(ref _bufferWaits.Count);

    public string Backend => _engine.Description;

    internal long Refused => Volatile.Read(ref _shared.Refused);

    /// <summary>Idle operations kept by this ring (its own stack and the shared one): bounded (tests). Racy reads, good enough for a bound.</summary>
    internal int IdleOps => Volatile.Read(ref _opsCount) + _sharedOps.CountApproximately(OpRegistry);

    internal long KernelCalls => Volatile.Read(ref _engine.KernelCalls);

    internal long WakesSent => Volatile.Read(ref _engine.WakesSent);

    /// <summary>System calls that handed operations to the kernel (worker threads: one per operation).</summary>
    internal long KernelSubmissions => Volatile.Read(ref _engine.SubmitCalls);

    /// <summary>The operations those calls handed over.</summary>
    internal long SubmittedOperations => Volatile.Read(ref _engine.SubmittedOps);

    /// <summary>
    /// Sleeps that lasted as long as one may (<see cref="RingEngine.SafetyNanoseconds"/>), and after which there was something to do: nobody had woken the ring for it, or the wake-up was lost. Written by the ring.
    /// </summary>
    internal long WaitTimeouts;

    /// <summary>What was left to it without waking it is as if its wake-up had been lost (tests).</summary>
    internal void ForgetWhatWasLeftQuietly() => Volatile.Write(ref _shared.LeftQuietly, 0);

    private bool _sleepsToTheLimit, _foundSomething, _timeIsOver, _sleptOut; // ring thread: whether nothing else is to end the sleep at hand, whether something was there as it ended, whether the system said that its time was over, and whether the last one lasted that long though something had come

    /// <summary>A ring whose thread never started: its engine and slab are released.</summary>
    internal void DisposeUnstarted()
    {
        _engine.Dispose();
        _engine.FreeSlab();
    }

    /// <summary>Whether the ring runs on worker threads (Linux without io_uring, macOS).</summary>
    internal bool OnThreads => _engine is ThreadEngine;

    /// <summary>The same, for one that may have its io_uring later: another is made then (<see cref="RingPool.TryCodeRing"/>).</summary>
    internal bool OnThreadsForNow => _engine is ThreadEngine { IsForNow: true };

    /// <summary>Room in the ring's queues of waiting operations (tests).</summary>
    internal int WaitCapacity => _slotWaits.Capacity + _bufferWaits.Capacity;

    /// <summary>Whether the ring's slab was freed (tests).</summary>
    internal bool SlabFreed => _engine.SlabFreed;

    /// <summary>Where awaiters that are not bound to this ring resume.</summary>
    public ExternalContinuations ExternalMode { get; }

    public int BufferSize => _view.BufferSize;

    public int BufferCount => _engine.BufferCount;

    public int Depth => _depth;

    public Task Exited => _exited.Task;

    /// <summary>Cycles consumed by the ring thread so far (kernel time on its behalf included). Linux, macOS: nanoseconds of CPU time.</summary>
    public ulong CycleTime
    {
        get
        {
            if (OperatingSystem.IsLinux())
                return _tid != 0 ? (ulong)Linux.ClockNanoseconds(Linux.ThreadCpuClock(_tid)) : 0;
            if (OperatingSystem.IsMacOS())
                return Volatile.Read(ref _tid) is not 0 and int thread ? (ulong)MacOS.CpuNanoseconds(thread) : 0;
            return _threadHandle != 0 && QueryThreadCycleTime(_threadHandle, out ulong cycles) != 0 ? cycles : 0;
        }
    }

    /// <summary>Linux: the ring thread's id, once it started (0 before; the benchmark reads its counters in /proc). macOS: its Mach port.</summary>
    internal int ThreadId => Volatile.Read(ref _tid);

    /// <summary>
    /// Linux, adaptive rings: nanoseconds the ring thread has waited for a processor, and the times it got one, as of its
    /// last sample (every 10 ms); -1: unknown. Any thread: the pair may straddle a sample (a moving average absorbs it).
    /// </summary>
    internal long SampledWait(out long slices)
    {
        slices = Volatile.Read(ref _shared.SampledSlices);
        return Volatile.Read(ref _shared.SampledWait);
    }

    private nint _threadHandle;
    private int _tid;

    private static readonly int CaptureAfter = Tuning.CaptureAfter; // stall periods (1 ms) without a start before a drainer is asked for (100)

    /// <summary>The last continuations this ring handed to the thread pool (read by drainers: racy, and a carrier that was served holds nothing).</summary>
    internal readonly IPoolCarrier?[] RecentlyHandedOver = new IPoolCarrier?[64];

    private TokenWatch? _lastWatch;
}
