using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading.Tasks.Sources;

namespace DiskRing;

/// <summary>Work handed to a ring thread through its inbox.</summary>
internal abstract class RingWorkItem
{
    /// <summary>The link of the inbox (RingThread.Post): an item is in one inbox at a time.</summary>
    internal RingWorkItem? NextInInbox;

    public abstract void Execute();
}

/// <summary>Receives the completion of operations it issued (enumerators, writers) instead of an awaiter.</summary>
internal interface IOpTarget
{
    void OnOpCompleted(IoOp op);
}

/// <summary>
/// The object that owns a <see cref="RingCompletionCore"/> and carries its continuation to the thread pool
/// (<see cref="PoolContinuations"/>): pooled with the operation, so handing a continuation over allocates nothing.
/// </summary>
internal interface IPoolCarrier : IThreadPoolWorkItem
{
    /// <summary>The link of the stack of continuations kept while the pool is starved: a carrier is handed once at a time.</summary>
    ref IPoolCarrier? NextCaptive { get; }
}

/// <summary>
/// Continuation machinery shared by every awaitable of the executor (a ring-aware
/// <see cref="ManualResetValueTaskSourceCore{TResult}"/>). The rule that makes the executor cheap:
/// a completion signaled on a ring thread resumes an awaiter of that same ring <b>inline</b>, with no
/// allocation, no queue and no thread hop. An awaiter without a context (thread-pool code) resumes inline too
/// while the ring has time for it, and on the thread pool otherwise (see <see cref="ExternalContinuations"/>).
/// </summary>
internal struct RingCompletionCore
{
    private static readonly Action<object?> s_completed = static _ => Debug.Fail("sentinel");

    // null: pending, no awaiter; an awaiter's continuation: pending, awaited; s_completed: completed. The signal swaps
    // the sentinel in with one atomic exchange, which both takes the awaiter and publishes the completion: neither
    // side ever waits for the other.
    private Action<object?>? _continuation;
    private object? _state;
    private ExecutionContext? _executionContext;
    private object? _scheduler;
    private Exception? _error;
    private bool _pinned;                    // the awaiter runs under the signaling ring's context: always inline
    private Action<object?>? _queued;        // continuation handed to the thread pool through a carrier
    private object? _queuedState;
    private RingThread? _queuedBy;           // the ring that handed it over, and watches whether the pool starts it

    public short Version;

    /// <summary>Resume awaiters on the thread pool rather than inline on the ring thread.</summary>
    public bool RunAsynchronously;

    public readonly bool IsCompleted => ReferenceEquals(Volatile.Read(ref Unsafe.AsRef(in _continuation)), s_completed);

    private int _dispatches;

    public void Reset()
    {
        Version++;
        _dispatches = 0;
        _continuation = null;
        _state = null;
        _executionContext = null;
        _scheduler = null;
        _error = null;
        _pinned = false;
        _queued = null;
        _queuedState = null;
        _queuedBy = null;
        RunAsynchronously = false;
    }

    public readonly void Validate(short token)
    {
        if (token != Version)
            ThrowMisuse();
    }

    /// <summary>For GetResult: the token matches and the operation has completed (nothing is touched otherwise).</summary>
    public readonly void ValidateCompleted(short token)
    {
        if (token != Version)
            ThrowMisuse();
        if (!IsCompleted)
            ThrowPending(Version);
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowPending(short version) =>
        throw new InvalidOperationException($"GetResult was called on a pending operation (version {version}).");

    public readonly ValueTaskSourceStatus GetStatus(short token)
    {
        Validate(token);
        if (!IsCompleted)
            return ValueTaskSourceStatus.Pending;
        if (_error is null)
            return ValueTaskSourceStatus.Succeeded;
        return _error is OperationCanceledException ? ValueTaskSourceStatus.Canceled : ValueTaskSourceStatus.Faulted;
    }

    /// <summary>Throws the stored failure, or if the operation is not complete yet (GetResult misuse).</summary>
    public readonly void ThrowIfFailed()
    {
        if (!IsCompleted)
            ThrowMisuse();
        if (_error is not null)
            ExceptionDispatchInfo.Throw(_error);
    }

    /// <summary>
    /// Registers an awaiter. <paramref name="owner"/> is the ring that will signal the completion: awaiters on
    /// that ring are resumed inline. <paramref name="carrier"/> is the object that owns this core.
    /// </summary>
    public void OnCompleted(RingThread? owner, IPoolCarrier carrier, Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        Validate(token);
        if ((flags & ValueTaskSourceOnCompletedFlags.FlowExecutionContext) != 0)
            _executionContext = ExecutionContext.Capture();

        if ((flags & ValueTaskSourceOnCompletedFlags.UseSchedulingContext) != 0)
        {
            SynchronizationContext? context = SynchronizationContext.Current;
            if (context is RingSynchronizationContext ring)
            {
                if (owner is null || ring.Ring != owner)
                    _scheduler = context; // another ring: go back to it
                else
                    _pinned = true;       // code that lives on this ring (RingPool.Run): it stays there
            }
            else if (context is not null && context.GetType() != typeof(SynchronizationContext))
            {
                _scheduler = context;
            }
            else if (TaskScheduler.Current != TaskScheduler.Default)
            {
                _scheduler = TaskScheduler.Current;
            }
        }

        _state = state;
        Action<object?>? previous = Interlocked.CompareExchange(ref _continuation, continuation, null);
        if (previous is not null)
        {
            // Completed in the meantime (cross-thread race): the sentinel is there, the result is published.
            if (!ReferenceEquals(previous, s_completed))
                ThrowMisuse(); // a second awaiter

            // Never run inline here, that would recurse into the awaiter's MoveNext while it is still on
            // the stack. An awaiter that asked to resume on the ring still goes to the ring, so the behavior
            // does not depend on timing.
            if (!RunAsynchronously && owner is not null && _scheduler is null && _executionContext is null
                && (_pinned || owner.ExternalMode == ExternalContinuations.Inline))
                owner.Post(new Invocation(continuation, state));
            else
                Dispatch(continuation, state, forceAsync: true, carrier); // through the carrier: the pool's high-priority queue, no allocation
        }
    }

    /// <summary>
    /// Completion of an operation of <paramref name="ring"/>, signaled on its thread. <paramref name="carrier"/>
    /// is the object that owns this core: it carries the continuation to the thread pool when needed.
    /// </summary>
    public void SetResult(RingThread ring, IPoolCarrier carrier) => Signal(ring, carrier);

    /// <summary>Completion of something that is not bound to one ring's policy (enumerators, writers).</summary>
    public void SetResult(IPoolCarrier carrier) => Signal(null, carrier);

    public void SetException(Exception error, IPoolCarrier carrier)
    {
        _error = error;
        Signal(null, carrier);
    }

    public void SetException(Exception error, RingThread ring, IPoolCarrier carrier)
    {
        _error = error;
        Signal(ring, carrier);
    }

    /// <summary>
    /// Hands the continuation to the thread pool through the carrier. A ring thread counts what it hands over, and
    /// each start is counted back to it: that is how a ring sees that the pool no longer starts anything
    /// (RingThread.ObservePool), whatever the kind of operation.
    /// </summary>
    private void Hand(IPoolCarrier carrier, Action<object?> continuation, object? state)
    {
        _queuedState = state;
        RingThread? ring = RingThread.Current;
        _queuedBy = ring;
        Volatile.Write(ref _queued, continuation); // last: whoever takes it finds its state
        ring?.NoteHandedOver(carrier);
        PoolContinuations.Queue(carrier);
    }

    /// <summary>
    /// Runs the continuation handed over through the carrier, if it still waits: it belongs to whoever takes it first,
    /// the pool worker it was queued to, or a drainer while the pool is starved (<see cref="PoolContinuations"/>). A
    /// carrier that comes later finds nothing, or the continuation of the carrier's next use, which is just as due.
    /// </summary>
    public void RunQueued()
    {
        if (Volatile.Read(ref _queued) is null)
            return;
        Action<object?>? continuation = Interlocked.Exchange(ref _queued, null);
        if (continuation is null)
            return;

        // Taken: nothing hands this core over again before the continuation has run
        object? state = _queuedState;
        RingThread? handedBy = _queuedBy;
        _queuedState = null;
        _queuedBy = null;
        handedBy?.NoteStarted();
        continuation(state); // may recycle this core: nothing is touched afterwards
    }

    // One atomic exchange claims the continuation slot and publishes completion. Once an awaiter can observe the
    // sentinel it may consume the result and recycle this core for the next operation, so the signaling thread
    // reads nothing from it when no awaiter was registered. (Publishing completion and claiming the slot in two
    // steps let a late CompareExchange plant the sentinel into the next use of a recycled operation: double
    // resumption, found by the multi-ring stress in bench quick, see docs/experiments.md.)
    private void Signal(RingThread? ring, IPoolCarrier carrier)
    {
        Action<object?>? continuation = Interlocked.Exchange(ref _continuation, s_completed);
        SignalWindowHook?.Invoke();
        if (continuation is null)
            return; // no awaiter yet: it may consume the result from now on, the core is no longer ours

        // An awaiter is registered: it only runs when we dispatch it, so the core is still ours until then.
        object? state = _state;
        bool runAsynchronously = RunAsynchronously;
        if (ring is null || runAsynchronously || _executionContext is not null)
        {
            Dispatch(continuation, state, runAsynchronously, carrier);
            return;
        }

        // An awaiter that lives on a ring and is completed on that very ring (a log record, a writer over several
        // rings: whoever completes it was not known when it was awaited) runs here, as posting it there would.
        bool ownRing = _scheduler is RingSynchronizationContext context && context.Ring == ring;
        if (_scheduler is not null && !ownRing)
        {
            Dispatch(continuation, state, runAsynchronously, carrier);
            return;
        }

        ExternalContinuations mode = _pinned || ownRing ? ExternalContinuations.Inline : ring.ExternalMode;
        if (mode == ExternalContinuations.Inline)
        {
            continuation(state);
        }
        else if (mode == ExternalContinuations.Adaptive && ring.TryBeginInline())
        {
            ring.RunInline(continuation, state);
        }
        else
        {
            Hand(carrier, continuation, state);
        }
    }

    private static readonly bool s_checkDispatches = IoOp.TraceResets;

    /// <summary>Test hook: runs right after a completion is published, to widen the window where a fast awaiter recycles the core.</summary>
    internal static Action? SignalWindowHook;

    private void Dispatch(Action<object?> continuation, object? state, bool forceAsync, IPoolCarrier carrier)
    {
        if (s_checkDispatches && Interlocked.Increment(ref _dispatches) > 1)
            ThrowDispatchedTwice(Version, forceAsync);
        switch (_scheduler)
        {
            case SynchronizationContext context:
                context.Post(static s => ((Invocation)s!).Invoke(), new Invocation(continuation, state));
                return;
            case TaskScheduler scheduler:
                Task.Factory.StartNew(continuation, state, CancellationToken.None, TaskCreationOptions.DenyChildAttach, scheduler);
                return;
        }

        if (_executionContext is { } executionContext)
        {
            var invocation = new Invocation(continuation, state);
            if (forceAsync)
                ThreadPool.UnsafeQueueUserWorkItem(static s => s.Run(), new ContextInvocation(executionContext, invocation), preferLocal: false);
            else
                ExecutionContext.Run(executionContext, static s => ((Invocation)s!).Invoke(), invocation);
            return;
        }

        if (!forceAsync)
            continuation(state);
        else
            Hand(carrier, continuation, state);
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowDispatchedTwice(short version, bool forceAsync) =>
        throw new InvalidOperationException($"Continuation dispatched twice for version {version} (forceAsync {forceAsync}, thread {Environment.CurrentManagedThreadId}, ring {RingThread.Current?.Index}).");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowMisuse() =>
        throw new InvalidOperationException("The operation was awaited twice, or its result was read before it completed.");

    private sealed class Invocation(Action<object?> continuation, object? state) : RingWorkItem
    {
        public void Invoke() => continuation(state);

        public override void Execute() => continuation(state);
    }

    private sealed class ContextInvocation(ExecutionContext context, Invocation invocation)
    {
        public void Run() => ExecutionContext.Run(context, static s => ((Invocation)s!).Invoke(), invocation);
    }
}

/// <summary>
/// The thread pool's high-priority queue, where .NET itself runs the continuations of its I/O completions:
/// work queued there overtakes ordinary work items, so I/O keeps flowing when the pool is saturated or
/// starved. The entry point is internal to the runtime: without it, the ordinary queue is used.
/// </summary>
internal static class ThreadPoolHighPriority
{
    private static readonly Action<IThreadPoolWorkItem>? s_queue = Find();

    public static bool IsAvailable => s_queue is not null;

    public static void Queue(IThreadPoolWorkItem item)
    {
        if (s_queue is { } queue)
            queue(item);
        else
            ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false);
    }

    private static Action<IThreadPoolWorkItem>? Find()
    {
        try
        {
            return typeof(ThreadPool)
                .GetMethod("UnsafeQueueHighPriorityWorkItemInternal", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static, [typeof(IThreadPoolWorkItem)])
                ?.CreateDelegate<Action<IThreadPoolWorkItem>>();
        }
        catch (Exception)
        {
            return null;
        }
    }
}

/// <summary>
/// Where the continuations that must run on the thread pool go: its high-priority queue, as long as the pool starts
/// them. When a ring finds that it does not any more (every worker blocked by the application: starvation), they are
/// kept here instead, and a drainer, a thread of the library, runs them until the pool is fine again.
/// </summary>
/// <remarks>
/// <para>Why: a starved pool gets a new thread now and then (about one per second). That thread runs the queued
/// continuations, then takes one of the blocking items that starve the pool, for good, the first time its queue of
/// continuations is empty, which happens between any two I/O completions: each new thread serves one round of
/// continuations (measured: 63 reads per second for 64 callers). The awaiters of scans, streams, logs and writers
/// consumed from thread-pool code always resume through the pool, and so does every awaiter when the pool is asked
/// to run them all: without a drainer they stop with the pool. The default mode already keeps the continuations of
/// single operations on its rings when the pool stalls; a drainer does the same without holding a ring.</para>
/// <para>A continuation handed over belongs to whoever takes it first (RingCompletionCore.RunQueued). So a drainer
/// starts by taking what the rings of the stalled pool handed over lately and the pool never started (each ring
/// remembers its last ones), and the pool items left behind find nothing when a worker gets to them at last.</para>
/// <para>A drainer leaves when nothing came for 2 ms (the I/O is idle), or when a probe item queued to the pool
/// (every 20 ms once one started late) was started within 1 ms (the pool is fine again). More drainers come (one
/// per logical processor at most) while rings still see their continuations wait: heavy or blocking continuations
/// then run in parallel. Lock-free: a stack any thread pushes onto, taken whole by a drainer; process-wide, like
/// the thread pool.</para>
/// </remarks>
internal static class PoolContinuations
{
    private static readonly int s_maxDrainers = Environment.ProcessorCount;
    private static readonly long s_lingerTicks = Stopwatch.Frequency / 500;  // 2 ms without a continuation: the I/O is idle
    private static readonly long s_probeTicks = Stopwatch.Frequency / 50;    // after a probe that started late, the next one leaves 20 ms later
    private static readonly long s_promptTicks = Stopwatch.Frequency / 1000; // a probe started within 1 ms: the pool is fine
    private static readonly Probe s_probe = new();

    // The bottom of the stack. A carrier whose link is null is not in the stack; in it, its link is the carrier
    // below, or this one. That is what keeps a carrier from being pushed twice (see Keep).
    private static readonly IPoolCarrier s_bottom = new Bottom();

    private static IPoolCarrier? s_head;                 // kept continuations: pushed by any thread, taken whole by a drainer
    private static int s_drainers;                       // drainers running: above 0, continuations are kept here
    private static long s_probeSent;                     // when the probe was queued (0: none is out)
    private static long s_probeLatency = long.MaxValue;  // how long the last probe waited for a worker (MaxValue: no verdict yet)
    private static long s_nextProbe;                     // not before: the last probe started late

    /// <summary>Continuations taken by drainers so far, and drainers started (diagnostics, tests).</summary>
    internal static long Drained, Captures;

    /// <summary>Whether continuations are kept for a drainer right now.</summary>
    internal static bool IsCaptive => Volatile.Read(ref s_drainers) > 0;

    public static void Queue(IPoolCarrier carrier)
    {
        if (Volatile.Read(ref s_drainers) == 0)
        {
            ThreadPoolHighPriority.Queue(carrier);
            return;
        }

        Keep(carrier);

        // Against the last drainer leaving: it lowers the count (a full fence) before it takes what is left, and Keep
        // is a full fence before the count is read: one of the two sees the other. Seen gone, the pool gets it too
        // (whoever comes first runs it).
        if (Volatile.Read(ref s_drainers) == 0)
            ThreadPoolHighPriority.Queue(carrier);
    }

    /// <summary>
    /// Pushes a carrier, unless it is in the stack already. That happens: a carrier kept here may be served by a pool
    /// item left from an earlier hand-over, complete its next operation and be handed over again before a drainer
    /// took the stack. The drainer that reaches it runs whatever it carries then (the hand-over published its
    /// continuation before it came here, and the drainer takes the carrier out before it looks).
    /// </summary>
    private static void Keep(IPoolCarrier carrier)
    {
        if (Interlocked.CompareExchange(ref carrier.NextCaptive, s_bottom, null) is not null)
            return;
        IPoolCarrier? head = Volatile.Read(ref s_head);
        while (true)
        {
            Volatile.Write(ref carrier.NextCaptive, head ?? s_bottom);
            IPoolCarrier? seen = Interlocked.CompareExchange(ref s_head, carrier, head);
            if (ReferenceEquals(seen, head))
                return;
            head = seen;
        }
    }

    /// <summary>
    /// A ring of <paramref name="pool"/> found that the thread pool does not start what it hands over: a drainer, if
    /// there is none (<paramref name="another"/>: one more, if there is room; they do not keep up).
    /// </summary>
    public static void Capture(RingPool pool, bool another)
    {
        int drainers = Volatile.Read(ref s_drainers);
        while (drainers < (another ? s_maxDrainers : 1))
        {
            int seen = Interlocked.CompareExchange(ref s_drainers, drainers + 1, drainers);
            if (seen == drainers)
            {
                if (drainers == 0)
                    Volatile.Write(ref s_probeLatency, long.MaxValue); // a new episode: no verdict from an older one
                Interlocked.Increment(ref Captures);
                new Thread(() => Drain(pool), 256 * 1024) { IsBackground = true, Name = "DiskRing continuations" }.Start();
                return;
            }

            drainers = seen;
        }
    }

    /// <summary>A drainer thread, for as long as the thread pool is starved and continuations come.</summary>
    private static void Drain(RingPool pool)
    {
        // What the rings handed to the thread pool before they saw that it had stopped: it would wait there for
        // the next thread the pool creates
        foreach (RingThread ring in pool.Rings)
        {
            foreach (IPoolCarrier? carrier in ring.RecentlyHandedOver)
                carrier?.Execute(); // runs it only if it still waits
        }

        long dry = 0; // when it last found nothing (0: it just ran something)
        while (true)
        {
            // Looked at before it is taken: an exchange on an empty stack would pull its line away from the rings
            // that push onto it, on every round of every drainer
            IPoolCarrier? batch = Volatile.Read(ref s_head) is null ? null : Interlocked.Exchange(ref s_head, null);
            if (batch is not null)
            {
                if (Run(batch) >= Backlog)
                    Capture(pool, another: true); // that many waited for one thread: they do not keep up
                dry = 0;
            }

            long now = Stopwatch.GetTimestamp();
            if (batch is null && dry == 0)
                dry = now;
            bool leave = (batch is null && now - dry > s_lingerTicks) || PoolIsFine(now);
            if (leave)
            {
                if (Interlocked.Decrement(ref s_drainers) == 0 && Interlocked.Exchange(ref s_head, null) is { } last)
                    Run(last); // pushed before the count reached 0: nobody else would take them out of the stack
                return;
            }

            if (batch is null)
                Thread.SpinWait(32); // waiting for work (the next completion), not for another thread to release anything
        }
    }

    private const int Backlog = 64;

    /// <summary>Runs a batch, taken newest first, in the order it was handed over. Returns how many it held.</summary>
    private static int Run(IPoolCarrier newest)
    {
        // Reversed in place. Every link stays non-null meanwhile: these carriers are still "in the stack" for Keep.
        IPoolCarrier first = s_bottom;
        int count = 0;
        for (IPoolCarrier carrier = newest; !ReferenceEquals(carrier, s_bottom); count++)
        {
            IPoolCarrier next = carrier.NextCaptive!;
            carrier.NextCaptive = first;
            first = carrier;
            carrier = next;
        }

        Interlocked.Add(ref Drained, count);
        while (!ReferenceEquals(first, s_bottom))
        {
            IPoolCarrier next = first.NextCaptive!;
            Volatile.Write(ref first.NextCaptive, null); // out of the stack, then looked at: a hand-over from now on pushes it again
            first.Execute();
            first = next;
        }

        return count;
    }

    private sealed class Bottom : IPoolCarrier
    {
        private IPoolCarrier? _next;

        public ref IPoolCarrier? NextCaptive => ref _next;

        public void Execute()
        {
        }
    }

    /// <summary>
    /// The verdict of the last probe, and a new probe when it is time. A probe is a work item queued like a
    /// continuation: started at once, a worker was free (the pool is fine, and a drainer started for nothing leaves
    /// within a fraction of a millisecond); still waiting, or started late, there was none. Looked at on every round
    /// of a drainer: two reads.
    /// </summary>
    private static bool PoolIsFine(long now)
    {
        if (Volatile.Read(ref s_probeSent) != 0)
            return false; // the last probe still waits for a worker
        long latency = Volatile.Read(ref s_probeLatency);
        if (latency < s_promptTicks)
            return true;
        if (latency != long.MaxValue && now < Volatile.Read(ref s_nextProbe))
            return false; // the last one started late: the next one leaves a little later
        Volatile.Write(ref s_nextProbe, now + s_probeTicks);
        if (Interlocked.CompareExchange(ref s_probeSent, now, 0) == 0)
            ThreadPoolHighPriority.Queue(s_probe);
        return false;
    }

    private sealed class Probe : IThreadPoolWorkItem
    {
        public void Execute()
        {
            long sent = Volatile.Read(ref s_probeSent);
            if (sent == 0)
                return;
            Volatile.Write(ref s_probeLatency, Stopwatch.GetTimestamp() - sent);
            Volatile.Write(ref s_probeSent, 0);
        }
    }
}

/// <summary>Brings continuations of non-DiskRing awaits (timers, sockets...) back to the ring thread.</summary>
internal sealed class RingSynchronizationContext(RingThread ring) : SynchronizationContext
{
    public RingThread Ring { get; } = ring;

    public override void Post(SendOrPostCallback d, object? state) => Ring.Post(new PostedCallback(d, state));

    public override void Send(SendOrPostCallback d, object? state)
    {
        if (RingThread.Current != Ring)
            throw new NotSupportedException("Synchronous Send to a ring thread is not supported: it would block the caller on the ring.");
        d(state);
    }

    public override SynchronizationContext CreateCopy() => this;

    private sealed class PostedCallback(SendOrPostCallback callback, object? state) : RingWorkItem
    {
        public override void Execute() => callback(state);
    }
}

internal sealed class RunItem<T>(Func<ValueTask<T>> body) : RingWorkItem
{
    private readonly TaskCompletionSource<T> _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task<T> Task => _completion.Task;

    public override void Execute() => _ = DriveAsync();

    private async Task DriveAsync()
    {
        try
        {
            _completion.TrySetResult(await body());
        }
        catch (OperationCanceledException e)
        {
            _completion.TrySetCanceled(e.CancellationToken);
        }
        catch (Exception e)
        {
            _completion.TrySetException(e);
        }
    }
}
