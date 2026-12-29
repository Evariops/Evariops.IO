using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings;

/// <summary>
/// Continuation machinery shared by every awaitable of the executor (a ring-aware
/// <see cref="ManualResetValueTaskSourceCore{TResult}"/>). The rule that makes the executor cheap:
/// a completion signaled on a ring thread resumes an awaiter of that same ring <b>inline</b>, with no
/// allocation, no queue and no thread hop: ring code always, ordinary code while it is short with
/// <see cref="ResumeMode.Ring"/> (the default). Other awaiters resume on the thread pool, and so does the Post of a
/// context an awaiter captured: a ring never runs an application's context.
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
    private bool _pinned;                    // the awaiter lives on the signaling ring (its context, or code of that code ring): always inline
    private Action<object?>? _queued;        // continuation handed to the thread pool through a carrier (its state stays in _state)
    private RingThread? _queuedBy;           // the ring that handed it over, and watches whether the pool starts it
    private bool _queuedKeepsRing;           // handed over by a penalty of that ring: the flow's next operations go back there

    public short Version;

    /// <summary>Resume awaiters on the thread pool rather than inline on the ring thread.</summary>
    public bool RunAsynchronously;

    public readonly bool IsCompleted => ReferenceEquals(Volatile.Read(in _continuation), s_completed);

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
        _queuedBy = null;
        _queuedKeepsRing = false;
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
        else if (owner is { IsCodeRing: true } && owner.IsCurrent && SynchronizationContext.Current is { } current)
        {
            // Code of a code ring that awaits an operation of that ring without its context (ConfigureAwait(false)): it needs
            // no context, and the thread that completes the operation is the one it runs on. It stays: handed to the thread
            // pool past the turn's budget, a code ring's flow left its core for another, and came back through a post (an
            // S3 GET at 256 connections: 4.7 % of the node's CPU on the pool, and its hops).
            if (current is RingSynchronizationContext)
                _pinned = true;
            else if (current is RingRequestContext)
                _scheduler = current; // a request goes on with its context all the same: without it, nobody would be told that it blocks
        }

        _state = state;
        Action<object?>? previous;
        if (carrier is IoOp && owner!.IsCurrent)
        {
            // An operation completes on its ring's thread, which is this one: nothing races with this registration
            previous = _continuation;
            if (previous is null)
            {
                _continuation = continuation;
                return;
            }
        }
        else
        {
            previous = Interlocked.CompareExchange(ref _continuation, continuation, null);
        }

        if (previous is not null)
        {
            // Completed in the meantime (cross-thread race): the sentinel is there, the result is published.
            if (!ReferenceEquals(previous, s_completed))
                ThrowMisuse(); // a second awaiter

            // Never run inline here, that would recurse into the awaiter's MoveNext while it is still on the stack. The
            // completion goes to the ring that completed the operation, as if it came now: the ring resumes it by its mode
            // (inline, or handed over), so the behavior does not depend on timing, and a continuation it hands over is
            // counted (it sees a starved pool, a drainer takes it). Handed over from here, by a thread outside the pool,
            // it was known to no ring and waited for the pool's next new thread.
            if (owner is not null && _scheduler is null
                && owner.TryPost(new LateContinuation(owner, continuation, state, _executionContext, RunAsynchronously, _pinned)))
                return;
            Dispatch(continuation, state, forceAsync: true, carrier); // no ring, or it stopped: through the carrier to the pool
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
    private void Hand(IPoolCarrier carrier, Action<object?> continuation, object? state, bool keepsRing = false)
    {
        Debug.Assert(ReferenceEquals(state, _state), "a continuation handed over takes its state from the core");
        RingThread? ring = RingThread.Current;
        _queuedBy = ring;
        _queuedKeepsRing = keepsRing;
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

        // Taken: nothing hands this core over again, nor registers another awaiter (whose state would replace this
        // one's), before the continuation has run
        object? state = _state;
        RingThread? handedBy = _queuedBy;
        bool keepsRing = _queuedKeepsRing;
        _queuedBy = null;
        _queuedKeepsRing = false;
        handedBy?.NoteStarted();
        if (_scheduler is { } scheduler)
        {
            Schedule(scheduler, continuation, state); // handed over so that the application's scheduler is called off the ring (Dispatch)
            return;
        }

        RingThread? outer = RingThread.EnterHandedOver(keepsRing ? handedBy : null); // the flow's next operations go back to its ring
        try
        {
            if (_executionContext is { } context)
                new Invocation(continuation, state, context).Invoke(); // may recycle this core: nothing is touched afterwards
            else
                continuation(state);
        }
        finally
        {
            RingThread.LeaveHandedOver(outer);
        }
    }

    // One atomic exchange claims the continuation slot and publishes completion. Once an awaiter can observe the
    // sentinel it may consume the result and recycle this core for the next operation, so the signaling thread
    // reads nothing from it when no awaiter was registered. (Publishing completion and claiming the slot in two
    // steps let a late CompareExchange plant the sentinel into the next use of a recycled operation: double
    // resumption, found by a multi-ring stress run.)
    private void Signal(RingThread? ring, IPoolCarrier carrier)
    {
        // With an awaiter there already, nobody else writes the slot any more: a plain store, no exchange.
        Action<object?>? continuation = Volatile.Read(ref _continuation);
        if (continuation is not null)
            Volatile.Write(ref _continuation, s_completed);
        else
            continuation = Interlocked.Exchange(ref _continuation, s_completed);
        RaceWindow.AtSignal();
        if (continuation is null)
            return; // no awaiter yet: it may consume the result from now on, the core is no longer ours

        // An awaiter is registered: it only runs when we dispatch it, so the core is still ours until then.
        object? state = _state;
        bool runAsynchronously = RunAsynchronously;

        // Ordinary code that a service ring resumed, and that waits there for an enumerator or a writer: it goes on under the
        // rules of any ordinary code. As code that lives on the ring, it had no budget, nobody counted what it took, and the
        // report of a held ring named nobody: a consumer that hashed each block held its neighbours for 17 ms at a time
        if (ring is null && !runAsynchronously && _scheduler is null && RingThread.Current is { IsCodeRing: false } service)
            ring = service;
        if (ring is null || runAsynchronously)
        {
            Dispatch(continuation, state, runAsynchronously, carrier);
            return;
        }

        // An awaiter that lives on a ring and is completed on that very ring (a log record, a writer over several
        // rings: whoever completes it was not known when it was awaited) runs here, as posting it there would.
        bool ownRing = _scheduler is RingSynchronizationContext context && context.Ring == ring;
        if (ring.HostsRequests && SignalRequest(ring, carrier, continuation, state, ownRing))
            return;
        if (_scheduler is not null && !ownRing)
        {
            Dispatch(continuation, state, runAsynchronously, carrier);
            return;
        }

        // The awaiter's ExecutionContext, when it flows one, wraps the continuation wherever the mode sends it (inline,
        // counted against the turn's budget, or to the thread pool through RunQueued)
        ExternalContinuations mode = _pinned || ownRing ? ExternalContinuations.Inline : ring.ExternalMode;
        if (mode == ExternalContinuations.Inline)
        {
            long since = ring.EnterCode(state); // a code ring times its code (RingThread.Held); nothing on a service ring
            if (_executionContext is null)
                continuation(state);
            else
                new Invocation(continuation, state, _executionContext).Invoke();
            ring.LeaveCode(since);
        }
        else if (mode == ExternalContinuations.Adaptive && ring.TryBeginInline() && !ring.IsFaulty(state))
        {
            if (_executionContext is null)
                ring.RunInline(continuation, state, state);
            else
                ring.RunInline(static s => ((Invocation)s!).Invoke(), new Invocation(continuation, state, _executionContext), state);
        }
        else
        {
            // Handed over by a penalty of its ring (a debt, an overrun, a faulty method) rather than beyond the turn's
            // budget: the flow keeps its ring (RingPool.RingForCaller)
            bool keepsRing = mode == ExternalContinuations.Adaptive && ring.InPenalty(state);
            if (keepsRing)
                ring.PenaltyHandOffs++;
            Hand(carrier, continuation, state, keepsRing);
        }
    }

    /// <summary>
    /// On a ring that serves sockets (<see cref="RingThread.HostsRequests"/>), an awaiter that is not of the ring's own code
    /// is a request's: it goes on there once the batch is handled, with the context of the requests. While a piece of code
    /// below blocks, the ring's own code waits for its turn. False when neither is the case.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool SignalRequest(RingThread ring, IPoolCarrier carrier, Action<object?> continuation, object? state, bool ownRing)
    {
        if (_pinned || ownRing)
        {
            if (!ring.IsBlocked)
                return false;
            SignalAside(ring, continuation, state);
            return true;
        }

        if (_scheduler is not null && !(_scheduler is RingRequestContext requests && requests.Ring == ring))
            return false;
        if (!ring.TakesStreamCode)
        {
            _scheduler = null; // the request goes on with the thread pool, as all of them for now
            Hand(carrier, continuation, state);
        }
        else if (_executionContext is null)
        {
            ring.RunSoon(continuation, state, _scheduler as RingRequestContext, request: true);
        }
        else
        {
            ring.RunSoon(s_invoke, new Invocation(continuation, state, _executionContext), _scheduler as RingRequestContext, request: true);
        }

        return true;
    }

    /// <summary>Ring thread, blocked: the ring's own code goes on once the piece that blocks returns.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void SignalAside(RingThread ring, Action<object?> continuation, object? state) => ring.SetAside(new Invocation(continuation, state, _executionContext));

    private static readonly Action<object?> s_invoke = static s => ((Invocation)s!).Invoke();

    private static readonly bool s_checkDispatches = IoOp.TraceResets;

    private void Dispatch(Action<object?> continuation, object? state, bool forceAsync, IPoolCarrier carrier)
    {
        if (s_checkDispatches && Interlocked.Increment(ref _dispatches) > 1)
            ThrowDispatchedTwice(Version, forceAsync);
        if (_scheduler is { } scheduler)
        {
            // Another ring's context: the library's own post (one CAS into that ring's inbox). Any other context or
            // scheduler is the application's code, and a ring runs none: its Post goes through the thread pool (RunQueued).
            if (scheduler is RingSynchronizationContext or RingRequestContext || RingThread.Current is null)
                Schedule(scheduler, continuation, state);
            else
                Hand(carrier, continuation, state);
            return;
        }

        if (forceAsync)
        {
            Hand(carrier, continuation, state); // through the carrier, the context restored by RunQueued
            return;
        }

        // Inline: the awaiter lives on the ring that completes it (a scan, a log, a writer completing code of its ring)
        RingThread? current = RingThread.Current;
        if (current is { IsBlocked: true })
        {
            SignalAside(current, continuation, state);
            return;
        }

        long since = current?.EnterCode(state) ?? 0;
        if (_executionContext is null)
            continuation(state);
        else
            new Invocation(continuation, state, _executionContext).Invoke();
        current?.LeaveCode(since);
    }

    /// <summary>The continuation goes to the awaiter's context or task scheduler.</summary>
    private static void Schedule(object scheduler, Action<object?> continuation, object? state)
    {
        if (scheduler is SynchronizationContext context)
            context.Post(static s => ((Invocation)s!).Invoke(), new Invocation(continuation, state));
        else
            Task.Factory.StartNew(continuation, state, CancellationToken.None, TaskCreationOptions.DenyChildAttach, (TaskScheduler)scheduler);
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowDispatchedTwice(short version, bool forceAsync) =>
        throw new InvalidOperationException($"Continuation dispatched twice for version {version} (forceAsync {forceAsync}, thread {Environment.CurrentManagedThreadId}, ring {RingThread.Current?.Index}).");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowMisuse() =>
        throw new InvalidOperationException("The operation was awaited twice, or its result was read before it completed.");

    /// <summary>A continuation and its state, and the ExecutionContext it runs in when its awaiter flows one.</summary>
    private sealed class Invocation(Action<object?> continuation, object? state, ExecutionContext? context = null) : RingWorkItem
    {
        public void Invoke()
        {
            if (context is null)
                continuation(state);
            else
                ExecutionContext.Run(context, static s => ((Invocation)s!).InvokeHere(), this);
        }

        private void InvokeHere() => continuation(state);

        public override void Execute() => Invoke();

        // Posted to its ring (an awaiter that lives there, completed before it registered): the awaiter's code
        internal override bool IsApplicationCode => true;

        internal override string Describe() => RingEvents.Describe(state ?? continuation);

        internal override object? ContinuationState => state;
    }

    /// <summary>
    /// The continuation of an operation that completed before it was registered, posted to the operation's ring: the
    /// ring resumes it by its mode, or hands it over counted, through this item, which belongs to whoever takes it first
    /// (the thread pool or a drainer). Allocated, on this race only.
    /// </summary>
    private sealed class LateContinuation(RingThread ring, Action<object?> continuation, object? state, ExecutionContext? context, bool handOff, bool pinned)
        : RingWorkItem, IPoolCarrier
    {
        private IPoolCarrier? _nextCaptive;
        private int _taken;
        private bool _keepsRing; // handed over by a penalty of its ring: the flow's next operations go back there (Hand)

        ref IPoolCarrier? IPoolCarrier.NextCaptive => ref _nextCaptive;

        internal override bool RunsCode => pinned; // a request's goes on at once, where it can (RunSoon)

        private static readonly Action<object?> s_invokeLate = static s => ((LateContinuation)s!).Invoke();

        /// <summary>On the ring: inline as the ring's mode allows, handed over otherwise.</summary>
        public override void Execute()
        {
            if (!pinned && !handOff && ring.HostsRequests)
            {
                ring.RunSoon(s_invokeLate, this, null, request: true); // as SignalRequest
                return;
            }

            ExternalContinuations mode = pinned ? ExternalContinuations.Inline : ring.ExternalMode;
            if (!handOff && mode == ExternalContinuations.Inline)
            {
                Invoke();
            }
            else if (!handOff && mode == ExternalContinuations.Adaptive && ring.TryBeginInline() && !ring.IsFaulty(state))
            {
                ring.RunInline(static s => ((LateContinuation)s!).Invoke(), this, state);
            }
            else
            {
                // Not rare: without this, a flow that a penalty hands over left its ring at its first late completion,
                // as all of them did before 866258d (its test failed 8 runs in 12 on .NET 11, either engine; none on .NET 10)
                _keepsRing = !handOff && mode == ExternalContinuations.Adaptive && ring.InPenalty(state);
                if (_keepsRing)
                    ring.PenaltyHandOffs++;
                ring.NoteHandedOver(this);
                PoolContinuations.Queue(this);
            }
        }

        /// <summary>The thread pool or a drainer, whichever comes first.</summary>
        void IThreadPoolWorkItem.Execute()
        {
            if (Interlocked.Exchange(ref _taken, 1) != 0)
                return;
            ring.NoteStarted();
            RingThread? outer = RingThread.EnterHandedOver(_keepsRing ? ring : null);
            try
            {
                Invoke();
            }
            finally
            {
                RingThread.LeaveHandedOver(outer);
            }
        }

        private void Invoke()
        {
            if (context is null)
                continuation(state);
            else
                ExecutionContext.Run(context, static s => ((LateContinuation)s!).InvokeHere(), this);
        }

        private void InvokeHere() => continuation(state);

        internal override bool IsApplicationCode => true;

        internal override string Describe() => RingEvents.Describe(state ?? continuation);

        internal override object? ContinuationState => state;
    }
}
