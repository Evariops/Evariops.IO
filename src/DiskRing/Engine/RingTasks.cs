using System.Diagnostics;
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
            throw new InvalidOperationException($"GetResult was called on a pending operation (version {Version}).");
    }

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
    /// that ring are resumed inline.
    /// </summary>
    public void OnCompleted(RingThread? owner, Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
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
                Dispatch(continuation, state, forceAsync: true);
        }
    }

    public void SetResult() => Signal(null, null);

    public void SetException(Exception error)
    {
        _error = error;
        Signal(null, null);
    }

    /// <summary>
    /// Completion of an operation of <paramref name="ring"/>, signaled on its thread. <paramref name="carrier"/>
    /// is the object that owns this core: it carries the continuation to the thread pool when needed.
    /// </summary>
    public void SetResult(RingThread ring, IThreadPoolWorkItem carrier) => Signal(ring, carrier);

    /// <summary>Completion of something that is not bound to one ring's policy (enumerators, writers).</summary>
    public void SetResult(IThreadPoolWorkItem carrier) => Signal(null, carrier);

    public void SetException(Exception error, IThreadPoolWorkItem carrier)
    {
        _error = error;
        Signal(null, carrier);
    }

    public void SetException(Exception error, RingThread ring, IThreadPoolWorkItem carrier)
    {
        _error = error;
        Signal(ring, carrier);
    }

    /// <summary>Thread pool: runs the continuation queued by <see cref="Signal"/> through the carrier.</summary>
    public void RunQueued()
    {
        Action<object?> continuation = _queued!;
        object? state = _queuedState;
        _queued = null;
        _queuedState = null;
        continuation(state); // may recycle this core: nothing is touched afterwards
    }

    // One atomic exchange claims the continuation slot and publishes completion. Once an awaiter can observe the
    // sentinel it may consume the result and recycle this core for the next operation, so the signaling thread
    // reads nothing from it when no awaiter was registered. (Publishing completion and claiming the slot in two
    // steps let a late CompareExchange plant the sentinel into the next use of a recycled operation: double
    // resumption, found by the multi-ring stress in bench quick, see docs/experiments.md.)
    private void Signal(RingThread? ring, IThreadPoolWorkItem? carrier)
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
        else if (carrier is not null)
        {
            _queued = continuation;
            _queuedState = state;
            ThreadPoolHighPriority.Queue(carrier);
        }
        else
        {
            ThreadPool.UnsafeQueueUserWorkItem(continuation, state, preferLocal: false);
        }
    }

    private static readonly bool s_checkDispatches = IoOp.TraceResets;

    /// <summary>Test hook: runs right after a completion is published, to widen the window where a fast awaiter recycles the core.</summary>
    internal static Action? SignalWindowHook;

    private void Dispatch(Action<object?> continuation, object? state, bool forceAsync, IThreadPoolWorkItem? carrier = null)
    {
        if (s_checkDispatches && Interlocked.Increment(ref _dispatches) > 1)
            throw new InvalidOperationException($"Continuation dispatched twice for version {Version} (forceAsync {forceAsync}, thread {Environment.CurrentManagedThreadId}, ring {RingThread.Current?.Index}).");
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
        {
            continuation(state);
        }
        else if (carrier is not null)
        {
            _queued = continuation;
            _queuedState = state;
            ThreadPoolHighPriority.Queue(carrier);
        }
        else
        {
            ThreadPool.UnsafeQueueUserWorkItem(continuation, state, preferLocal: false);
        }
    }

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
