using System.Diagnostics;
using System.Runtime.ExceptionServices;
using System.Threading.Tasks.Sources;

namespace DiskRing;

/// <summary>Work handed to a ring thread through its inbox.</summary>
internal abstract class RingWorkItem
{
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
/// allocation, no queue and no thread hop. Anything else goes to the thread pool or to the captured context.
/// </summary>
internal struct RingCompletionCore
{
    private static readonly Action<object?> s_completed = static _ => Debug.Fail("sentinel");

    private Action<object?>? _continuation;
    private object? _state;
    private ExecutionContext? _executionContext;
    private object? _scheduler;
    private Exception? _error;
    private volatile bool _completed;

    public short Version;

    /// <summary>Resume awaiters on the thread pool rather than inline on the ring thread.</summary>
    public bool RunAsynchronously;

    public readonly bool IsCompleted => _completed;

    private int _dispatches;

    public void Reset()
    {
        Version++;
        _dispatches = 0;
        _completed = false;
        _continuation = null;
        _state = null;
        _executionContext = null;
        _scheduler = null;
        _error = null;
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
        if (!_completed)
            throw new InvalidOperationException($"GetResult was called on a pending operation (version {Version}).");
    }

    public readonly ValueTaskSourceStatus GetStatus(short token)
    {
        Validate(token);
        if (!_completed)
            return ValueTaskSourceStatus.Pending;
        if (_error is null)
            return ValueTaskSourceStatus.Succeeded;
        return _error is OperationCanceledException ? ValueTaskSourceStatus.Canceled : ValueTaskSourceStatus.Faulted;
    }

    /// <summary>Throws the stored failure, or if the operation is not complete yet (GetResult misuse).</summary>
    public readonly void ThrowIfFailed()
    {
        if (!_completed)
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
            // Completed in the meantime (cross-thread race). The signaler claims the slot just before it
            // publishes completion: wait for that publication so GetResult sees a completed operation.
            SpinWait spin = default;
            while (!_completed)
                spin.SpinOnce();

            // Never run inline here, that would recurse into the awaiter's MoveNext while it is still on
            // the stack. An awaiter that asked to resume on the ring still goes to the ring, so the behavior
            // does not depend on timing.
            if (!RunAsynchronously && owner is not null && _scheduler is null && _executionContext is null)
                owner.Post(new Invocation(continuation, state));
            else
                Dispatch(continuation, state, forceAsync: true);
        }
    }

    public void SetResult() => Signal();

    public void SetException(Exception error)
    {
        _error = error;
        Signal();
    }

    // Order matters. Claim the continuation slot first, then publish completion: once an awaiter can observe
    // _completed it may consume the result and recycle this core for the next operation, so the signaling
    // thread must not write to it any more. (Publishing first let a late CompareExchange plant the
    // "completed" sentinel into the next use of a recycled operation: double resumption, found by the
    // multi-ring stress in bench quick, see docs/experiments.md.)
    private void Signal()
    {
        Action<object?>? continuation = Interlocked.Exchange(ref _continuation, s_completed);
        object? state = _state;
        bool runAsynchronously = RunAsynchronously;
        SignalWindowHook?.Invoke();
        _completed = true;
        if (continuation is not null)
            Dispatch(continuation, state, runAsynchronously);
    }

    private static readonly bool s_checkDispatches = IoOp.TraceResets;

    /// <summary>Test hook: runs between the two steps of a completion signal, to widen that race window.</summary>
    internal static Action? SignalWindowHook;

    private void Dispatch(Action<object?> continuation, object? state, bool forceAsync)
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

        if (forceAsync)
            ThreadPool.UnsafeQueueUserWorkItem(continuation, state, preferLocal: false);
        else
            continuation(state);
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
