namespace Evariops.IO.Rings;

/// <summary>Work handed to a ring thread through its inbox.</summary>
internal abstract class RingWorkItem
{
    /// <summary>The link of the inbox (RingThread.Post): an item is in one inbox at a time.</summary>
    internal RingWorkItem? NextInInbox;

    public abstract void Execute();

    /// <summary>Whether the item runs the application's code (a body of RingPool.Run, a posted callback): a code ring times it.</summary>
    internal virtual bool IsApplicationCode => false;

    /// <summary>Whether running it can run code of the application, timed there or not: it waits while a piece of code blocks (RingThread.ServeWhileBlocked).</summary>
    internal virtual bool RunsCode => IsApplicationCode;

    /// <summary>Whether any code ring may run it: a body that has not started lives on none yet (<see cref="RingPool.TryRunOnSpare"/>).</summary>
    internal virtual bool RunsAnywhere => false;

    /// <summary>No ring will run it: the pool stops.</summary>
    internal virtual void Refuse()
    {
    }

    /// <summary>The code it runs, for a report (RingEvents).</summary>
    internal virtual string Describe() => GetType().Name;

    /// <summary>Ring thread: the application's code of this item (<see cref="IsApplicationCode"/>) returned, and nobody names it any more.</summary>
    internal virtual void Ran()
    {
    }

    /// <summary>The state of the awaiter's continuation it wraps, if it wraps one (<see cref="FaultyCode"/>).</summary>
    internal virtual object? ContinuationState => null;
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

/// <summary>A body given to <see cref="RingPool.Run{T}(Func{ValueTask{T}})"/>: it runs on the ring in its caller's ExecutionContext, as Task.Run runs in its caller's.</summary>
/// <param name="body">What runs.</param>
/// <param name="anywhere">Whether another ring may start it than the one it was given to.</param>
internal abstract class RunItem(Delegate body, bool anywhere) : RingWorkItem
{
    private readonly ExecutionContext? _context = ExecutionContext.Capture();

    internal override bool IsApplicationCode => true;

    internal override bool RunsAnywhere => anywhere;

    internal override string Describe() => RingEvents.Describe(body) + " (started by RingPool.Run)";

    protected static ObjectDisposedException Refused() => new(nameof(RingPool), "The pool was disposed before it could start this code.");

    public override void Execute()
    {
        if (_context is null)
            _ = DriveAsync();
        else
            ExecutionContext.Run(_context, static s => _ = ((RunItem)s!).DriveAsync(), this);
    }

    /// <summary>Runs the body, and ends the caller's task as it ends.</summary>
    protected abstract Task DriveAsync();
}

/// <summary>A body with a result.</summary>
/// <inheritdoc/>
internal sealed class RunItem<T>(Func<ValueTask<T>> body, bool anywhere) : RunItem(body, anywhere)
{
    private readonly TaskCompletionSource<T> _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task<T> Task => _completion.Task;

    internal override void Refuse() => _completion.TrySetException(Refused());

    protected override async Task DriveAsync()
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

/// <summary>A body without one: a type of its own costs less than a second method around the body.</summary>
/// <inheritdoc/>
internal sealed class PlainRunItem(Func<ValueTask> body, bool anywhere) : RunItem(body, anywhere)
{
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task Task => _completion.Task;

    internal override void Refuse() => _completion.TrySetException(Refused());

    protected override async Task DriveAsync()
    {
        try
        {
            await body();
            _completion.TrySetResult();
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
