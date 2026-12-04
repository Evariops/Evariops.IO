namespace Evariops.IO.Rings;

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
