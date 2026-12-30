namespace Evariops.IO.Rings.Transport;

/// <summary>
/// Memory of the application that is sent from where it is. It is the application's to reuse once its write ends, and the
/// write ends when nobody reads that memory any more, whatever became of the connection.
/// </summary>
internal sealed class LentMemory
{
    private static readonly object s_back = new();
    private object? _state; // null: lent; a TaskCompletionSource: the same, and the writer waits; s_back: nobody reads it, nor will

    /// <summary>
    /// Any thread. The sender finds it so when the writer took back what it had not handed over (<see cref="RingOutput.TakeBack"/>).
    /// </summary>
    public bool IsBack => Volatile.Read(ref _state) == s_back;

    /// <summary>Whoever holds it last: it is not read any more.</summary>
    public void GiveBack() => (Interlocked.Exchange(ref _state, s_back) as TaskCompletionSource)?.TrySetResult();

    /// <summary>The writer, once: over when the memory is its own again.</summary>
    public Task UntilBack()
    {
        if (IsBack)
            return Task.CompletedTask;
        var back = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return Interlocked.CompareExchange(ref _state, back, null) is null ? back.Task : Task.CompletedTask;
    }
}
