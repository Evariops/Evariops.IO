namespace Evariops.IO.Rings.Network;

/// <summary>
/// Memory of the application that is sent from where it is, in one piece or in several. It is the application's to reuse once its write ends, and the
/// write ends when nobody reads that memory any more, whatever became of the connection.
/// </summary>
internal sealed class LentMemory(int pieces = 1)
{
    private int _pieces = pieces;       // lent, and not back
    private TaskCompletionSource? _back; // the writer that waits for them (UntilBack)

    /// <summary>
    /// Any thread. The sender finds it so when the writer took back what it had not handed over (<see cref="RingOutput.TakeBack"/>).
    /// </summary>
    public bool IsBack => Volatile.Read(ref _pieces) <= 0;

    /// <summary>The writer, once all it had lent is back: it lends as many pieces, that nobody has yet.</summary>
    public void Lend(int pieces) => Volatile.Write(ref _pieces, pieces);

    /// <summary>Whoever holds a piece last: it is not read any more.</summary>
    public void GiveBack()
    {
        if (Interlocked.Decrement(ref _pieces) == 0) // a full fence before the writer is looked for (UntilBack). Below: the writer had taken it back already
            Volatile.Read(ref _back)?.TrySetResult();
    }

    /// <summary>The writer: over when the memory is its own again.</summary>
    public async Task UntilBack()
    {
        while (!IsBack) // whoever gave the last piece of an earlier write back may be late to say so, and say it to this one
        {
            var back = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Interlocked.Exchange(ref _back, back); // said, then the count is looked at again: one side sees the other
            if (!IsBack)
                await back.Task.ConfigureAwait(false);
        }
    }
}
