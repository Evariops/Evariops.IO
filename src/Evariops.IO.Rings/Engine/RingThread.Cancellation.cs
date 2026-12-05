namespace Evariops.IO.Rings;

// Cancellation, the same on every engine. The ring watches each token once, whatever the number of its operations
// that carry it. When the token is cancelled:
// - an operation that waits in the ring (for a slot or a buffer) ends at once, cancelled: nothing was started;
// - an operation in flight is cancelled by the kernel if it has not started its transfer (the fallback engine: if no
//   worker has taken it yet), and otherwise completes with its result.
// A direct call is never cancellable: operations with a cancellable token do not run as direct calls.
internal sealed partial class RingThread
{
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
                watch.Registration = token.UnsafeRegister(static (s, t) => { var ring = (RingThread)s!; ring.TryPost(new WatchedCancel(ring, t)); }, this); // a stopped ring has nothing left to cancel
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

    /// <summary>Ring thread: a watched token was cancelled.</summary>
    private void CancelWatched(CancellationToken token)
    {
        // Waiting in the ring: taken out first, then ended (ending one may resume code that issues more)
        List<IoOp> ended = _cancelledWaits;
        TakeWaiting(ref _slotWaits, token, ended);
        TakeWaiting(ref _bufferWaits, token, ended);
        foreach (IoOp op in ended)
            Finish(op, Interop.Native.HRESULT_OPERATION_ABORTED, 0);
        ended.Clear();

        // In flight: the kernel is asked, at once rather than at the end of a busy turn
        bool asked = false;
        foreach (IoOp? op in _inflight)
        {
            if (op is not null && op.Watch is not null && op.CancellationToken.Equals(token))
                asked |= Cancel(op);
        }

        if (asked)
            Submit();
    }

    private static void TakeWaiting(ref OpQueue queue, CancellationToken token, List<IoOp> taken)
    {
        for (int i = queue.Count - 1; i >= 0; i--)
        {
            IoOp op = queue[i];
            if (op.CancellationToken.Equals(token))
            {
                queue.RemoveAt(i);
                taken.Add(op);
            }
        }
    }

    /// <summary>
    /// Ring thread: asks the kernel to cancel an operation in flight. At most <see cref="CancelReserve"/> cancellations
    /// are in flight; beyond, the operation is marked and asked for when one of them completes (<see cref="CancelDone"/>).
    /// </summary>
    private bool Cancel(IoOp op)
    {
        if (op.InflightId < 0 || op.CancelWanted)
            return false;
        if (_cancelsInFlight >= CancelReserve)
        {
            op.CancelWanted = true;
            _cancelsWanted++;
            return false;
        }

        if (_engine.TryBuildCancel(_inflightFiles[op.InflightId], (nuint)op.InflightId, CancelUserData) < 0)
            return false;
        _cancelsInFlight++;
        return true;
    }

    /// <summary>Ring thread: a cancellation completed: its place goes to an operation that waits for one.</summary>
    private void CancelDone()
    {
        _cancelsInFlight--;
        if (_cancelsWanted == 0)
            return;
        foreach (IoOp? op in _inflight)
        {
            if (op is null || !op.CancelWanted)
                continue;
            op.CancelWanted = false;
            _cancelsWanted--;
            if (Cancel(op) && _cancelsInFlight >= CancelReserve)
                break;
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
}
