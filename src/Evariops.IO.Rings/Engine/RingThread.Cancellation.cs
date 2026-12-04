namespace Evariops.IO.Rings;

// Cancellation of operations in flight: the ring watches each token once, whatever the number of its operations
// that carry it, and asks the kernel to cancel them when it is cancelled.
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
                watch.Registration = token.UnsafeRegister(static (s, t) => { var ring = (RingThread)s!; ring.Post(new WatchedCancel(ring, t)); }, this);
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

    /// <summary>Ring thread: a watched token was cancelled: cancel the ring's operations in flight that carry it.</summary>
    private void CancelWatched(CancellationToken token)
    {
        foreach (IoOp? op in _inflight)
        {
            if (op is not null && op.Watch is not null && op.CancellationToken.Equals(token))
                Cancel(op, op.Core.Version);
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

    /// <summary>Ring thread: asks the kernel to cancel an operation still in flight.</summary>
    public void Cancel(IoOp op, short version)
    {
        if (op.Core.Version != version || op.Done)
            return;

        if (op.InflightId < 0)
            return; // still pending or held: TryStart will see the token

        if (_cancelsInFlight >= CancelReserve)
        {
            Post(new RetryCancel(op, version)); // try again next turn
            return;
        }

        if (_engine.TryBuildCancel(op.File!.HandleFor(this), (nuint)op.InflightId, CancelUserData) >= 0)
            _cancelsInFlight++;
    }

    private sealed class RetryCancel(IoOp op, short version) : RingWorkItem
    {
        public override void Execute() => op.Ring.Cancel(op, version);
    }
}
