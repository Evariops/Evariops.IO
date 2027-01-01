using System.Runtime.CompilerServices;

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
                watch.First = null;
                _watches[token] = watch;
                // The callback gets the token itself, not the watch (recycled for other tokens). It may run at once.
                watch.Registration = token.UnsafeRegister(static (s, t) => { var ring = (RingThread)s!; ring.TryPost(new WatchedCancel(ring, t)); }, this); // a stopped ring has nothing left to cancel
            }

            _lastWatch = watch;
        }

        op.WatchPrevious = null;
        op.WatchNext = watch.First;
        if (watch.First is { } first)
            first.WatchPrevious = op;
        watch.First = op;
        op.Watch = watch; // completion finds it without looking the token up again
    }

    private void Unwatch(IoOp op)
    {
        var watch = (TokenWatch)op.Watch!;
        op.Watch = null;
        if (op.WatchNext is { } next)
            next.WatchPrevious = op.WatchPrevious;
        if (op.WatchPrevious is { } previous)
            previous.WatchNext = op.WatchNext;
        else
            watch.First = op.WatchNext;
        op.WatchNext = op.WatchPrevious = null;
        if (watch.First is null)
        {
            _watches.Remove(watch.Token);
            if (_lastWatch == watch)
                _lastWatch = null;
            watch.Registration.Unregister();
            watch.Registration = default;
            watch.Token = default;
            if (_freeWatches.Count < KeptWatches) // a peak of tokens leaves none behind
                _freeWatches.Push(watch);
        }
    }

    private const int KeptWatches = 1024;

    /// <summary>
    /// Ring thread: a watched token was cancelled. Only its own operations are looked at: with a search of all those that
    /// wait, requests that time out one by one under overload cost the ring a pass over the whole queue each, and it served
    /// fewer of the others, which timed out in turn.
    /// </summary>
    private void CancelWatched(CancellationToken token)
    {
        if (!_watches.TryGetValue(token, out TokenWatch? watch))
            return; // they ended meanwhile

        // Waiting in the ring: taken out. In flight: the kernel is asked, at once rather than at the end of a busy turn
        List<IoOp> ended = _cancelledWaits;
        bool asked = false;
        for (IoOp? op = watch.First; op is not null; op = op.WatchNext)
        {
            switch (op.WaitsIn)
            {
                case IoOp.WaitsFor.Slot:
                    _slotWaits.Remove(op);
                    ended.Add(op);
                    break;
                case IoOp.WaitsFor.Buffer:
                    _bufferWaits.Remove(op);
                    ended.Add(op);
                    break;
                default:
                    asked |= Cancel(op);
                    break;
            }
        }

        if (_bufferWaits.Count == 0)
            _shared.BuffersWanted = 0;
        if (asked)
            Submit();

        // Ended last: that may resume code that issues more, and gives the watch back
        foreach (IoOp op in ended)
            Finish(op, Interop.Native.HRESULT_OPERATION_ABORTED, 0);
        ended.Clear();
    }

    /// <summary>
    /// Ring thread: asks the kernel to cancel an operation in flight. At most <see cref="CancelReserve"/> cancellations
    /// are in flight; beyond, or if the kernel takes nothing more, the operation is marked and asked for when one of them completes
    /// (<see cref="CancelDone"/>), or before the ring sleeps.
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

        int id = op.InflightId;
        if (RaceWindow.RefusesCancel(this) || _engine.TryBuildCancel(_inflightFiles[id], (nuint)id, CancelBase + (nuint)id) < 0)
        {
            op.CancelWanted = true; // asked for again: forgotten, a read of a device that does not answer held the stop of its pool for good
            _cancelsWanted++;
            return false;
        }

        _cancelPending[id] = Pending;
        _cancelsInFlight++;
        return true;
    }

    // An operation's id is not given to another operation while a cancellation that names it is in the kernel: the
    // kernel looks the target up by that id (and its file) when it gets to the cancellation, which may be after the
    // target completed (Windows IoRing; io_uring when the cancellation goes to a worker). Given meanwhile to a new
    // operation on the same file, the id made the cancellation abort that one: a read nobody cancelled failed with
    // ERROR_OPERATION_ABORTED (found by the endurance trial, within ten seconds).
    private const byte Pending = 1, Held = 2; // a cancellation names the id; and its operation has completed meanwhile
    private readonly byte[] _cancelPending;

    /// <summary>Ring thread: the operation <paramref name="id"/> completed; its id is free now, or once its cancellation completes.</summary>
    private void FreeId(int id)
    {
        if (_cancelPending[id] != 0)
            _cancelPending[id] = Held;
        else
            _freeIds[_freeIdCount++] = id;
    }

    /// <summary>Ring thread: the cancellation of <paramref name="id"/> completed: the id is free if its operation is done, and the cancellation's place goes to an operation that waits for one.</summary>
    private void CancelDone(int id)
    {
        if (_cancelPending[id] == Held)
            _freeIds[_freeIdCount++] = id;
        _cancelPending[id] = 0;
        _cancelsInFlight--;
        if (_cancelsWanted > 0)
            CancelWanted();
    }

    /// <summary>Ring thread: asks for the cancellations that could not be asked for, as many as there may be.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void CancelWanted()
    {
        foreach (IoOp? op in _inflight)
        {
            if (_cancelsInFlight >= CancelReserve)
                return;
            if (op is null || !op.CancelWanted)
                continue;
            op.CancelWanted = false;
            _cancelsWanted--;
            if (!Cancel(op))
                return; // the kernel still takes nothing
        }
    }

    private sealed class TokenWatch
    {
        public CancellationToken Token;
        public CancellationTokenRegistration Registration;
        public IoOp? First; // the operations that carry the token (IoOp.WatchNext)
    }

    private sealed class WatchedCancel(RingThread ring, CancellationToken token) : RingWorkItem
    {
        public override void Execute() => ring.CancelWatched(token);
    }
}
