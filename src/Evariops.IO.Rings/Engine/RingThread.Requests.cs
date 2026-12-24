using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

// The application's code that runs on a ring because its socket lives there: the server's loop of a connection, and the
// requests it serves. It never runs from the middle of the ring's own work, but once a batch is handled, one piece after
// the other: a piece may then block, and the ring go on with everything else from there.
internal sealed partial class RingThread
{
    private struct DueCode
    {
        public Delegate Code; // Action<object?> or SendOrPostCallback
        public object? State;
        public bool Request;  // it runs with the ring's request context; the server's own code runs without any

        public readonly void Run()
        {
            if (Code is Action<object?> continuation)
                continuation(State);
            else
                Unsafe.As<SendOrPostCallback>(Code)(State);
        }
    }

    private DueCode[] _due = []; // circular, a power of two long
    private int _dueFirst, _dueCount;
    private RingRequestContext? _requestContext;

    /// <summary>Ring thread: the context of the requests this ring serves.</summary>
    internal RingRequestContext RequestContext => _requestContext ??= new RingRequestContext(this);

    /// <summary>Ring thread: <paramref name="code"/> runs here once the batch at hand is handled; on the thread pool if the ring takes no code by then.</summary>
    internal void RunSoon(Delegate code, object? state, bool request)
    {
        var due = new DueCode { Code = code, State = state, Request = request };
        if (_blocked)
        {
            RunOnPool(due);
            return;
        }

        if (_dueCount == _due.Length)
            GrowDue();
        _due[(_dueFirst + _dueCount++) & (_due.Length - 1)] = due;
    }

    private void GrowDue()
    {
        var larger = new DueCode[Math.Max(64, _due.Length * 2)];
        for (int i = 0; i < _dueCount; i++)
            larger[i] = _due[(_dueFirst + i) & (_due.Length - 1)];
        (_due, _dueFirst) = (larger, 0);
    }

    private DueCode TakeDue()
    {
        ref DueCode place = ref _due[_dueFirst];
        DueCode due = place;
        place = default;
        _dueFirst = (_dueFirst + 1) & (_due.Length - 1);
        _dueCount--;
        return due;
    }

    private static void RunOnPool(DueCode due) => ThreadPool.UnsafeQueueUserWorkItem(
        static d =>
        {
            PoolTurn.Begin();
            d.Run();
            PoolTurn.End();
        },
        due, preferLocal: false);

    /// <summary>
    /// Runs what was due so far; false when nothing was. What it makes due in turn waits for the next time: code that
    /// yields in a loop does not keep the ring from its completions.
    /// </summary>
    private bool RunDue()
    {
        if (_dueCount == 0)
            return false;
        for (int count = _dueCount; count > 0 && _dueCount > 0; count--)
        {
            DueCode due = TakeDue();
            if (!TakesStreamCode)
            {
                RunOnPool(due); // the one before it held the ring
                continue;
            }

            _qualifiedHold = _blockedFor = 0;
            long since = EnterCode(due.State);
            SynchronizationContext.SetSynchronizationContext(due.Request ? RequestContext : null);
            due.Run();
            LeaveCode(since);
            if (_qualifiedHold + _blockedFor > 0)
                ChargeStreamCode();
        }

        SynchronizationContext.SetSynchronizationContext(_context);
        return true;
    }

    private static readonly long s_creditTicks = Tuning.Ticks(Tuning.StreamCreditMilliseconds);
    private long _paidUntil; // ring thread: when what the streams' code took so far will be a hundredth of the time

    /// <summary>
    /// Ring thread: the piece that just returned held the ring. A hundredth of the ring's time is theirs to take, saved up to
    /// <see cref="Tuning.StreamCreditMilliseconds"/>: past that, the code of the streams runs on the thread pool until it is
    /// paid back. Without the credit, one hold in a while, seldom the code's own fault, sent everything away for half a second.
    /// What the runtime said was a wait has none: that one is the code's.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ChargeStreamCode()
    {
        StreamHolds++;
        long now = _codeStamp;
        long paid = Math.Max(_paidUntil, now - s_creditTicks * _inlineBackoff) + _qualifiedHold * _inlineBackoff;
        if (_blockedFor > 0)
            paid = Math.Max(paid, now + (_qualifiedHold + _blockedFor) * _inlineBackoff);
        _paidUntil = paid;
        if (paid > now)
            Volatile.Write(ref _streamCodeAfter, paid);
    }

    // ---- A piece of code that blocks --------------------------------------------------------------------
    // What a request waits for on its ring's thread may need that ring: the rest of its body, a file it reads, code of its
    // own that awaits. The ring held for ever then, with all its connections. It does not wait with the code: from inside
    // the wait it goes on receiving, sending, accepting and completing. It runs no code there, which would find itself
    // inside the locks of the code below it: requests go to the thread pool, and code that lives on the ring (RingPool.Run)
    // waits until the piece returns, as it does for any piece.
    // The ring's thread is not the application's to block all the same: it is paid for as code that holds the ring, and what
    // follows goes to the thread pool for a hundred times as long.

    private bool _blocked;
    private long _blockedFor; // how long the piece that runs now waited so
    private Attendant? _attendant;
    private RingWorkItem? _asideFirst, _asideLast; // code of the ring's own that waits for the end of the block, in order

    /// <summary>Pieces of code that blocked, while the ring went on (ring thread; read by diagnostics).</summary>
    internal long Blocks;

    /// <summary>A short wait, as most contended locks are, is over before the ring could turn to something else.</summary>
    private const int BriefMilliseconds = 1;

    /// <summary>Ring thread: whether sockets live here, or code that serves one blocks: how a completion resumes its awaiter depends on it (<see cref="RingCompletionCore"/>).</summary>
    internal bool HostsRequests => _streamCount > 0 || _blocked;

    /// <summary>Ring thread: whether a piece of code below on this stack waits (<see cref="ServeWhileBlocked"/>).</summary>
    internal bool IsBlocked => _blocked;

    /// <summary>Ring thread, blocked: code that lives on this ring waits for its turn.</summary>
    internal void SetAside(RingWorkItem item)
    {
        if (_asideFirst is null)
        {
            _asideFirst = item;
            _shared.HeldBy = _blocker; // from here on the ring is held, for that code: said as any hold is (RingThread.Held)
            Volatile.Write(ref _shared.HeldSince, Stopwatch.GetTimestamp());
        }
        else
        {
            _asideLast!.NextInInbox = item;
        }

        _asideLast = item;
    }

    private object? _blocker; // what the piece that waits is, for a report

    private sealed class LateAlarm(RingThread ring, RingAlarm alarm) : RingWorkItem
    {
        public override void Execute() => alarm.Fire(ring);
    }

    /// <summary>Ring thread, blocked: the library's alarms that are due run, the application's wait as its other code does.</summary>
    private void FireAlarmsWhileBlocked()
    {
        long now = Stopwatch.GetTimestamp();
        while (_alarmCount > 0 && _alarms[0].Deadline <= now)
        {
            RingAlarm alarm = RemoveAlarmAt(0);
            if (alarm.OfTheLibrary)
                alarm.FireBare();
            else if (!alarm.IsCancelled)
                SetAside(new LateAlarm(this, alarm));
        }
    }

    /// <summary>
    /// Ring thread, in a piece of a request that is about to wait for <paramref name="handles"/>: waits for them, and
    /// serves the ring's sockets and operations meanwhile.
    /// </summary>
    internal int ServeWhileBlocked(nint[] handles, int milliseconds)
    {
        int brief = (uint)milliseconds < BriefMilliseconds ? milliseconds : BriefMilliseconds;
        int outcome = RingRequestContext.WaitForAny(handles, brief);
        if (outcome != RingRequestContext.TimedOut || brief == milliseconds)
            return outcome;
        if (milliseconds > 0)
            milliseconds -= brief;
        if (_blocked)
            return RingRequestContext.WaitForAny(handles, milliseconds);

        long since = Stopwatch.GetTimestamp();
        long takesCodeAfter = _streamCodeAfter;
        _blocker = _shared.HeldBy;
        Blocks++;
        _blocked = true;
        Volatile.Write(ref _streamCodeAfter, long.MaxValue);
        Volatile.Write(ref _shared.HeldSince, 0); // the ring is not held
        while (_dueCount > 0)
            RunOnPool(TakeDue());
        try
        {
            return (RingRequestContext.WaitMayMove() ? WaitByAttendant(handles, milliseconds) : null) ?? WaitInTurns(handles, milliseconds);
        }
        finally
        {
            _blocked = false;
            Volatile.Write(ref _streamCodeAfter, takesCodeAfter);
            if (_asideFirst is not null)
            {
                _asideLast!.NextInInbox = _inboxBatch; // before what came after it
                _inboxBatch = _asideFirst;
                _asideFirst = _asideLast = null;
            }

            // The code is charged with the time it held the ring, not with the time the ring served
            long now = Stopwatch.GetTimestamp();
            _blockedFor += now - since;
            _pieceStart += now - since;
            _shared.HeldBy = _blocker;
            _blocker = null;
            Volatile.Write(ref _shared.HeldSince, now);
        }
    }

    /// <summary>Another thread waits, and this one is the ring's as ever. Null when there is none to do it.</summary>
    private int? WaitByAttendant(nint[] handles, int milliseconds)
    {
        if ((_attendant ??= Attendant.TryStart(this)) is not { } attendant)
            return null;
        attendant.Ask(handles, milliseconds);
        while (!attendant.HasAnswered)
        {
            if (!ServeOnce() && !attendant.HasAnswered)
                Sleep();
        }

        return attendant.Outcome;
    }

    /// <summary>
    /// This thread must do the wait itself: it looks at the ring in between, more and more rarely while nothing comes. The
    /// only place where a ring wakes for nothing: 60 times a second at most, while code blocks on a handle of its own.
    /// </summary>
    private int WaitInTurns(nint[] handles, int milliseconds)
    {
        long deadline = milliseconds < 0 ? long.MaxValue : Stopwatch.GetTimestamp() + milliseconds * (Stopwatch.Frequency / 1000);
        for (int turn = 1; ; turn = ServeOnce() ? 1 : Math.Min(turn * 2, 16))
        {
            if (_engine.Unsubmitted > 0)
                Submit();
            int left = deadline == long.MaxValue ? turn : (int)Math.Clamp((deadline - Stopwatch.GetTimestamp()) * 1000 / Stopwatch.Frequency + 1, 0, turn);
            int outcome = RingRequestContext.WaitForAny(handles, left);
            if (outcome != RingRequestContext.TimedOut || Stopwatch.GetTimestamp() >= deadline)
                return outcome;
        }
    }

    /// <summary>One turn of the ring's loop, without the code that lives on it; false when there was nothing to do.</summary>
    private bool ServeOnce()
    {
        if ((++Turns & 63) == 0)
            Regulate(Stopwatch.GetTimestamp());
        bool progress = DrainWhileBlocked();
        progress |= DrainReturnedBuffers();
        if (_alarmCount > 0)
            FireAlarmsWhileBlocked();
        if (_slotWaits.Count + _bufferWaits.Count > 0)
            StartWaiting();
        if (_deferredCount > 0)
        {
            RunDeferred();
            progress = true;
        }

        progress |= Reap() > 0;
        if (progress && (_engine.Unsubmitted >= _submitBatch || (_engine.Unsubmitted > 0 && ++_turnsUnsubmitted >= TurnsBeforeSubmit)))
            Submit(); // as Loop
        if (_stopping)
        {
            progress |= _streamCount > 0 && StopStreams();
            if (!_abandoned && Stopwatch.GetTimestamp() - Volatile.Read(ref _stopAt) > StopGrace)
            {
                Abandon();
                progress = true;
            }
        }

        return progress;
    }

    private bool DrainWhileBlocked()
    {
        RingWorkItem? item = _inboxBatch;
        _inboxBatch = null;
        bool any = false;
        for (bool taken = false; ;)
        {
            if (item is null)
            {
                if (taken || Volatile.Read(ref _shared.InboxHead) is null)
                    return any;
                taken = true;
                item = TakeInbox();
            }

            RingWorkItem? next = item.NextInInbox;
            item.NextInInbox = null;
            if (item.RunsCode)
            {
                SetAside(item);
            }
            else
            {
                Posted++;
                any = true;
                item.Execute();
            }

            item = next;
        }
    }
}
