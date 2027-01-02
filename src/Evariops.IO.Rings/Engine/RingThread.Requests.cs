using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;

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
        public RingRequestContext? Context; // of the connection it serves, if known
        public bool Request;                // it runs with that context, or the ring's; the server's own code runs without any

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
    private RingRequestContext? _serving; // of the piece of code that runs now

    /// <summary>Ring thread: the context of a request that is served here, when its connection is not known.</summary>
    internal RingRequestContext RequestContext => _requestContext ??= new RingRequestContext(this, ofConnection: false);

    /// <summary>
    /// Ring thread: the context a piece runs with here. Its connection's own names the ring to come back to, and to serve from inside a wait: that of
    /// a connection which lives on another ring, or just left, would let a wait hold this one.
    /// </summary>
    internal RingRequestContext ContextFor(RingRequestContext? connection) => connection is not null && connection.Ring == this ? connection : RequestContext;

    /// <summary>Ring thread: the context of the connection whose code runs now, if known. That code may go on with the request of another.</summary>
    internal RingRequestContext? Serving => _serving;

    /// <summary>Ring thread: <paramref name="code"/> runs here once the batch at hand is handled; on the thread pool if the ring takes no code by then.</summary>
    internal void RunSoon(Delegate code, object? state, RingRequestContext? context, bool request)
    {
        var due = new DueCode { Code = code, State = state, Context = context, Request = request };
        if (IsBlocked)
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

    private DueCode TakeLastDue()
    {
        ref DueCode place = ref _due[(_dueFirst + --_dueCount) & (_due.Length - 1)];
        DueCode due = place;
        place = default;
        return due;
    }

    // What a piece of code makes due by itself is most often its own rest: the layers of an await, one after the other. It runs right
    // after it, up to this many times. Behind the pieces of all the other connections, each layer of each of them was under way
    // at once: .NET keeps one or two of the objects they wait with for the next, and made the rest anew (WebSockets, 64 connections:
    // 685 bytes per message and not 117, and 25 % fewer messages).
    private const int MostFollowing = 8;

    private static void RunOnPool(DueCode due) => ThreadPool.UnsafeQueueUserWorkItem(static d => d.Run(), due, preferLocal: false);

    /// <summary>
    /// Runs what was due so far, each piece with what follows from it (<see cref="MostFollowing"/>); false when nothing was. What
    /// it makes due beyond that waits for the next time: code that yields in a loop does not keep the ring from its completions.
    /// </summary>
    private bool RunDue()
    {
        if (_given is not null)
            SeeToGiven(); // RingThread.Balance
        if (_dueCount == 0)
            return false;
        for (int count = _dueCount; count > 0 && _dueCount > 0; count--)
        {
            DueCode due = TakeDue();
            if (TakesStreamCode && IsShortOfSleep(due) && Give(due))
                continue;
            if (_dueCount > 0)
                LookAheadOfCode();
            for (int follows = MostFollowing; ; follows--)
            {
                if (!TakesStreamCode)
                {
                    RunOnPool(due); // the one before it held the ring
                    break;
                }

                int others = _dueCount;
                _qualifiedHold = _blockedFor = 0;
                OuterPiece outer = EnterCode(due.State);
                _serving = due.Context;
                _beganInRequest = due.Request;
                SynchronizationContext.SetSynchronizationContext(due.Request ? ContextFor(due.Context) : null);
                due.Run();
                LeaveCode(outer);
                if (_qualifiedHold + _blockedFor > 0)
                    ChargeStreamCode();
                if (follows == 0 || _dueCount != others + 1)
                    break;
                due = TakeLastDue();
            }
        }

        _serving = null; // a connection that is over would live on here
        return true;
    }

    private const int ServerLines = 14; // Kestrel's object for a connection of HTTP/1: 840 bytes on .NET 11

    /// <summary>
    /// Ring thread: a piece of code is about to run, which takes a microsecond or more. Asks for the memory of the two behind it: what each waits
    /// with, and what its server serves the connection with, in two halves.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void LookAheadOfCode()
    {
        DueCode[] due = _due;
        Prefetch.Lines(due[_dueFirst].Context?.ServerOfNext, ServerLines / 2, ServerLines);
        if (_dueCount == 1)
            return;
        ref DueCode second = ref due[(_dueFirst + 1) & (due.Length - 1)];
        Prefetch.Lines(second.State, 0, 2);
        Prefetch.Lines(second.Context?.ServerOfNext, 0, ServerLines / 2);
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
    // waits until the piece returns, as it does for any piece. A body that has not started lives on no ring yet: the spare one
    // runs it, for the piece that blocks may wait for that very body.
    // The ring's thread is not the application's to block all the same: it is paid for as code that holds the ring, and what
    // follows goes to the thread pool for a hundred times as long.

    private RingWaitContext? _aboveAWait;

    /// <summary>Ring thread: the context of what is served from inside a wait.</summary>
    internal RingWaitContext AboveAWait => _aboveAWait ??= new RingWaitContext(this);

    private long _blockedFor; // how long the piece that runs now waited so
    private Attendant? _attendant;
    private RingWorkItem? _asideFirst, _asideLast; // code of the ring's own that waits for the end of the block, in order

    /// <summary>Pieces of code that blocked, while the ring went on (ring thread; read by diagnostics).</summary>
    internal long Blocks;

    /// <summary>Those of <see cref="Blocks"/> whose wait this thread did itself (<see cref="WaitInTurns"/>).</summary>
    internal long BlocksInTurns;

    /// <summary>A short wait, as most contended locks are, is over before the ring could turn to something else.</summary>
    private const int BriefMilliseconds = 1;

    /// <summary>Ring thread: whether sockets live here, or code that serves one blocks: how a completion resumes its awaiter depends on it (<see cref="RingCompletionCore"/>).</summary>
    internal bool HostsRequests => _streamCount > 0 || IsBlocked;

    /// <summary>Whether a piece of code below on its stack waits (<see cref="ServeWhileBlocked"/>). Exact on the ring's thread, and a hint elsewhere.</summary>
    internal bool IsBlocked => Volatile.Read(ref _shared.Blocked) != 0;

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

    /// <summary>Ring thread, blocked, in a pool that stops: what blocks may wait for a body that no ring will start.</summary>
    private void RefuseAside()
    {
        RingWorkItem? item = _asideFirst;
        _asideFirst = _asideLast = null;
        while (item is not null)
        {
            RingWorkItem? next = item.NextInInbox;
            item.NextInInbox = null;
            if (item.RunsAnywhere)
                item.Refuse();
            else
                SetAside(item);
            item = next;
        }
    }

    private object? _blocker; // what the piece that waits is, for a report

    private sealed class LateAlarm(RingThread ring, RingAlarm alarm) : RingWorkItem
    {
        public override void Execute()
        {
            if (alarm.HeapIndex < 0) // otherwise the code that blocked has set it again since
                alarm.Fire(ring);
        }

        internal override bool RunsCode => true; // the code may block once more before this has run
    }

    /// <summary>Ring thread, blocked: the library's alarms that are due run, the application's wait as its other code does.</summary>
    private void FireAlarmsWhileBlocked()
    {
        long now = Stopwatch.GetTimestamp();
        while (IsFirstDue(now))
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
        if (IsBlocked || _broken is not null)
            return WaitAbove(handles, waitAll: false, milliseconds);

        long since = Stopwatch.GetTimestamp();
        long takesCodeAfter = _streamCodeAfter;
        _blocker = _shared.HeldBy;
        Blocks++;
        Volatile.Write(ref _shared.Blocked, 1);
        Volatile.Write(ref _streamCodeAfter, long.MaxValue);
        Volatile.Write(ref _shared.HeldSince, 0); // the ring is not held
        TakeBack(); // to the thread pool too, as all that comes due from here on (RunSoon)
        while (_dueCount > 0)
            RunOnPool(TakeDue());
        try
        {
            return (RingRequestContext.WaitMayMove() ? WaitByAttendant(handles, milliseconds) : null) ?? WaitInTurns(handles, milliseconds);
        }
        finally
        {
            Volatile.Write(ref _shared.Blocked, 0);
            Volatile.Write(ref _streamCodeAfter, takesCodeAfter);
            if (_asideFirst is not null)
            {
                _asideLast!.NextInInbox = _inboxBatch; // before what came after it
                _inboxBatch = _asideFirst;
                _asideFirst = _asideLast = null;
            }

            // The code is charged with the time it held the ring, not with the time the ring served
            long now = Stopwatch.GetTimestamp();
            _wokeAt = 0; // the ring slept inside the wait: the next piece does not start there, before the rest of this one
            _blockedFor += now - since;
            _pieceStart += now - since;
            _shared.HeldBy = _blocker;
            _blocker = null;
            Volatile.Write(ref _shared.HeldSince, now);
        }
    }

    /// <summary>
    /// Ring thread, serving while a piece of code waits below on its stack: what it serves is about to wait too. It is the runtime's own lock most often, as that of the thread pool's
    /// queue, or one of the application's logger. The code below cannot go on until that is over: what comes for it meanwhile is left to others (<see cref="Attendant.StepAside"/>).
    /// </summary>
    internal int WaitAbove(nint[] handles, bool waitAll, int milliseconds)
    {
        bool stepsAside = _attendant is { } attendant && attendant.StepAside();
        try
        {
            return RingRequestContext.WaitFor(handles, waitAll, milliseconds);
        }
        finally
        {
            if (stepsAside)
                _attendant!.StepBack();
        }
    }

    /// <summary>Another thread waits, and this one is the ring's as ever. Null when there is none to do it.</summary>
    private int? WaitByAttendant(nint[] handles, int milliseconds)
    {
        if ((_attendant ??= Attendant.TryStart(this)) is not { } attendant)
            return null;
        attendant.Ask(handles, milliseconds);
        try
        {
            while (!attendant.HasAnswered)
            {
                if (ServeOnce())
                {
                    if (_sleptOut)
                        NoteLostWake();
                }
                else if (!attendant.HasAnswered)
                {
                    Sleep();
                }
            }
        }
        catch (Exception e)
        {
            _broken = ExceptionDispatchInfo.Capture(e);
            throw;
        }

        attendant.Done();
        return attendant.Outcome;
    }

    // The library failed inside a wait of the application's code, which the exception goes up through: that code may catch it, and the
    // ring went on in a doubtful state. Once the code returns, the loop throws it again, and stops the process as it does for its own
    private ExceptionDispatchInfo? _broken;

    /// <summary>
    /// This thread must do the wait itself: it looks at the ring in between, more and more rarely while nothing comes. The
    /// only place where a ring wakes for nothing: 60 times a second at most, while code blocks on a handle of its own.
    /// </summary>
    private int WaitInTurns(nint[] handles, int milliseconds)
    {
        BlocksInTurns++;
        long deadline = milliseconds < 0 ? long.MaxValue : Stopwatch.GetTimestamp() + milliseconds * (Stopwatch.Frequency / 1000);
        for (int turn = 1; ; turn = LookAtTheRing() ? 1 : Math.Min(turn * 2, 16))
        {
            int left = deadline == long.MaxValue ? turn : (int)Math.Clamp((deadline - Stopwatch.GetTimestamp()) * 1000 / Stopwatch.Frequency + 1, 0, turn);
            int outcome = RingRequestContext.WaitForAny(handles, left);
            if (outcome != RingRequestContext.TimedOut || Stopwatch.GetTimestamp() >= deadline)
                return outcome;
        }
    }

    private bool LookAtTheRing()
    {
        try
        {
            bool progress = ServeOnce();
            if (_engine.Unsubmitted > 0)
                Submit(); // nothing else does before the next look
            return progress;
        }
        catch (Exception e)
        {
            _broken = ExceptionDispatchInfo.Capture(e);
            throw;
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
        progress |= SendLong();
        if (progress && (_engine.Unsubmitted >= _submitBatch || (_engine.Unsubmitted > 0 && ++_turnsUnsubmitted >= TurnsBeforeSubmit)))
            Submit(); // as Loop
        if (_stopping)
        {
            progress |= _streamCount > 0 && StopStreams();
            if (!_abandoned && Stopwatch.GetTimestamp() - Volatile.Read(ref _stopAt) > StopGrace)
            {
                Abandon();
                RefuseAside();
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
            if (item.RunsAnywhere && Pool.TryRunOnSpare(item))
            {
                any = true;
            }
            else if (item.RunsAnywhere && _abandoned)
            {
                item.Refuse();
            }
            else if (item.RunsCode)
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
