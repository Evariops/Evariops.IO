using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

// The ring thread's loop: one turn takes the inbox, reaps completions, submits, then sleeps when there is nothing left
// to do. Also the attachment of the thread to the system, and the regulation it runs now and then.
internal sealed partial class RingThread
{
    /// <summary>
    /// Ring thread: samples how long it has waited for a processor (Linux, one read of schedstat every 10 ms at most),
    /// then lets the pool adapt and watches the other rings. True when it did more than read a few fields: a system call,
    /// the pool's regulation, the watch of the other rings.
    /// </summary>
    private bool Regulate(long now)
    {
        // The collector's pauses from now on are ones that an inline continuation or a piece of ring code may have sat
        // through: taken off their time (RingThread.NoteOverrun, RingThread.Held)
        // As often as the wait for a processor, and not at each wake: what happened since then may excuse a hold that it did not sit through,
        // which errs towards not charging, as ever (NotTheCodes)
        if (now >= _nextBaseline)
        {
            _nextBaseline = now + s_baselineTicks;
            _pausedAtRegulate = GC.GetTotalPauseDuration();
            _compiledAtRegulate = System.Runtime.JitInfo.GetCompilationTime(currentThread: true); // and the compilations on this thread
        }

        bool worked = false;
        if (OperatingSystem.IsLinux() && now >= _nextContentionSample)
        {
            _nextContentionSample = now + s_contentionSampleTicks;
            SampleContention();
            worked = true;
        }

        if (_doubts.Count + _lookedAt.Count > 0)
            LookForHangUps(now); // RingThread.HangUps
        _own.Check(); // only on a runtime whose flag of thread changes the ring cannot read

        worked |= !_codeRing && Pool.MaybeRegulate(now, Index); // the routing of ordinary callers: the service rings' business
        worked |= Pool.WatchCodeRings(now); // a held ring is reported while it lasts (RingThread.Held, RingPool.WatchServiceRing)
        return worked;
    }

    private static readonly long s_baselineTicks = Tuning.Ticks(Tuning.ContentionSampleMilliseconds); // 10 ms
    private long _nextBaseline;

    private static readonly long s_contentionSampleTicks = Tuning.Ticks(Tuning.ContentionSampleMilliseconds); // 10 ms

    /// <summary>
    /// Linux, every 10 ms at most: how long the thread has waited for a processor so far (a hold is qualified against
    /// it: RingThread.Held), and for the pool's adaptation how many times it got one.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void SampleContention()
    {
        long waited = SampleWait(out long slices);
        if (!Pool.Options.AdaptiveRings)
            return;
        Volatile.Write(ref _shared.SampledWait, waited);
        Volatile.Write(ref _shared.SampledSlices, slices);
    }

    /// <summary>Time this ring has spent waiting for work, up to <paramref name="now"/> (any thread: approximate).</summary>
    internal long IdleTicksAt(long now)
    {
        long since = Volatile.Read(ref _shared.IdleSince);
        long idle = Volatile.Read(ref _shared.IdleTicks);
        return since != 0 && now > since ? idle + (now - since) : idle;
    }

    // A ring gets its thread when the pool first routes something to it (RingPool): one that nobody uses costs none
    private int _life = Unstarted;
    private const int Unstarted = 0, Starting = 1, Started = 2, Released = 3;

    /// <summary>Whether the ring has its thread (any thread).</summary>
    internal bool IsStarted => Volatile.Read(ref _life) == Started;

    /// <summary>Starts the ring's thread; throws when the process cannot have one more.</summary>
    public void Start()
    {
        _life = Starting;
        try
        {
            StartThread();
        }
        catch
        {
            _life = Unstarted;
            throw;
        }

        Volatile.Write(ref _life, Started);
    }

    /// <summary>
    /// Any thread: gives the ring its thread if it has none yet. False when it cannot have it (the process is at its limit of
    /// threads, the pool is disposed) or when another thread is starting it: the caller takes another ring.
    /// </summary>
    internal bool TryStart()
    {
        if (IsStarted)
            return true;
        if (Interlocked.CompareExchange(ref _life, Starting, Unstarted) != Unstarted)
            return false;
        try
        {
            StartThread();
        }
        catch (Exception)
        {
            Interlocked.Exchange(ref _life, Unstarted);
            if (_stopping) // Stop marks the ring, then releases one without a thread: one of the two sees the other
                ReleaseUnstarted();
            return false;
        }

        Volatile.Write(ref _life, Started);
        return true;
    }

    // Without the ExecutionContext of whoever starts it: a ring serves every caller, it must not carry one's AsyncLocals
    private void StartThread()
    {
        RaceWindow.At(RaceWindow.RingStarting);
        new Thread(Loop) // the default stack: code started with RingPool.Run runs here, as on a thread-pool worker
        {
            IsBackground = true,
            Name = _codeRing ? $"Evariops.IO ring {Index} (code)" : $"Evariops.IO ring {Index}",
            Priority = _priority,
        }.UnsafeStart();
    }

    /// <summary>A ring that is stopped before it had a thread ends here.</summary>
    private void ReleaseUnstarted()
    {
        if (Interlocked.CompareExchange(ref _life, Released, Unstarted) != Unstarted)
            return;
        Interlocked.Exchange(ref _shared.InboxHead, s_closed); // nobody posts to a ring without a thread but the one that stops it
        DisposeUnstarted();
        _exited.TrySetResult();
    }

    /// <summary>
    /// The ring thread. An exception that escapes it ends the process, as one that escapes a work item of the thread
    /// pool does: a broken invariant of the library, a system call that failed in a way it cannot handle (attaching
    /// the engine to the thread included: the pool's constructor does not wait for its threads), or the caller's code
    /// (a delegate posted to the ring's <see cref="SynchronizationContext"/> that throws, such as the exception of an
    /// async void method). It goes up wrapped in one that says which ring stopped and in what state; the event RingFailed
    /// says the same to a listener of the process just before (a session outside the process may lose it with the process).
    /// Not kept alive as a dead ring: after a broken invariant its state is doubtful, the kernel may still hold its memory,
    /// the operations and code bound to it would wait for ever, and .NET ends the process for the thread pool's case too.
    /// </summary>
    private void Loop()
    {
        RingRequestContext.FindEmptyFlow();
        t_current = this;
        long born = Stopwatch.GetTimestamp();
        Volatile.Write(ref _shared.IdleTicks, _shared.IdleTicks + (born - _shared.IdleSince)); // it waited until now
        Volatile.Write(ref _shared.IdleSince, 0);
        _own = new OwnThread(_context);
        if (OperatingSystem.IsLinux())
            AttachLinuxThread();
        else if (OperatingSystem.IsMacOS())
            AttachMacThread();
        else
            AttachWindowsThread();

        try
        {
            _engine.Attach();
            _slabPending = _engine.SlabRegistrationPending;
            ReportRefusals(); // the slab's registration, refused (locked memory)
            _pausedAtRegulate = GC.GetTotalPauseDuration(); // before the first piece of ring code, which may come before any regulation
            _compiledAtRegulate = System.Runtime.JitInfo.GetCompilationTime(currentThread: true);
            while (true)
            {
                if ((++Turns & 63) == 0)
                    Regulate(Stopwatch.GetTimestamp()); // a ring that never sleeps still lets the pool adapt
                _inlineStamp = 0; // a new turn: a new inline budget
                _codeStamp = _wokeAt; // and the next piece of ring code reads the clock (it may follow a submission), unless the ring has just woken
                _wokeAt = 0;
                bool progress = DrainInbox();
                _broken?.Throw(); // RingThread.Requests
                progress |= DrainReturnedBuffers();
                if (_alarmCount > 0 && FireAlarms()) // RingThread.Alarms
                    (progress, _sleptOut) = (true, false); // it slept until then
                if (_slotWaits.Count + _bufferWaits.Count > 0)
                    StartWaiting();
                progress |= RunDue(); // RingThread.Requests
                if (_deferredCount > 0)
                {
                    RunDeferred(); // RingThread.Streams
                    progress = true;
                }

                progress |= Reap() > 0;
                progress |= SendLong(); // RingThread.Streams
                if (progress)
                {
                    if (_sleptOut)
                        NoteLostWake();
                    if (_slotWaits.Count + _bufferWaits.Count > 0)
                        StartWaiting();
                    // A ring that always has something else to run never reaches its sleep, which submits: what is built goes
                    // after a few turns (a flow that yields in a loop, or code posted without end, held every read of its ring)
                    if (_engine.Unsubmitted >= _submitBatch || (_engine.Unsubmitted > 0 && ++_turnsUnsubmitted >= TurnsBeforeSubmit))
                        Submit();
                    if (_stopping)
                    {
                        // It may never be idle: 256 connections whose clients went on kept a pool that was disposed of serving them for good
                        if (_streamCount > 0)
                            StopStreams();
                        if (!_abandoned && Stopwatch.GetTimestamp() - Volatile.Read(ref _stopAt) > StopGrace)
                            Abandon();
                    }

                    if (_streamCount > 0 && (Turns & LookMask) == 0)
                        LookBehind(); // RingThread.Placement
                    continue;
                }

                if (_given is not null && TakeBackUnlessCalledFor()) // RingThread.Balance
                {
                    if (_sleptOut)
                        NoteLostWake();
                    if (_engine.Unsubmitted > 0)
                        Submit(); // its own do not wait behind that
                    continue;
                }

                if (_cancelsWanted > 0)
                    CancelWanted(); // the kernel took nothing more as one was asked, perhaps, and no other completes

                // Where the engine submits in the same call as it sleeps (io_uring), submitting first would
                // cost a second system call per cycle.
                if (_engine.Unsubmitted > 0 && !_engine.SleepSubmits)
                {
                    Submit();
                    if (_engine.Unsubmitted > 0)
                    {
                        // The kernel took only part of the queue: never sleep on operations it has not seen.
                        PartialSubmits++;
                        continue;
                    }
                }

                if (_stopping)
                {
                    if ((_streamCount > 0 && StopStreams()) || TakeBack()) // what it gave is not left to a ring that stops as well
                        continue;
                    if (_engine.InFlight == 0 && _streamCount == 0 && _slotWaits.Count == 0 && _bufferWaits.Count == 0 && _parkedFlushes == 0 && TryCloseInbox())
                        break;
                    if (!_abandoned && Stopwatch.GetTimestamp() - Volatile.Read(ref _stopAt) > StopGrace)
                    {
                        Abandon();
                        continue;
                    }
                }

                Sleep();
            }
        }
        catch (Exception e)
        {
            throw Failed(e);
        }
        finally
        {
            Ended();
        }
    }

    /// <summary>What ends the process, once the listeners know which ring it was and in what state.</summary>
    private InvalidOperationException Failed(Exception e)
    {
        string state = DebugState;
        try
        {
            RingEvents.Log.RingFailed(Pool.Id, Index, state, e); // to a listener of the process; maybe lost outside it
        }
        catch (Exception)
        {
            // a listener that throws must not replace the exception that stops the process
        }

        return new InvalidOperationException($"An exception escaped the thread of Evariops.IO.Rings, pool {Pool.Id}, {state}.", e);
    }

    /// <summary>The thread's last act: what the ring held goes back.</summary>
    private void Ended()
    {
        DropAlarms(); // a ring that stopped runs none
        LeaveProcessors(); // RingThread.Placement
        _attendant?.End(); // RingThread.Requests
        _engine.Dispose();
        if (_schedstat >= 0)
            _ = Linux.close(_schedstat);
        _schedstat = -1;
        if (_engine.SlabReleasable)
            ReceiveBuffers?.Free(); // otherwise the kernel may still read it
        if (_engine.SlabReleasable && OrphanLentBuffers())
            _engine.FreeSlab(); // otherwise the last lease given back frees it
        if (_threadHandle != 0)
            CloseHandle(_threadHandle);
        _threadHandle = 0;
        if (OperatingSystem.IsMacOS())
            Volatile.Write(ref _tid, 0); // the system gives the name of a thread that ended to another one
        t_current = null;
        _exited.TrySetResult();
    }

    // Platform calls live in their own methods: the JIT binds a [SuppressGCTransition] import when it compiles the
    // calling method, even in a branch that never runs, and kernel32 exists on Windows only.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void AttachWindowsThread()
    {
        _threadHandle = OpenOwnThreadHandle();
    }

    /// <summary>
    /// Its CPU time is all it needs. No priority: .NET applies none there, and the classes of service macOS has instead would
    /// have to be measured first.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void AttachMacThread() => Volatile.Write(ref _tid, MacOS.CurrentThread());

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void AttachLinuxThread()
    {
        _tid = Linux.gettid();
        _schedstat = Linux.OpenSchedstat();
        SampleWait(out _); // what a hold is qualified against (RingThread.Held)

        // .NET does not apply Thread.Priority on Linux; a nice value per thread is the counterpart. Going below
        // 0 needs CAP_SYS_NICE (or RLIMIT_NICE): refused silently otherwise, the thread keeps the default.
        int nice = _priority switch
        {
            ThreadPriority.Highest => -10,
            ThreadPriority.AboveNormal => -5,
            ThreadPriority.BelowNormal => 5,
            ThreadPriority.Lowest => 10,
            _ => 0,
        };
        if (nice != 0)
            Linux.setpriority(Linux.PRIO_PROCESS, (uint)_tid, nice);

        if (_sliceNanoseconds > 0)
        {
            Marshal.SetLastPInvokeError(0);
            int current = Linux.getpriority(Linux.PRIO_PROCESS, (uint)_tid);
            if (current != -1 || Marshal.GetLastPInvokeError() == 0)
                Linux.SetFairSlice(_tid, _sliceNanoseconds, current); // its nice value kept
        }
    }

    private static nint OpenOwnThreadHandle()
    {
        // GetCurrentThread returns a pseudo-handle valid only on this thread; duplicate a real one.
        // (With 0x0400, THREAD_SET_LIMITED_INFORMATION, every QueryThreadCycleTime failed: RingPool.RingCycles stayed 0.)
        nint process = GetCurrentProcess();
        return DuplicateHandle(process, GetCurrentThread(), process, out nint real, THREAD_QUERY_LIMITED_INFORMATION, 0, 0) != 0 ? real : 0;
    }

    /// <summary>How long a stopping ring waits for what it was given before it cancels it (a sleep lasts a second at most).</summary>
    private static readonly long StopGrace = Stopwatch.Frequency;

    /// <summary>
    /// Ring thread, stopping for a second already: the operations still waiting fail (they will never get a slot or a
    /// buffer from a device that does not answer, or a lease never given back), those in flight are cancelled, and
    /// both end with <see cref="ObjectDisposedException"/> (<see cref="Finish"/>).
    /// </summary>
    private void Abandon()
    {
        _abandoned = true;
        List<IoOp> ended = _cancelledWaits;
        while (_slotWaits.Count > 0)
            ended.Add(_slotWaits.Dequeue());
        while (_bufferWaits.Count > 0)
            ended.Add(_bufferWaits.Dequeue());
        _shared.BuffersWanted = 0;
        foreach (IoOp op in ended)
            Finish(op, IoOp.StatusPoolDisposed, 0);
        ended.Clear();

        bool asked = false;
        foreach (IoOp? op in _inflight)
        {
            if (op is not null)
                asked |= Cancel(op);
        }

        if (asked)
            Submit();
    }

    private const int TurnsBeforeSubmit = 8;
    private int _turnsUnsubmitted; // turns that went on with operations built and not submitted

    private static readonly long s_justNow = Stopwatch.Frequency / 20; // 50 ms, of a sleep of a second

    private static readonly long s_safetyTicks = Tuning.Ticks(RingEngine.SafetyNanoseconds / 1e6);

    /// <summary>
    /// What came after the sleep is not late, however long the ring then waits for a processor, nor what it does for the time that has passed (<see cref="Abandon"/>). What came just as it ended is not either, if a thread woke the ring for it. A completion of the kernel's tells nothing, and counts: once in twenty thousand sleeps, if it has no regard for the clock. It was counted with operations in flight, whether there was something to do or not: a slow device counted,
    /// and a ring that has nothing but sockets never did. What is in no hurry was left there without a wake-up (<see cref="TryPostWithoutWaking"/>): nothing is known then.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void NoteLostWake()
    {
        _sleptOut = false;
        if (Volatile.Read(ref _shared.LeftQuietly) == 0 && Stopwatch.GetTimestamp() - Volatile.Read(ref _shared.WokenAt) > s_justNow)
            Volatile.Write(ref WaitTimeouts, WaitTimeouts + 1);
    }

    private void Submit()
    {
        _turnsUnsubmitted = 0;
        Submits++;
        _engine.Submit();
    }

    private void Sleep()
    {
        // The last look at the completions before the wait runs the continuations it resumes: work, not a wait. Done
        // with the ring marked as waiting, a continuation that held the ring from there was never seen held by the watch,
        // nor routed around (a test of the held ring failed one run in a few under the load of the whole suite).
        long t1;
        if (_engine.PrepareSleep() && Reap() > 0)
        {
            t1 = Stopwatch.GetTimestamp();
            _sleptOut = false;
        }
        else
        {
            // The end of the last piece, if it ran in this turn or the one before: a ring that wakes for one request reads the clock once less
            long t0 = Turns - _stampedTurn <= 1 ? _lastStamp : Stopwatch.GetTimestamp();
            Volatile.Write(ref _shared.IdleSince, t0);
            WaitForWork(t0);
            t1 = Stopwatch.GetTimestamp();
            _sleptOut = _sleepsToTheLimit && _foundSomething && (_timeIsOver || t1 - t0 >= s_safetyTicks);
            // A wake is progress, published before the ring stops looking idle: the watch (this ring's own regulation
            // below included) saw no turn during the sleep, and took a ring that had just woken for one held since the
            // last watch, up to the second a sleep lasts (seen in an application: holds of 985 to 998 ms, a second apart)
            Volatile.Write(ref Turns, Turns + 1);
            Volatile.Write(ref _shared.IdleSince, 0);
            Volatile.Write(ref _shared.IdleTicks, _shared.IdleTicks + (t1 - t0));
            if (t1 - t0 > s_baselineTicks)
                ForgetFlows(); // nothing keeps the code of a flow that is over: a ring at rest wakes once a second
        }

        if (_handedOver != _shedRunSeen)
            ObservePool(t1); // continuations are with the pool: a ring that only sleeps would never see that it stopped
        ForgetHandedOver();
        if (!Regulate(t1))
            _wokeAt = t1; // nothing took time since: the first piece starts there
    }

    /// <summary>
    /// The ring has nothing to do: it sleeps in the kernel until a completion or a wake-up, and does not poll for work (a
    /// ring that waits does not use a processor), unless it was asked to (<see cref="RingPoolOptions.MaxPerformance"/>, <see cref="LookForWork"/>).
    /// The engine was prepared for the sleep and the completions looked at once more (<see cref="Sleep"/>). With an alarm
    /// armed, the sleep ends at its time at the latest (RingThread.Alarms).
    /// </summary>
    private void WaitForWork(long now)
    {
        _sleepsToTheLimit = _foundSomething = _timeIsOver = false;
        if (_streamCount > 0)
            CountCrowd(); // RingThread.Streams
        if (_lookTicks == 0)
        {
            SleepForWork(now);
        }
        else if (!LookForWork(now))
        {
            SleepForWork(now);
            NoteWait(Stopwatch.GetTimestamp() - now);
        }
    }

    private readonly long _lookTicks; // how long it looks for work at most before it sleeps (0: it sleeps at once)
    private const int LooksPerYield = 16;
    private static readonly long s_interrupted = Stopwatch.Frequency / 100_000; // 10 µs between two looks: the processor went to another thread
    private const int Looking = 2;    // of _shared.Sleeping, beside 0 (it works) and 1 (it sleeps, and has to be woken)
    private long _usualWait;          // how long the ring usually waits for work: a moving average, in ticks
    internal long LookedTicks;        // time spent looking, taken off its CPU time by the regulation

    /// <summary>
    /// Looks for work for about twice as long as it usually takes to come, <see cref="_lookTicks"/> at most, and not at all where it takes
    /// longer than that. True when there is some. Whoever posts to it meanwhile makes no system call.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool LookForWork(long start)
    {
        if (_usualWait > _lookTicks || _lookedAt.Count > 0)
            return false;
        if (_engine.Unsubmitted > 0)
            Submit();
        long limit = Math.Min(_lookTicks, _usualWait * 2 + _lookTicks / 8);
        Volatile.Write(ref _shared.Sleeping, Looking); // whoever posts does not wake it, and does not take it for one that works (ShouldServeOthers)
        long from = Stopwatch.GetTimestamp(), now = from;
        bool found;
        for (int looks = 1; ; looks++)
        {
            found = !InboxEmpty || !ReturnedBuffersEmpty || _engine.HasCompletions || (_alarmCount > 0 && NanosecondsToAlarm(now) <= 0);
            if (found || now - from >= limit)
                break;
            if (looks % LooksPerYield == 0)
                Linux.Yield();
            else
                Thread.SpinWait(1);
            long last = now;
            now = Stopwatch.GetTimestamp();
            if (now - last > s_interrupted)
            {
                _usualWait = 2 * _lookTicks; // another thread needed this processor: not again before a few short waits
                now = last;                  // and what it ran for is not this ring's: LookedTicks is taken off its CPU time
                break;
            }
        }

        Volatile.Write(ref _shared.Sleeping, 0);
        Volatile.Write(ref LookedTicks, LookedTicks + (now - from));
        if (found)
            NoteWait(now - start);
        return found;
    }

    // An idle hour counts as a few of the longest: the ring looks again soon after work comes back
    private void NoteWait(long ticks) => _usualWait += (Math.Min(ticks, _lookTicks * 4) - _usualWait) / 8;

    private void SleepForWork(long now)
    {
        Sleeps++;
        // Against a lost wake-up: a poster pushes (a full fence) then reads Sleeping; the ring writes Sleeping, then
        // reads the inbox behind a full fence. One of the two sees the other. The same for whoever has something to give (RingThread.Balance).
        OfferItself();
        if (_shared.LeftQuietly != 0)
            _shared.LeftQuietly = 0;
        Volatile.Write(ref _shared.Sleeping, 1);
        Interlocked.MemoryBarrier();
        if (!InboxEmpty || !ReturnedBuffersEmpty || IsCalled)
        {
            Volatile.Write(ref _shared.Sleeping, 0);
            AnswerCalls();
            return;
        }

        // A ring that left continuations with the thread pool sleeps briefly, then looks whether they started.
        long nanoseconds = _handedOver != _shedRunSeen ? RingEngine.BriefMilliseconds * 1_000_000L : RingEngine.SafetyNanoseconds;
        if (_alarmCount > 0)
            nanoseconds = Math.Min(nanoseconds, NanosecondsToAlarm(now));
        if (_lookedAt.Count > 0)
            nanoseconds = Math.Min(nanoseconds, 1); // submits, and goes on with the sockets in doubt (RingThread.HangUps)
        _sleepsToTheLimit = nanoseconds == RingEngine.SafetyNanoseconds;
        if (nanoseconds > 0)
            _timeIsOver = _engine.Sleep(nanoseconds); // an alarm due already: the next turn runs it
        _foundSomething = !InboxEmpty || !ReturnedBuffersEmpty || _engine.HasCompletions; // while it still says that it sleeps: what comes from here on does not wait for it to wake

        Volatile.Write(ref _shared.Sleeping, 0);
        Slept();
        AnswerCalls();
    }
}
