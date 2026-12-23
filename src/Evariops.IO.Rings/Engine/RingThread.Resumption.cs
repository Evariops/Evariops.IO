using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

// Adaptive resumption: which continuations of awaiters that are not bound to this ring run inline, which go to the
// thread pool, and whether the thread pool still starts what the ring hands to it.
internal sealed partial class RingThread
{
    /// <summary>
    /// Ring thread: may the continuation of an awaiter that is not bound to this ring run inline now?
    /// Yes while this turn has spent less than the budget in such continuations, and the ring is not paying
    /// for an earlier overrun.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryBeginInline()
    {
        long now = _inlineStamp;
        if (now == 0)
        {
            now = Stopwatch.GetTimestamp();
            _inlineStamp = now;
            _inlineTurnStart = now;
            ObservePool(now);
        }

        // A stuck thread pool (starved by blocking code elsewhere in the application) would hold every
        // continuation handed to it: the turn budget no longer applies. The backoff after an overrun still does.
        if (now < _noInlineUntil || (now - _inlineTurnStart >= _inlineBudget && !_poolStalled))
        {
            Shed++;
            return false;
        }

        return true;
    }

    /// <summary>
    /// Ring thread, handing a continuation over: whether a penalty sends it (the ring's backoff after an overrun or a debt,
    /// or its async method's after a block) rather than the turn's budget. Such a flow keeps its ring (RingPool.RingForCaller).
    /// </summary>
    internal bool InPenalty(object? state) => _inlineStamp < _noInlineUntil || (_faultyByMethod && Pool.Faulty.Holds(state, _inlineStamp));

    /// <summary>
    /// Ring thread, after <see cref="TryBeginInline"/> said yes: whether the continuation's async method is in its backoff
    /// after an overrun (<see cref="FaultyCode"/>), in which case it goes to the thread pool.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool IsFaulty(object? state)
    {
        if (!_faultyByMethod || !Pool.Faulty.Holds(state, _inlineStamp))
            return false;
        FaultyHandOffs++;
        return true;
    }

    /// <summary>
    /// Once per turn, and after a sleep that left continuations with the pool: is the thread pool starting what
    /// this ring handed to it? Every continuation handed over on this thread counts, whatever carries it (an
    /// operation, a log record, the consumer of a scan, a writer), and each start is counted back.
    /// </summary>
    private void ObservePool(long now)
    {
        long started = Volatile.Read(ref _shared.ShedRun);
        if (started != _shedRunSeen || started == _handedOver)
        {
            _shedRunSeen = started;
            _shedProgressStamp = now;
            _poolStalled = false;
            _stallLooked = false;
        }
        else if (now - _shedProgressStamp > _poolStallTicks)
        {
            // The garbage collector stopped every thread meanwhile: the pool's workers did not have that time either
            // (taken for a stall, each collection started a drainer: -40 % with a collection every 200 ms)
            // At the first look after progress, the pauses since then are not known: a collection meanwhile starts the wait
            // again, once. From then on the pauses are taken off: started again at each collection, the wait never ended in
            // a process that collects more often than that, and its starved pool got no drainer.
            long paused = RingPool.PausedTicks();
            if (!_stallLooked)
            {
                _stallLooked = true;
                _stallPaused = paused;
                int collections = GC.CollectionCount(0);
                if (collections != _collectionsObserved)
                {
                    _collectionsObserved = collections;
                    _shedProgressStamp = now;
                    return;
                }
            }
            else if (paused != _stallPaused)
            {
                _shedProgressStamp += paused - _stallPaused;
                _stallPaused = paused;
                if (now - _shedProgressStamp <= _poolStallTicks)
                    return;
            }

            if (!_poolStalled)
                PoolStalls++;
            _poolStalled = true;

            // Nothing started for a hundred times as long: the pool's workers are blocked (starvation). Short of that
            // they are only late, and that ends by itself: with every ring at full load the ring threads, which run
            // above normal priority, leave the workers no processor for 10 to 30 ms at a time (traced: 50 items
            // pending in the pool, none completed, no collection). A drainer started then is one more thread fighting
            // for a processor: measured, -25 %. From now on continuations are kept for a drainer, a thread no blocking
            // work item takes away. One for every ring at first; one more each time this ring still sees nothing
            // start that long after.
            if (now - _shedProgressStamp > CaptureAfter * _poolStallTicks && now - _captureStamp > CaptureAfter * _poolStallTicks)
            {
                _captureStamp = now;
                PoolContinuations.Capture(another: PoolContinuations.IsCaptive, stalled: true);
            }
        }
    }

    /// <summary>
    /// Ring thread: a continuation goes to the thread pool. The pool is looked at first (once per turn), before
    /// this one counts: a continuation handed over after a long idle time is not a pool that stopped. The ring
    /// remembers its last ones: a drainer takes those the pool never started.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void NoteHandedOver(IPoolCarrier carrier)
    {
        Debug.Assert(IsCurrent);
        if (_inlineStamp == 0)
        {
            long now = Stopwatch.GetTimestamp();
            _inlineStamp = now;
            _inlineTurnStart = now;
            ObservePool(now);
        }

        RecentlyHandedOver[(int)_handedOver & (RecentlyHandedOver.Length - 1)] = carrier;
        _handedOver++;
    }

    /// <summary>Thread pool: a continuation handed over by this ring starts running.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void NoteStarted() => Interlocked.Increment(ref _shared.ShedRun);

    /// <summary>Continuations this ring handed to the thread pool (any thread: approximate while the ring works).</summary>
    internal long HandedOver => Volatile.Read(ref _handedOver);

    /// <summary>Continuations this ring handed to the thread pool that have not started yet (any thread: approximate while the ring works).</summary>
    internal long HandedOverNotStarted => Volatile.Read(ref _handedOver) - Volatile.Read(ref _shared.ShedRun);

    /// <summary>
    /// Ring thread: runs a continuation inline, without the ring's context (what it awaits next does not come
    /// back here on its own), and charges its duration to the turn. <paramref name="flow"/> is the awaiter's own state
    /// (its async method's box): the same for every continuation of a flow, where <paramref name="state"/> may be a
    /// wrapper made for this one (an ExecutionContext to restore, a late completion).
    /// </summary>
    public void RunInline(Action<object?> continuation, object? state, object? flow)
    {
        Inlined++;
        if (!ReferenceEquals(flow, _lastInlined))
        {
            _lastInlined = flow;
            InlineSwitches++;
        }

        // What runs, for the watch: a ring held by this continuation is reported with its name while it lasts
        // (RingPool.WatchServiceRing), not only when it returns, which a deadlock never does. And which flow runs, for
        // the operations it issues (RingForFlow)
        object? outer = _shared.HeldBy;
        _shared.HeldBy = flow;
        SynchronizationContext.SetSynchronizationContext(null);
        try
        {
            continuation(state);
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(_context);
            _shared.HeldBy = outer;
        }

        ResetThreadIfChanged();
        long now = Stopwatch.GetTimestamp();
        long burst = now - _inlineStamp;
        _inlineStamp = now;
        if (burst > _inlineBudget)
            NoteLong(now, burst, flow);
    }

    /// <summary>
    /// Ring thread, an operation that ordinary code resumed inline here issues while this ring spreads its flows
    /// (<see cref="SpreadTo"/>): the ring it spreads to for the one flow that moves in this epoch (the first one to issue
    /// an operation), this ring for the others. The flow moved resumes there once it awaits what it issued there.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    internal RingThread RingForFlow()
    {
        object? flow = _shared.HeldBy;
        int to = SpreadTo;
        if (flow is null || to < 0)
            return this;
        int epoch = SpreadEpoch;
        if (_moverEpoch != epoch)
        {
            _moverEpoch = epoch;
            _mover = flow;
        }

        if (!ReferenceEquals(flow, _mover))
            return this;
        Spread++;
        return Pool.Rings[to];
    }

    /// <summary>
    /// A continuation longer than the budget: an overrun beyond <see cref="_overrunTicks"/>; below, on a ring where others
    /// wait behind it, a debt: no inlining on this ring for <see cref="RingPoolOptions.InlineDebtFactor"/> times the excess.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void NoteLong(long now, long burst, object? state)
    {
        if (burst > _overrunTicks)
            NoteOverrun(now, burst, state);
        else if (_debtFactor > 0 && _engine.InFlight + _engine.Unsubmitted > _denseOps)
        {
            InlineDebts++;
            _noInlineUntil = Math.Max(_noInlineUntil, now + (burst - _inlineBudget) * _debtFactor);
        }
    }

    // ---- What the application's code leaves on the ring's thread ----
    // Its name, priority and background state are the ring's: code that changed them (a continuation of ordinary code
    // resumed inline, a piece of ring code) must not hand them to the next caller's code. The runtime raises a flag on the
    // thread when any of them is set, for the thread pool, which resets its workers after each work item the same way
    // (Thread.ResetThreadPoolThread): reading it is one load per piece of code. A runtime without that field: the ring
    // compares the three at its regulation instead (every 64 turns and after each sleep).

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_mayNeedResetForThreadPool")]
    private static extern ref bool MayNeedReset(Thread thread);

    private static readonly bool s_seesThreadChanges = SeesThreadChanges();

    /// <summary>Tests: whether this runtime has the flag (otherwise the slower check at each regulation applies).</summary>
    internal static bool ReadsThreadChangeFlag => s_seesThreadChanges;

    private static bool SeesThreadChanges()
    {
        try
        {
            _ = MayNeedReset(Thread.CurrentThread);
            return true;
        }
        catch (MissingFieldException)
        {
            return false;
        }
    }

    /// <summary>Ring thread, after a piece of the application's code: puts back what it changed on the thread.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ResetThreadIfChanged()
    {
        if (s_seesThreadChanges && MayNeedReset(_thread))
            ResetThread();
    }

    /// <summary>Ring thread, at its regulation, on a runtime whose flag it cannot read: compares what code could have changed.</summary>
    private void CheckThread()
    {
        if (!s_seesThreadChanges && (!ReferenceEquals(_thread.Name, _threadName) || !_thread.IsBackground || _thread.Priority != _priority))
            ResetThread();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ResetThread()
    {
        if (!ReferenceEquals(_thread.Name, _threadName))
            _thread.Name = _threadName;
        if (!_thread.IsBackground)
            _thread.IsBackground = true;
        if (_thread.Priority != _priority)
            _thread.Priority = _priority;
        if (s_seesThreadChanges)
            MayNeedReset(_thread) = false; // last: the setters raise it again
    }

    /// <summary>
    /// Whether this ring is waiting for work (asleep): a ring that is not, and whose turns
    /// do not advance, is held by what it runs (any thread: approximate).
    /// </summary>
    internal bool IsWaitingForWork => Volatile.Read(ref _shared.IdleSince) != 0;

    /// <summary>Whether the ring was asked to stop (its pool is being disposed).</summary>
    internal bool IsStopping => _stopping;

    /// <summary>
    /// Operations this ring has built or queued and not handed to the kernel yet (any thread: approximate). While the ring
    /// is held, only the code holding it can have issued them: a synchronous wait for one of them never ends.
    /// </summary>
    internal int NotSubmitted => _engine.Unsubmitted + _slotWaits.Count + _bufferWaits.Count;

    /// <summary>
    /// Ring thread: the time just spent is the library's own (opening this ring's handle of a file, the first time an
    /// operation on that file reaches it), not the caller's continuation that issued the operation. Charged to the
    /// continuation, one such open (hundreds of µs behind a file-system filter) was an overrun on every ring: each
    /// file opened suspended inlining on each ring for 100 times as long.
    /// </summary>
    internal void ExcludeFromInline()
    {
        if (_inlineStamp == 0 && _codeDepth == 0)
            return;
        long now = Stopwatch.GetTimestamp();
        ExcludeFromCode(now); // nor of the piece of ring code that issued it (RingThread.Held)
        if (_inlineStamp == 0)
            return;
        _inlineStamp = now;
        _inlineTurnStart = now;
    }

    /// <summary>
    /// A continuation held the ring for more than four budgets. If the garbage collector ran since this ring last
    /// looked (<see cref="Regulate"/>, a few turns ago at most), every thread was stopped meanwhile: a hold that stays
    /// short of the report mark once the pauses are taken off is the collection's, not the continuation's, and is not
    /// charged. Charged, each collection suspended inlining for 100 times its pause on every ring that was running a
    /// continuation: with a 16 to 21 ms collection eight times per second, 256 callers read 650K blocks per second
    /// instead of 921K (p50 266 to 381 µs instead of 168 to 178). A longer hold is charged without the pauses: until
    /// 10 December it was forgiven whole, so that a ring held for long by code that met a collection was neither
    /// counted, nor backed off, nor named when it returned (seen by Cadastre, under a load that allocates).
    /// Compilations on the ring's thread, and on Linux the time it waited for a processor, are taken off too, strictly: a
    /// continuation whose remainder is no overrun is not one (RingThread.Held, <see cref="NotTheCodes"/>).
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void NoteOverrun(long now, long burst, object? state)
    {
        long charged = burst - NotTheCodes(out long paused); // may take off time from before the continuation too: errs towards not charging
        if (paused > 0)
        {
            InlinePauses++;
            if (charged < s_forgivenTicks)
                return;
        }
        else if (charged <= _overrunTicks)
        {
            InlineExcused++; // the thread compiled, or waited for a processor: not the code's time
            return;
        }

        burst = charged;

        InlineOverruns++;
        OverrunTicks += burst;
        MaxOverrunTicks = Math.Max(MaxOverrunTicks, burst);
        RingEvents.Log.OrdinaryCodeOverran(Pool.Id, Index, burst * 1000.0 / Stopwatch.Frequency, state); // named, whatever its length

        // Held beyond the report mark (blocking code): its async method is handed over by every ring for as long as this
        // ring would have backed off, and this ring goes on running the others' code inline. Shorter, or code without a
        // key (not an async method): this ring backs off. Under a healthy load, preemptions and compilations make overruns
        // of 1 to 6 ms, up to 11 ms, in the method every caller shares: handed over everywhere, 256 callers on a fast
        // device read 3.5M blocks per second instead of 10M.
        long until = now + burst * _inlineBackoff;
        if (!_faultyByMethod || burst < s_faultyTicks || !Pool.Faulty.TryAdd(state, now, until))
            _noInlineUntil = until;

        // Held for long: said with the code's name now that it returned, and the ring is routed to again
        if (burst > ReportTicks && !_codeRing)
            Pool.ServiceRingReturned(Index, burst, state);
    }
}
