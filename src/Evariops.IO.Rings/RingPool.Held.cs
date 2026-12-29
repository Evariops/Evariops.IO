using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

// Service rings held by the ordinary code they resumed inline (the default mode)
public sealed partial class RingPool
{
    // Nothing is written on the hot path for this: a ring that is not waiting for work and whose turns stopped advancing
    // is held by what it runs. Its direct calls count as progress: a flow alone on its ring chains them inside one turn
    // (RingThread.TryDirect), which is the ring serving it, not code holding it (seen before they counted: a healthy load
    // of 16 callers had a ring reported held for its whole run). The watcher (one ring per period) keeps what it saw last;
    // the pool routes new operations around a held ring (NextRing) until it progresses again, so a ring that a deadlock
    // holds for good loses its new callers instead of collecting them (measured before: one caller in N stuck for good,
    // then most of them).
    // The watchers are the rings that work (a ring regulates every 64 turns and after each sleep): while one is busy, a held
    // ring is seen within the report threshold; when every other ring sleeps, within a second or two (a sleep lasts a second
    // at most). No thread of its own watches.
    private readonly long[] _watchTurns;     // the turns and direct calls of each service ring at the watch that first saw that count
    private readonly long[] _watchSince;     // when that watch was
    private readonly long[] _watchPaused;    // the collector's total pause time then (PausedTicks)
    private readonly bool[] _watchReported;
    private long _heldServiceRings;  // bit i: service ring i is held (RingPoolOptions.MaxRings)
    internal long ServiceRingHoldReports;

    private void WatchServiceRing(int i, long now, long paused)
    {
        RingThread ring = _rings[i];
        long turns = Volatile.Read(ref ring.Turns) + Volatile.Read(ref ring.DirectOps);
        // _watchSince[i] == 0: the first look at this ring only notes it. Before, a ring whose thread had not made its first
        // turn yet (a pool just started, on a loaded machine) matched the arrays' zeros and was reported held since the
        // clock's origin (seen: 4,581,897 ms)
        if (_watchSince[i] == 0 || ring.IsWaitingForWork || turns != _watchTurns[i] || ring.IsStopping)
        {
            _watchTurns[i] = turns;
            _watchSince[i] = now;
            _watchPaused[i] = paused;
            _watchReported[i] = false;
            MarkHeld(i, held: false);
            return;
        }

        // No turn since that watch, and not waiting for work: held at least that long, less the collector's pauses. Routed
        // around from one threshold, reported from another (equal by default).
        long held = now - _watchSince[i] - (paused - _watchPaused[i]);
        long threshold = Math.Min(RingThread.BypassTicks, RingThread.ReportTicks);
        if (held < threshold)
            return;
        if (!_watchReported[i])
        {
            // Nor while its thread waited for a processor (Linux: a CPU quota, an overloaded host): under a quota of two
            // processors, 16 rings stopped for 40 to 80 ms by the quota looked held by the code they ran
            held -= ring.WaitedSinceSample();
            // Its turns again, after its wait: this thread may have been stopped by the same quota since it read them. The
            // ring that went on meanwhile counts its waits from a new sample, and looked held for the time both were stopped.
            if (held < threshold || Volatile.Read(ref ring.Turns) + Volatile.Read(ref ring.DirectOps) != turns)
                return;
        }
        if (held >= RingThread.BypassTicks)
            MarkHeld(i, held: true);
        if (!_watchReported[i] && held >= RingThread.ReportTicks)
        {
            _watchReported[i] = true;
            Interlocked.Increment(ref ServiceRingHoldReports);
            RingEvents.Log.OrdinaryCodeHeld(Id, i, held * 1000.0 / Stopwatch.Frequency, ongoing: true, ring.RunningNow, ring.NotSubmitted, ring.InDirectCall);
        }
    }

    private void MarkHeld(int i, bool held)
    {
        long bit = 1L << i;
        if (((Volatile.Read(ref _heldServiceRings) & bit) != 0) != held)
        {
            if (held)
                Interlocked.Or(ref _heldServiceRings, bit);
            else
                Interlocked.And(ref _heldServiceRings, ~bit);
        }
    }

    /// <summary>Ring thread: ordinary code that held service ring <paramref name="index"/> for long returned (RingThread.RunInline).</summary>
    internal void ServiceRingReturned(int index, long heldTicks, object? what)
    {
        MarkHeld(index, held: false);
        Interlocked.Increment(ref ServiceRingHoldReports);
        RingEvents.Log.OrdinaryCodeHeld(Id, index, Stopwatch.GetElapsedTime(0, heldTicks).TotalMilliseconds, ongoing: false, what, 0);
    }

    /// <summary>Service rings held right now by the code they resumed (any thread: approximate).</summary>
    internal int HeldServiceRings => System.Numerics.BitOperations.PopCount((ulong)Volatile.Read(ref _heldServiceRings));

    /// <summary>Whether service ring <paramref name="index"/> is held right now (tests: which ring, not how many).</summary>
    internal bool IsServiceRingHeld(int index) => (Volatile.Read(ref _heldServiceRings) & (1L << index)) != 0;
}
