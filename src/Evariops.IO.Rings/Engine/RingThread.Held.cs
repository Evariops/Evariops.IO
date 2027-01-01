using System.Diagnostics;
using System.Runtime.CompilerServices;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings;

// A held ring says so (docs/rings/spec-ring-code.md). The library cannot keep code that lives on a ring from holding its
// thread; it makes sure it never goes unnoticed, and that the code has a name. A code ring stamps the time before each
// piece of its code (a continuation it resumes, a body or a callback posted to it) and clears the stamp after: whoever
// looks at the ring meanwhile sees how long it has been held, and by what. A piece that held it longer than a threshold
// is counted when it returns; one that holds it for long is reported while it lasts, by the other rings at their
// regulation (each ring passes there at least once a second, even idle), by a thread that posts to it, and by the
// disposal of the pool. Nothing is moved, interrupted or issued again.
/// <summary>What depends on a ring and has something to do when that one is held (<see cref="RingPool.AddWatched"/>).</summary>
internal interface IWatched
{
    /// <summary>On the ring that watches, every 10 ms while one works, and once a second otherwise.</summary>
    void Watch(long now);

    /// <summary>
    /// Code holds ring <paramref name="ring"/> for long: on another ring, that sees it, or on that one once the code has returned (<paramref name="isOver"/>). Told once for each such piece, until
    /// one says that its application knows. <paramref name="code"/>: its name, if it is the application's and is known. <paramref name="request"/>: that of the request that it serves, or what
    /// the server serves its connection with (<see cref="RingRequestContext.Server"/>); null, it serves none.
    /// </summary>
    bool SayHeld(int ring, TimeSpan held, string? code, object? request, bool isOver) => false;
}

internal sealed partial class RingThread
{
    // The thresholds of a hold (their values: Tuning), each one its own decision
    private static readonly long s_holdTicks = Tuning.Ticks(Tuning.HoldCountMicroseconds / 1000);           // counted: what an overrun was before the code rings
    internal static readonly long ReportTicks = Tuning.Ticks(Tuning.HoldReportMilliseconds);                // reported: the default of Seastar's stall detector
    private static readonly long s_saidTicks = Tuning.Ticks(Tuning.HoldSaidMilliseconds);                   // told to the application (IWatched.SayHeld)
    internal static readonly long BypassTicks = Tuning.Ticks(Tuning.HeldBypassMilliseconds);                // a held service ring is routed around (RingPool.WatchServiceRing)
    private static readonly long s_faultyTicks = Tuning.Ticks(Tuning.FaultyHoldMilliseconds);               // an overrun marks its async method faulty (NoteOverrun)
    private static readonly long s_forgivenTicks = Tuning.Ticks(Tuning.ForgivenCollectionMilliseconds);     // an overrun that met a collection is forgiven below it (NoteOverrun)

    private long _lastStamp;          // ring thread: when the last piece returned, in whichever turn...
    private long _stampedTurn = long.MinValue / 2; // ... this one
    private long _wokeAt;             // ring thread: when it last woke, until its next turn
    private long _codeStamp;          // ring thread: when the last piece of this turn returned (0: none yet): the next one starts there
    private long _pieceStart;         // ring thread: when the piece running now started (moved by the library's own slow work, ExcludeFromCode)
    internal long Holds;              // ring thread: pieces of ring code that held this ring longer than s_holdTicks (collections excluded)
    internal long HeldTicks;          // ring thread: the time they held it
    private long _waitUsedUp;         // ring thread, Linux: its wait for a processor (ns) that excused a hold already
    private TimeSpan _pausedAtRegulate; // ring thread: the collector's total pause time, 10 ms ago at most while the ring works
    private TimeSpan _compiledAtRegulate; // ring thread: the time this thread spent compiling, by then

    // ---- What a hold that the clock sees is not: the qualification of an overrun or a hold ----
    // The clock sees how long a piece of code held the ring, not whether the code ran all that time. Three things stop it
    // without being its fault: a collection (every thread stops), a compilation on the ring's thread (the first call of a
    // method), and, on Linux, a thread kept from the processor: preempted by other threads of an overloaded host, or
    // stopped by its cgroup's CPU quota until the next period (tens of milliseconds). Under a quota of two processors,
    // 16 rings had holds of 40 ms, up to 81 ms, in a method that only loops: past the 25 ms that mark a method faulty.
    // The time the thread waited for a processor is its schedstat run delay, which counts throttled time too; sampled
    // every 10 ms, and read again when a hold is long, it costs nothing on the hot path. Windows has no such counter: there a preempted thread still looks like its code.

    /// <summary>
    /// Ring thread, judging a hold that just ended: the collector's pauses since the last regulation (<paramref name="paused"/>),
    /// and what else was not the code's: compilations on this thread, and on Linux the time it waited for a processor.
    /// What is counted is used up: the next hold starts from now (one stall excuses one hold, not every hold until the next
    /// regulation). Like the pauses, it may include a little time from before the hold: it errs towards not charging.
    /// </summary>
    private long NotTheCodes(out long paused)
    {
        TimeSpan pausedNow = GC.GetTotalPauseDuration(), compiledNow = System.Runtime.JitInfo.GetCompilationTime(currentThread: true);
        paused = Math.Max(0, ToTicks(pausedNow - _pausedAtRegulate));
        long other = Math.Max(0, ToTicks(compiledNow - _compiledAtRegulate));
        _pausedAtRegulate = pausedNow;
        _compiledAtRegulate = compiledNow;
        if (OperatingSystem.IsLinux())
            other += UseUpWaited();
        return paused + other;
    }

    private static long ToTicks(TimeSpan time) => (long)(time.TotalSeconds * Stopwatch.Frequency);

    private static long NanosecondsToTicks(long nanoseconds) => (long)(nanoseconds * (Stopwatch.Frequency / 1e9));

    /// <summary>Ring thread, Linux: the time it waited for a processor since its last sample, or since it was last asked.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private long UseUpWaited()
    {
        long at = Math.Max(_shared.WaitedAtSample, _waitUsedUp);
        long now = Linux.RunDelayNanoseconds(_tid);
        if (at < 0 || now < 0)
            return 0;
        _waitUsedUp = now; // the sample stays: a ring that looks at this one in the same turn needs all it has waited since
        return NanosecondsToTicks(now - at);
    }

    private int _schedstat = -1; // Linux: the counters of this thread, open for as long as it lives: read a hundred times a second

    /// <summary>Ring thread, Linux: the time it has waited for a processor so far (-1: unknown), kept for whoever looks at this ring.</summary>
    private long SampleWait(out long slices)
    {
        long waited = _schedstat >= 0 ? Linux.RunDelayNanosecondsOf(_schedstat, out long ran, out slices) : Linux.RunDelayNanoseconds(_tid, out ran, out slices);
        Volatile.Write(ref _shared.WaitedAtSample, waited);
        Volatile.Write(ref _shared.RanAtSample, ran);
        Volatile.Write(ref _shared.SampledAt, Stopwatch.GetTimestamp());
        return waited;
    }

    /// <summary>
    /// Any thread that sees this ring held from outside (the watch, a thread that posts to it): how long its thread has
    /// waited for a processor since its last sample, in <see cref="Stopwatch"/> ticks (Linux; 0 elsewhere, or unknown).
    /// </summary>
    internal long WaitedSinceSample()
    {
        int tid = Volatile.Read(ref _tid);
        return OperatingSystem.IsLinux() && tid != 0 ? WaitedSinceSample(tid) : 0;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private long WaitedSinceSample(int tid)
    {
        long at = Volatile.Read(ref _shared.WaitedAtSample), ranAt = Volatile.Read(ref _shared.RanAtSample), sampledAt = Volatile.Read(ref _shared.SampledAt);
        long now = Linux.RunDelayNanoseconds(tid, out long ran, out _);
        if (at < 0 || now < 0)
            return 0;
        // The kernel counts a wait when it ends. When a quota's period begins, the ring that looks may run again before the
        // one it looks at, which waits still: 75 ms that no counter showed, one time in four. A thread that is runnable and
        // has not run has waited, whether that is counted yet or not.
        long waited = NanosecondsToTicks(now - at);
        return Linux.IsRunnable(tid) ? Math.Max(waited, Stopwatch.GetTimestamp() - sampledAt - NanosecondsToTicks(ran - ranAt)) : waited;
    }

    // ---- In and out of the application's code ----
    // What a piece changed on the thread is put back as it returns (OwnThread). Most pieces run right under the ring's loop, where
    // that is known beforehand. One inside another (code that disposes what other code of the ring waits for) finds the contexts of
    // the outer one, and must leave them.

    private OwnThread _own = null!; // ring thread: from the start of its loop
    private int _pieces;            // pieces of the application's code on the stack

    /// <summary>What a piece of code that runs inside another one found on the thread; nothing for one that does not.</summary>
    internal readonly struct OuterPiece(ExecutionContext? context, SynchronizationContext? synchronization)
    {
        public readonly ExecutionContext? Context = context;
        public readonly SynchronizationContext? Synchronization = synchronization;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private OuterPiece EnterPiece() => _pieces++ == 0 ? default : FindOuter();

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static OuterPiece FindOuter() => new(ExecutionContext.Capture(), SynchronizationContext.Current);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void LeavePiece(in OuterPiece outer)
    {
        if (--_pieces == 0)
            _own.AfterCode();
        else
            OwnThread.AfterInnerCode(outer.Context, outer.Synchronization);
    }

    /// <summary>
    /// Ring thread: a piece of the application's code starts (<paramref name="what"/> names it: a state machine, a delegate, a
    /// work item), which a code ring times. Returns what <see cref="LeaveCode"/> puts back.
    /// </summary>
    /// <remarks>
    /// One clock read per piece, as the adaptive mode reads one per inline continuation: a piece that follows another in
    /// the same turn starts where the previous one returned (the library's work in between, a completion or two, is
    /// charged to it: far below the threshold). Two reads per piece cost 5 % on a null device (14 ns a continuation).
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal OuterPiece EnterCode(object? what)
    {
        if (RaceWindow.Enabled && IsBlocked)
            ThrowBlocked(what);
        OuterPiece outer = EnterPiece();
        if (_codeRing && _pieces == 1)
            StartHold(what);
        return outer;
    }

    /// <summary>
    /// Tests: no code of the application runs while a piece of it blocks below on this ring's stack, whose locks it would find itself in, and whose objects (<see cref="RingLocal{T}"/>) it would have in the middle of a change. All of it
    /// comes through here.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowBlocked(object? what) => throw new InvalidOperationException($"Ring {Index} was about to run {RingEvents.Describe(what)} inside a piece of code that blocks there.");

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void StartHold(object? what)
    {
        long now = _codeStamp != 0 ? _codeStamp : Stopwatch.GetTimestamp();
        _pieceStart = now;
        _shared.HeldBy = what;
        Volatile.Write(ref _shared.HeldSince, now);
    }

    /// <summary>Ring thread: the piece started by <see cref="EnterCode"/> returned.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void LeaveCode(OuterPiece outer)
    {
        LeavePiece(outer);
        if (!_codeRing || _pieces != 0)
            return;
        long now = Stopwatch.GetTimestamp();
        _codeStamp = _lastStamp = now;
        _stampedTurn = Turns;
        long since = _shared.HeldSince;
        Volatile.Write(ref _shared.HeldSince, 0);
        if (now - _pieceStart > s_holdTicks)
            NoteHold(_pieceStart, now, seenSince: since);
        _shared.HeldBy = null; // a ring with nothing more to run would keep what that piece had in hand: the answer of a call that nobody disposed, and its connection with it
    }

    /// <summary>
    /// Ring thread: the time just spent was the library's own (opening this ring's handle of a file, the first time an
    /// operation on that file reaches it: hundreds of µs behind a file-system filter, more under an antivirus), not the
    /// code that issued the operation. The piece running now starts again from here.
    /// </summary>
    private void ExcludeFromCode(long now)
    {
        if (!_codeRing || _pieces == 0 || IsBlocked) // blocked, the piece is not timed (RingThread.ServeWhileBlocked)
            return;
        _pieceStart = now;
        Volatile.Write(ref _shared.HeldSince, now);
    }

    /// <summary>Ring thread: from <paramref name="since"/> on, the kernel worked for the ring (it sent a large piece of a file), not for the code that asked for it.</summary>
    internal void ExcludeSending(long since)
    {
        if (_codeRing && _pieces != 0 && !IsBlocked)
            _pieceStart += Stopwatch.GetTimestamp() - since;
    }

    /// <summary>A piece of ring code held this ring longer than the threshold: counted, and reported if it was long. <paramref name="seenSince"/>: when it began, for the rings that watch.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void NoteHold(long since, long now, long seenSince)
    {
        // A collection, a compilation, a thread kept from the processor (since the last regulation, which may be a little
        // older than the piece) are not the code's time
        long held = now - since - NotTheCodes(out _);
        string? request = _heldFor;
        _heldFor = null;
        if (held <= s_holdTicks)
            return;

        _qualifiedHold = held; // what a stream's code pays for (RunSoon)
        Volatile.Write(ref Holds, Holds + 1);
        Volatile.Write(ref HeldTicks, HeldTicks + held);
        if (held > ReportTicks)
            ReportHold(since, now, ongoing: false, _shared.HeldBy);
        // The others look once a second when they have nothing to do: they missed most of those that last for a second or two
        if (held > s_saidTicks && Interlocked.Exchange(ref _saidSince, seenSince) != seenSince)
            Pool.SayHeld(Index, Stopwatch.GetElapsedTime(0, held), _shared.HeldBy, request, isOver: true);
    }

    // The request that made the piece at hand a long one. Once that piece has returned it is too late to ask: the server goes on with the next request within it

    private string? _heldFor;
    private bool _beganInRequest; // the piece goes on with a request that waited: that one may have held the ring, and not those that the server begins after it

    /// <summary>
    /// Ring thread, as the first part of a request returns: whether it made the piece at hand so long that the application is to be told, with its name (<see cref="HeldFor"/>). By the system's
    /// coarse clock: 4 ns, for each request.
    /// </summary>
    internal bool AsksWhatHeldIt =>
        _shared.HeldSince is var since && Environment.TickCount64 - since / s_ticksOfMillisecond > s_saidMilliseconds && since != 0 && _heldFor is null && !_beganInRequest;

    /// <summary>Ring thread: that request.</summary>
    internal void HeldFor(string request) => _heldFor = request;

    private static readonly long s_ticksOfMillisecond = Stopwatch.Frequency / 1000;
    private static readonly long s_saidMilliseconds = (long)Tuning.HoldSaidMilliseconds - 20; // the coarse clock is late by a few of them

    /// <summary>Whether a piece of ring code has held this code ring for longer than the counting threshold (any thread: approximate).</summary>
    internal bool IsHeld
    {
        get
        {
            long since = Volatile.Read(ref _shared.HeldSince);
            return since != 0 && Stopwatch.GetTimestamp() - since > s_holdTicks;
        }
    }

    /// <summary>Whether it has held this code ring for so long that others do what can be done elsewhere (any thread: approximate).</summary>
    internal bool IsStuck(long now) => Volatile.Read(ref _shared.HeldSince) is var since && since != 0 && now - since > BypassTicks;

    /// <summary>Code ring: the piece of ring code it runs now, or null (any thread: approximate).</summary>
    internal object? HeldByNow => Volatile.Read(ref _shared.HeldSince) != 0 ? Volatile.Read(ref _shared.HeldBy) : null;

    /// <summary>Service ring: the continuation of ordinary code it runs inline now, or null (any thread: approximate).</summary>
    internal object? RunningNow => Volatile.Read(ref _shared.HeldBy);

    /// <summary>Whether the ring's thread is in a direct call now: waiting for the device (any thread: approximate).</summary>
    internal bool InDirectCall => Volatile.Read(ref _shared.InDirectCall) != 0;

    /// <summary>
    /// Any thread: reports this code ring if a piece of ring code has held it for longer than <see cref="ReportTicks"/>,
    /// once per piece (whoever looks first), the collector's pauses since the ring's last regulation not counted (as
    /// <see cref="LeaveCode"/> does). Cheap when it is not held: one read.
    /// </summary>
    internal void ReportIfHeld()
    {
        long since = Volatile.Read(ref _shared.HeldSince);
        if (since == 0)
            return;
        long now = Stopwatch.GetTimestamp();
        if (now - since <= ReportTicks || Volatile.Read(ref _shared.ReportedSince) == since)
            return;
        if (IsStillHeld(since, now, ReportTicks, out object? what) && Interlocked.Exchange(ref _shared.ReportedSince, since) != since)
            ReportHold(since, now, ongoing: true, what);
    }

    private long _saidSince; // the start of the last piece that the application was told of, by whoever saw it first: a ring that watches, or this one as the piece returns

    /// <summary>
    /// The ring that watches: whether a piece of ring code has held this code ring for so long that the application should know, once for each piece. What blocks and says so holds no ring
    /// (<see cref="ServeWhileBlocked"/>): this one computes, or waits where nobody could tell.
    /// </summary>
    internal bool HasNewsOfAHold(long now, out TimeSpan held, out object? what)
    {
        long since = Volatile.Read(ref _shared.HeldSince);
        (held, what) = (Stopwatch.GetElapsedTime(since, now), null);
        return since != 0 && now - since > s_saidTicks && Volatile.Read(ref _saidSince) != since
            && IsStillHeld(since, now, s_saidTicks, out what) && Interlocked.Exchange(ref _saidSince, since) != since;
    }

    /// <summary>Any thread: whether the piece that began at <paramref name="since"/> has held the ring for longer than that. The collector's pauses, and a thread kept from the processor (a CPU quota, an overloaded host), are not the code.</summary>
    private bool IsStillHeld(long since, long now, long ticks, out object? what)
    {
        long held = now - since - (long)((GC.GetTotalPauseDuration() - _pausedAtRegulate).TotalSeconds * Stopwatch.Frequency);
        if (held > ticks)
            held -= WaitedSinceSample();
        what = Volatile.Read(ref _shared.HeldBy);
        return held > ticks && Volatile.Read(ref _shared.HeldSince) == since; // or it returned meanwhile, and was judged there
    }

    /// <summary>Reports a hold (whoever sees it: the ring when the piece returned, or another thread while it lasts).</summary>
    private void ReportHold(long since, long now, bool ongoing, object? what)
    {
        if (!ongoing && Volatile.Read(ref _shared.ReportedSince) == since)
            return; // reported while it lasted: the event that ends it says nothing more
        Interlocked.Increment(ref _shared.HoldReports);
        RingEvents.Log.RingCodeHeld(Pool.Id, Index, Stopwatch.GetElapsedTime(since, now).TotalMilliseconds, ongoing, what);
    }

    /// <summary>Holds reported so far (counted by whoever reported them).</summary>
    internal long HoldReports => Volatile.Read(ref _shared.HoldReports);
}
