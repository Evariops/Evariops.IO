using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

// A held ring says so (docs/spec-ring-code.md). The library cannot keep code that lives on a ring from holding its
// thread; it makes sure it never goes unnoticed, and that the code has a name. A code ring stamps the time before each
// piece of its code (a continuation it resumes, a body or a callback posted to it) and clears the stamp after: whoever
// looks at the ring meanwhile sees how long it has been held, and by what. A piece that held it longer than a threshold
// is counted when it returns; one that holds it for long is reported while it lasts, by the other rings at their
// regulation (each ring passes there at least once a second, even idle), by a thread that posts to it, and by the
// disposal of the pool. Nothing is moved, interrupted or issued again.
internal sealed partial class RingThread
{
    private static readonly long s_holdTicks = Stopwatch.Frequency * 400 / 1_000_000;  // counted: what an overrun was before the code rings
    internal static readonly long ReportTicks = Stopwatch.Frequency * 25 / 1000;        // reported: the default of Seastar's stall detector

    private int _codeDepth;           // ring thread: pieces of ring code on its stack (a piece may complete an operation that resumes another)
    private long _codeStamp;          // ring thread: when the last piece of this turn returned (0: none yet): the next one starts there
    private long _pieceStart;         // ring thread: when the piece running now started (moved by the library's own slow work, ExcludeFromCode)
    internal long Holds;              // ring thread: pieces of ring code that held this ring longer than s_holdTicks (collections excluded)
    internal long HeldTicks;          // ring thread: the time they held it
    private TimeSpan _pausedAtRegulate; // ring thread: the collector's total pause time at the last regulation (a few turns ago at most)

    /// <summary>
    /// Code ring thread: a piece of ring code starts (<paramref name="what"/> names it: a state machine, a delegate, a work
    /// item). Returns its start, for <see cref="LeaveCode"/>; 0 on a service ring, or inside another piece.
    /// </summary>
    /// <remarks>
    /// One clock read per piece, as the adaptive mode reads one per inline continuation: a piece that follows another in
    /// the same turn starts where the previous one returned (the library's work in between, a completion or two, is
    /// charged to it: far below the threshold). Two reads per piece cost 5 % on a null device (14 ns a continuation).
    /// </remarks>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal long EnterCode(object? what)
    {
        if (!_codeRing || _codeDepth++ != 0)
            return 0;
        long now = _codeStamp != 0 ? _codeStamp : Stopwatch.GetTimestamp();
        _pieceStart = now;
        _shared.HeldBy = what;
        Volatile.Write(ref _shared.HeldSince, now);
        return now;
    }

    /// <summary>Code ring thread: the piece started by <see cref="EnterCode"/> returned.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void LeaveCode(long since)
    {
        ResetThreadIfChanged(); // what the application's code changed on the thread (RingThread.Resumption)
        if (!_codeRing || --_codeDepth != 0)
            return;
        long now = Stopwatch.GetTimestamp();
        _codeStamp = now;
        Volatile.Write(ref _shared.HeldSince, 0);
        if (now - _pieceStart > s_holdTicks)
            NoteHold(_pieceStart, now);
    }

    /// <summary>
    /// Ring thread: the time just spent was the library's own (opening this ring's handle of a file, the first time an
    /// operation on that file reaches it: hundreds of µs behind a file-system filter, more under an antivirus), not the
    /// code that issued the operation. The piece running now starts again from here.
    /// </summary>
    private void ExcludeFromCode(long now)
    {
        if (_codeDepth == 0)
            return;
        _pieceStart = now;
        Volatile.Write(ref _shared.HeldSince, now);
    }

    /// <summary>A piece of ring code held this ring longer than the threshold: counted, and reported if it was long.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void NoteHold(long since, long now)
    {
        // The collector stopped every thread meanwhile: its pauses since the last regulation (which may be a little older
        // than the piece) are not the code's time
        long held = now - since - (long)((GC.GetTotalPauseDuration() - _pausedAtRegulate).TotalSeconds * Stopwatch.Frequency);
        if (held <= s_holdTicks)
        {
            _shared.HeldBy = null;
            return;
        }

        Volatile.Write(ref Holds, Holds + 1);
        Volatile.Write(ref HeldTicks, HeldTicks + held);
        if (held > ReportTicks)
            ReportHold(since, now, ongoing: false);
        else
            _shared.HeldBy = null; // nothing keeps the code's objects alive once it returned
    }

    /// <summary>Whether a piece of ring code has held this code ring for longer than the counting threshold (any thread: approximate).</summary>
    internal bool IsHeld
    {
        get
        {
            long since = Volatile.Read(ref _shared.HeldSince);
            return since != 0 && Stopwatch.GetTimestamp() - since > s_holdTicks;
        }
    }

    /// <summary>When the piece of ring code running now started, or 0 (any thread).</summary>
    internal long HeldSince => Volatile.Read(ref _shared.HeldSince);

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
        if (now - since <= ReportTicks)
            return;
        long held = now - since - (long)((GC.GetTotalPauseDuration() - _pausedAtRegulate).TotalSeconds * Stopwatch.Frequency);
        if (held > ReportTicks && Volatile.Read(ref _shared.ReportedSince) != since
            && Interlocked.Exchange(ref _shared.ReportedSince, since) != since)
            ReportHold(since, now, ongoing: true);
    }

    /// <summary>Reports a hold (whoever sees it: the ring when the piece returned, or another thread while it lasts).</summary>
    private void ReportHold(long since, long now, bool ongoing)
    {
        if (!ongoing && Volatile.Read(ref _shared.ReportedSince) == since)
        {
            _shared.HeldBy = null;
            return; // reported while it lasted: the event that ends it says nothing more
        }

        Interlocked.Increment(ref _shared.HoldReports);
        RingEvents.Log.RingCodeHeld(Pool.Id, Index, Stopwatch.GetElapsedTime(since, now).TotalMilliseconds, ongoing, _shared.HeldBy);
        if (!ongoing)
            _shared.HeldBy = null;
    }

    /// <summary>Holds reported so far (counted by whoever reported them).</summary>
    internal long HoldReports => Volatile.Read(ref _shared.HoldReports);
}
