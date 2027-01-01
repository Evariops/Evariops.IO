using System.Diagnostics;
using System.Globalization;

namespace Evariops.IO.Rings;

/// <summary>
/// Constants of the library that a benchmark varies without a build of its own: each is read once, from the AppContext
/// data <c>Evariops.IO.Rings.Tuning.&lt;name&gt;</c> if a process set it before its first pool, else the value here.
/// Static read-only fields: tiered compilation turns each one into a constant. Not options: an application has no reason
/// to set them, and they are no contract. Each one is a threshold of the inventory of the mechanisms (docs/rings/design.md,
/// "Every mechanism, and why it is there"); one that the sweeps find without effect goes back to a plain constant.
/// </summary>
internal static class Tuning
{
    private const string Prefix = "Evariops.IO.Rings.Tuning.";

    // ---- The regulation of the adaptive rings (Linux): RegulationSettings ----

    /// <summary>How often the active rings are regulated, in milliseconds.</summary>
    public static readonly double RegulationPeriodMilliseconds = Read(nameof(RegulationPeriodMilliseconds), 20);

    /// <summary><see cref="RegulationSettings.ShrinkMargin"/>.</summary>
    public static readonly double ShrinkMargin = Read(nameof(ShrinkMargin), 0.8);

    /// <summary><see cref="RegulationSettings.GrowFactor"/>.</summary>
    public static readonly double GrowFactor = Read(nameof(GrowFactor), 2);

    /// <summary><see cref="RegulationSettings.ShedCompletions"/>.</summary>
    public static readonly long ShedCompletions = (long)Read(nameof(ShedCompletions), 64);

    /// <summary><see cref="RegulationSettings.ShedShare"/>.</summary>
    public static readonly double ShedShare = Read(nameof(ShedShare), 1.0 / 8);

    /// <summary><see cref="RegulationSettings.Smoothing"/>.</summary>
    public static readonly double Smoothing = Read(nameof(Smoothing), 0.75);

    /// <summary><see cref="RegulationSettings.ShrinkRings"/>.</summary>
    public static readonly int ShrinkRings = (int)Read(nameof(ShrinkRings), 1);

    /// <summary><see cref="RegulationSettings.ContentionHold"/>, in milliseconds.</summary>
    public static readonly double ContentionHoldMilliseconds = Read(nameof(ContentionHoldMilliseconds), 1000);

    /// <summary>How often a ring thread samples its wait for a processor (Linux, schedstat), in milliseconds.</summary>
    public static readonly double ContentionSampleMilliseconds = Read(nameof(ContentionSampleMilliseconds), 10);

    /// <summary>How long a ring that has connections runs with another one waiting behind it before it sends that one to another processor (Linux), in milliseconds.</summary>
    public static readonly double ApartAfterMilliseconds = Read(nameof(ApartAfterMilliseconds), 0.2);

    /// <summary><see cref="RegulationSettings.SpreadSwitches"/>.</summary>
    public static readonly long SpreadSwitches = (long)Read(nameof(SpreadSwitches), 64);

    /// <summary><see cref="RegulationSettings.SpreadTargetBusy"/>.</summary>
    public static readonly double SpreadTargetBusy = Read(nameof(SpreadTargetBusy), 0.5);

    // ---- Ordinary code resumed on a ring, and ring code ----

    /// <summary>An inline continuation longer than this many inline budgets is an overrun (a preemption or a DPC is not one).</summary>
    public static readonly double OverrunFactor = Read(nameof(OverrunFactor), 4);

    /// <summary>
    /// A long hold, in milliseconds: what the four thresholds below start from. Seastar's stall detector has the same
    /// default. Each keeps a name of its own, for a sweep that moves one of them alone.
    /// </summary>
    public static readonly double LongHoldMilliseconds = Read(nameof(LongHoldMilliseconds), 25);

    /// <summary>
    /// An overrun that met a collection is forgiven if it stays below this once the pauses are taken off, in
    /// milliseconds; beyond, it is charged without them.
    /// </summary>
    public static readonly double ForgivenCollectionMilliseconds = Read(nameof(ForgivenCollectionMilliseconds), LongHoldMilliseconds);

    /// <summary>An overrun from this length on marks its async method faulty on every ring (FaultyCode), in milliseconds.</summary>
    public static readonly double FaultyHoldMilliseconds = Read(nameof(FaultyHoldMilliseconds), LongHoldMilliseconds);

    /// <summary>A service ring held this long by the code it resumed is routed around (RingPool.WatchServiceRing), in milliseconds.</summary>
    public static readonly double HeldBypassMilliseconds = Read(nameof(HeldBypassMilliseconds), LongHoldMilliseconds);

    /// <summary>A ring held this long by the code it runs is reported (RingEvents), in milliseconds.</summary>
    public static readonly double HoldReportMilliseconds = Read(nameof(HoldReportMilliseconds), LongHoldMilliseconds);

    /// <summary>A ring held this long by the code it runs is told to the application's own log, by who serves connections there (IWatched.SayHeld), in milliseconds.</summary>
    public static readonly double HoldSaidMilliseconds = Read(nameof(HoldSaidMilliseconds), 1000);

    /// <summary>
    /// A piece of ring code longer than this is counted as a hold, and a code ring held that long is avoided by
    /// RingPool.Run, in microseconds: what an overrun was before the code rings.
    /// </summary>
    public static readonly double HoldCountMicroseconds = Read(nameof(HoldCountMicroseconds), 400);

    /// <summary>
    /// What the code of its connections may hold a ring for before it is sent to the thread pool, in milliseconds, given back
    /// at a hundredth of the time that passes. It covers what looks like that code and is not: an allocation that meets a
    /// collection and stops for 5 ms, where .NET says it paused for 0.5; a host that takes the processor of a
    /// virtual machine for a millisecond.
    /// </summary>
    public static readonly double StreamCreditMilliseconds = Read(nameof(StreamCreditMilliseconds), 10);

    /// <summary>
    /// The pieces of code a ring runs in a row, without sleeping and for several connections, before it gives one of them to a ring that sleeps
    /// (RingThread.Balance); <see cref="int.MaxValue"/>: never. A count, not a time. With 64, connections that crowd one ring are served 10 % less in
    /// their first second, for they take longer to spread, and nothing else changes.
    /// </summary>
    public static readonly int GiveAfterPieces = (int)Read(nameof(GiveAfterPieces), 16);

    /// <summary>Continuations handed over and not started for this long: the thread pool is stuck, in milliseconds.</summary>
    public static readonly double PoolStallMilliseconds = Read(nameof(PoolStallMilliseconds), 1);

    /// <summary>Stall periods (<see cref="PoolStallMilliseconds"/>) without a start before a ring asks for a drainer.</summary>
    public static readonly int CaptureAfter = (int)Read(nameof(CaptureAfter), 100);

    // ---- Direct calls and submission ----

    /// <summary>Single operations issued in a row on an empty ring before the next ones go direct; <see cref="int.MaxValue"/>: never.</summary>
    public static readonly int DirectAfter = (int)Read(nameof(DirectAfter), 4);

    /// <summary>How long a slow device sends a ring's direct calls back to the I/O ring, in milliseconds.</summary>
    public static readonly double DirectOffMilliseconds = Read(nameof(DirectOffMilliseconds), 1000);

    /// <summary>Linux, code rings: operations waiting to be submitted from which the call that fetches completions submits them.</summary>
    public static readonly int FetchSubmitBatch = (int)Read(nameof(FetchSubmitBatch), 16);

    /// <summary>
    /// Adaptive rings: active rings busier than this on average (working, not waiting): twice as many. Ordinary code
    /// resumed inline is work: with 0.75, 16 flows computing 50 µs after each read stayed on 11 rings, two flows sharing
    /// a ring took turns on its thread, and they read 95K blocks per second (.NET 108K to 112K); with 0.6, 110K to 115K,
    /// p50 182 -> 141 µs, for 7 % more CPU per read. Nothing else moved beyond the noise (load from 1 to 256 callers,
    /// commits, small files, bad consumers, a busy or starved thread pool; XFS at 50 µs and the device without latency);
    /// 0.5 cost 15 to 70 % more CPU per read to 16 callers without work.
    /// </summary>
    public static readonly double GrowBusy = Read(nameof(GrowBusy), 0.6);

    /// <summary>
    /// Adaptive rings: a service ring busier than this whose inline continuations belong to several flows moves one of
    /// them to the idlest active ring, if one is less than half busy, at each regulation (20 ms) while that lasts (0:
    /// never). Flows resumed on a ring stay there, and deep flows gather on the rings whose completions come last: 16
    /// flows of 32 reads each ended on two or three saturated rings of 32.
    /// </summary>
    public static readonly double SpreadBusy = Read(nameof(SpreadBusy), 0.9);

    /// <summary>
    /// Adaptive rings, Linux: how long on average, in microseconds, the active ring threads waited each time they got a processor (a
    /// moving average) from which the processors count as contended, with <see cref="RingPoolOptions.RingContendedWait"/>.
    /// </summary>
    public static readonly double ContendedSliceMicroseconds = Read(nameof(ContendedSliceMicroseconds), 2);

    /// <summary>
    /// Adaptive: on a dense ring (<see cref="InlineDenseOps"/>), a continuation longer than the budget but short of an
    /// overrun suspends inlining on that ring for this many times its excess over the budget. Code that computes 150 to
    /// 400 µs after each await was neither suspended nor counted: on 4 rings of 17 flows each, 4 such flows held their
    /// rings at every turn, and the 64 others read 193K to 218K blocks per second at 300 µs (thread-pool resumption 543K
    /// to 553K); now 440K to 490K, and 440K to 456K at 150 µs (286K before). 0: never.
    /// </summary>
    public static readonly int InlineDebtFactor = (int)Read(nameof(InlineDebtFactor), 100);

    /// <summary>
    /// Adaptive: the debt applies on a ring with more operations than this in flight or to submit, which wait behind a long
    /// continuation. With a threshold of 12, the same load on 16 rings lost 9 % of its reads (backoffs handed over flows
    /// that waited for nobody); with 16, nothing changed there, nor under a healthy load.
    /// </summary>
    public static readonly int InlineDenseOps = (int)Read(nameof(InlineDenseOps), 16);

    /// <summary>How long a ring looks for work at most before it sleeps, with <see cref="RingPoolOptions.MaxPerformance"/>.</summary>
    public static readonly double LookMicroseconds = Read(nameof(LookMicroseconds), 50);

    /// <summary><paramref name="milliseconds"/> in <see cref="Stopwatch"/> ticks.</summary>
    public static long Ticks(double milliseconds) => (long)Math.Round(milliseconds * Stopwatch.Frequency / 1000);

    // A value that is not a number leaves the constant as it is: thrown here, it failed every pool of the process
    private static double Read(string name, double value) => AppContext.GetData(Prefix + name) switch
    {
        string text when double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out double number) => number,
        int or long or double => Convert.ToDouble(AppContext.GetData(Prefix + name), CultureInfo.InvariantCulture),
        _ => value,
    };
}
