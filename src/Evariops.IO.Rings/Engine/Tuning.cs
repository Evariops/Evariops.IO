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

    /// <summary><see cref="RegulationSettings.ShrinkGapShare"/>.</summary>
    public static readonly double ShrinkGapShare = Read(nameof(ShrinkGapShare), 0);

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
    /// An overrun that met a collection is forgiven if it stays below this once the pauses are taken off, in
    /// milliseconds; beyond, it is charged without them.
    /// </summary>
    public static readonly double ForgivenCollectionMilliseconds = Read(nameof(ForgivenCollectionMilliseconds), 25);

    /// <summary>An overrun from this length on marks its async method faulty on every ring (FaultyCode), in milliseconds.</summary>
    public static readonly double FaultyHoldMilliseconds = Read(nameof(FaultyHoldMilliseconds), 25);

    /// <summary>A service ring held this long by the code it resumed is routed around (RingPool.WatchServiceRing), in milliseconds.</summary>
    public static readonly double HeldBypassMilliseconds = Read(nameof(HeldBypassMilliseconds), 25);

    /// <summary>A ring held this long by the code it runs is reported (RingEvents), in milliseconds: the default of Seastar's stall detector.</summary>
    public static readonly double HoldReportMilliseconds = Read(nameof(HoldReportMilliseconds), 25);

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

    /// <summary><paramref name="milliseconds"/> in <see cref="Stopwatch"/> ticks.</summary>
    public static long Ticks(double milliseconds) => (long)Math.Round(milliseconds * Stopwatch.Frequency / 1000);

    private static double Read(string name, double value) => AppContext.GetData(Prefix + name) switch
    {
        string text => double.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture),
        IConvertible number => number.ToDouble(CultureInfo.InvariantCulture),
        _ => value,
    };
}
