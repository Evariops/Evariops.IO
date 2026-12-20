using System.Diagnostics;

namespace Evariops.IO.Rings;

/// <summary>
/// The thresholds of the adaptive rings (Linux): how many service rings outside callers are routed to, when the
/// processors count as contended, and when a saturated ring hands a flow to another one. The pool builds them from its
/// options and the library's constants (<see cref="From"/>, <see cref="Tuning"/>); the tests vary them. The values and
/// what each one is worth are in docs/rings/design.md ("Every mechanism, and why it is there").
/// </summary>
internal sealed record RegulationSettings
{
    /// <summary>The pool's service rings: the most the routing can use.</summary>
    public required int Rings { get; init; }

    /// <summary>Operations in flight or waiting per active ring (<see cref="RingPoolOptions.RingFlows"/>).</summary>
    public required int RingFlows { get; init; }

    /// <summary>Mean busy share of the active rings above which they grow (<see cref="RingPoolOptions.RingGrowBusy"/>).</summary>
    public required double GrowBusy { get; init; }

    /// <summary>
    /// A ring is taken away only if the others would stay below this share of <see cref="GrowBusy"/>: under CPU
    /// contention each ring thread is a share of the processors, and taking one away costs throughput.
    /// </summary>
    public required double ShrinkMargin { get; init; }

    /// <summary>The active rings are multiplied by this when they grow (saturated, or shedding to the thread pool).</summary>
    public required double GrowFactor { get; init; }

    /// <summary>Completions in a period from which the share handed over to the thread pool is judged.</summary>
    public required long ShedCompletions { get; init; }

    /// <summary>Share of the completions whose continuations were handed over beyond which the rings grow (their inline budget is too small for them).</summary>
    public required double ShedShare { get; init; }

    /// <summary>Weight of the previous value in the moving averages (load, wait share, wait per slice).</summary>
    public required double Smoothing { get; init; }

    /// <summary>Rings taken away per period at most.</summary>
    public required int ShrinkRings { get; init; }

    /// <summary>Share of the gap between the active rings and the target taken away per period, if more than <see cref="ShrinkRings"/> (0: none).</summary>
    public required double ShrinkGapShare { get; init; }

    /// <summary>Wait share from which the processors count as contended (<see cref="RingPoolOptions.RingContendedWait"/>).</summary>
    public required double ContendedWait { get; init; }

    /// <summary>Mean wait per slice, in nanoseconds, from which they count as contended (<see cref="RingPoolOptions.RingContendedSliceWait"/>).</summary>
    public required double ContendedSliceWait { get; init; }

    /// <summary>How long every ring stays active after the last contended period, in <see cref="Stopwatch"/> ticks.</summary>
    public required long ContentionHold { get; init; }

    /// <summary>Busy share from which a ring shared by several flows hands one over (<see cref="RingPoolOptions.RingSpreadBusy"/>; 0: never).</summary>
    public required double SpreadBusy { get; init; }

    /// <summary>Flow switches in a period from which a saturated ring counts as shared by several flows.</summary>
    public required long SpreadSwitches { get; init; }

    /// <summary>Busy share below which an active ring may take a flow.</summary>
    public required double SpreadTargetBusy { get; init; }

    /// <summary>The settings of a pool with these options.</summary>
    public static RegulationSettings From(RingPoolOptions options) => new()
    {
        Rings = options.Rings,
        RingFlows = options.RingFlows,
        GrowBusy = options.RingGrowBusy,
        ContendedWait = options.RingContendedWait,
        ContendedSliceWait = options.RingContendedSliceWait.Ticks * 100.0,
        SpreadBusy = options.RingSpreadBusy,
        ShrinkMargin = Tuning.ShrinkMargin,
        GrowFactor = Tuning.GrowFactor,
        ShedCompletions = Tuning.ShedCompletions,
        ShedShare = Tuning.ShedShare,
        Smoothing = Tuning.Smoothing,
        ShrinkRings = Tuning.ShrinkRings,
        ShrinkGapShare = Tuning.ShrinkGapShare,
        ContentionHold = Tuning.Ticks(Tuning.ContentionHoldMilliseconds),
        SpreadSwitches = Tuning.SpreadSwitches,
        SpreadTargetBusy = Tuning.SpreadTargetBusy,
    };
}

/// <summary>What the rings did during one regulation period: the regulation's input.</summary>
internal ref struct RegulationSample
{
    /// <summary>When the period ended (<see cref="Stopwatch"/> ticks).</summary>
    public long Now;

    /// <summary>The rings outside callers were routed to during the period.</summary>
    public int Active;

    /// <summary>The busy share of each active ring (<see cref="Regulation.BusyShare"/>), indexed by ring.</summary>
    public ReadOnlySpan<double> Shares;

    /// <summary>Linux: the nanoseconds the active ring threads were busy, the sum of their shares times the period.</summary>
    public double BusyNanoseconds;

    /// <summary>Operations in flight or waiting, every service ring, at the end of the period.</summary>
    public long Load;

    /// <summary>Completions in the period, every service ring, and those whose continuations were handed to the thread pool.</summary>
    public long Completions, Shed;

    /// <summary>Linux: nanoseconds the active ring threads waited for a processor in the period, and the times they got one (0: unknown).</summary>
    public long Waited, Slices;

    /// <summary>Inline continuations of another flow than the one before, per active ring, in the period (indexed by ring).</summary>
    public ReadOnlySpan<long> Switches;

    /// <summary>The service rings their resumed code holds now (bit i: ring i): they take no flow.</summary>
    public long Held;
}

/// <summary>
/// Benchmark: told of each regulation the pool publishes, with its sample, its memory after it, and its decisions
/// (the active rings for the next period, contention, and the ring each active ring hands a flow to, or -1). Called on
/// the ring thread that regulated.
/// </summary>
internal interface IRegulationTrace
{
    void Regulated(in RegulationSample sample, in RegulationMemory memory, int next, bool contended, ReadOnlySpan<int> spreadTo);
}

/// <summary>What the regulation keeps from one period to the next: its moving averages, and how long contention lasts.</summary>
internal struct RegulationMemory
{
    public double Load;
    public double WaitShare;
    public double SliceWait; // nanoseconds
    public long ContendedUntil;
}

/// <summary>
/// The decisions of the adaptive rings, as functions of a period's sample: no clock, no ring, no shared state. The pool
/// reads the rings' counters and publishes the result (RingPool.Regulate); the tests feed them synthetic periods.
/// </summary>
internal static class Regulation
{
    /// <summary>
    /// How busy a ring was in a period of <paramref name="window"/> ticks: not waiting for work, or, on Linux, using the
    /// processor while it waits (io_uring submits and completes in the call that sleeps; a direct call waits for the
    /// device in the kernel). <paramref name="cpuNanoseconds"/> is the thread's CPU time in the period, or a negative
    /// value when it is not known.
    /// </summary>
    public static double BusyShare(long idleTicks, long cpuNanoseconds, long window, double nanosecondsPerTick)
    {
        double share = Math.Clamp(1 - (double)idleTicks / window, 0, 1);
        if (cpuNanoseconds >= 0)
            share = Math.Max(share, Math.Clamp(cpuNanoseconds / (window * nanosecondsPerTick), 0, 1));
        return share;
    }

    /// <summary>
    /// The number of active rings for the next period, from <paramref name="previous"/> and a period's sample; the new
    /// memory in <paramref name="next"/>, and whether the processors count as contended.
    /// </summary>
    /// <remarks>
    /// One ring per <see cref="RegulationSettings.RingFlows"/> operations in flight or waiting (a moving average), so
    /// that a ring batches several of them instead of sleeping after each one. More when the active rings are
    /// saturated (busier than <see cref="RegulationSettings.GrowBusy"/> on average) or hand more than
    /// <see cref="RegulationSettings.ShedShare"/> of their callers' continuations over to the thread pool (their inline
    /// budget is too small for them). Every ring while the active ring threads wait for a processor for a good part of
    /// the time they want one, and long each time (other processes, the application's own threads, a CPU quota):
    /// each ring thread is then a share of the processors, and for at least <see cref="RegulationSettings.ContentionHold"/>.
    /// Fewer rings only step by step, and only if the others would stay well below saturation.
    /// <para>Contention needs both a share and a length. Measured on bare metal (32 processors), the share of their
    /// busy time the ring threads waited and their mean wait each time they got a processor: 0.2 to 4 % and 0.01 to
    /// 0.3 µs from 16 to 256 flows and 16 deep flows on an idle machine; 41 % and 34 µs when 256 flows compute 20 µs
    /// after each read (the application fills the processors), 69 % and 8 µs for 256 writers resumed on a thread pool
    /// that keeps 26 processors busy, 2.2 times and 12 µs next to a busy thread pool, 3.4 times and 49 µs next to two
    /// busy loops per processor. The share alone took an idle machine for a contended one once a ring thread works a
    /// few µs each time it wakes (16 flows on 16 rings: 8 % and 0.3 µs): its waits, all short, are a large part of so
    /// little work. It gave every ring to 7 runs of 16 flows in 66 on an idle machine, for up to 5.5 µs of CPU per
    /// read instead of 3.0. Before them, the count of preemptions took ring threads that preempt one another for
    /// microseconds for contention (4 to 11 times per 20 ms with slices of 200 µs on an idle machine).</para>
    /// </remarks>
    public static int Decide(RegulationSettings settings, in RegulationSample sample, in RegulationMemory previous, out RegulationMemory next, out bool contended)
    {
        RegulationMemory last = previous; // the caller may pass the same memory for both
        int active = sample.Active;
        double busy = 0;
        for (int i = 0; i < active; i++)
            busy += sample.Shares[i];
        double mean = busy / active;

        double keep = settings.Smoothing;
        next.Load = last.Load * keep + sample.Load * (1 - keep);
        int target = Math.Clamp((int)Math.Ceiling(next.Load / settings.RingFlows), 1, settings.Rings);
        if (mean > settings.GrowBusy || (sample.Completions >= settings.ShedCompletions && sample.Shed > sample.Completions * settings.ShedShare))
            target = Math.Max(target, Math.Min(settings.Rings, (int)Math.Ceiling(active * settings.GrowFactor)));

        long waited = sample.Waited;
        double waitShare = waited <= 0 ? 0 : waited / Math.Max(sample.BusyNanoseconds, waited);
        next.WaitShare = last.WaitShare * keep + waitShare * (1 - keep);
        next.SliceWait = last.SliceWait * keep + (sample.Slices <= 0 ? 0 : (double)waited / sample.Slices) * (1 - keep);
        bool waits = next.WaitShare >= settings.ContendedWait && next.SliceWait >= settings.ContendedSliceWait;
        next.ContendedUntil = waits ? sample.Now + settings.ContentionHold : last.ContendedUntil;
        contended = sample.Now < next.ContendedUntil;
        if (contended)
            return settings.Rings;
        if (target >= active)
            return target;

        // Fewer rings, only if the others would stay well below saturation
        int step = Math.Max(settings.ShrinkRings, (int)Math.Ceiling((active - target) * settings.ShrinkGapShare));
        int fewer = Math.Max(target, active - step);
        return busy / fewer < settings.GrowBusy * settings.ShrinkMargin ? fewer : active;
    }

    /// <summary>
    /// The flows of saturated rings to move, one per ring and period: <paramref name="spreadTo"/>[i] receives the ring
    /// that active ring i hands a flow to, or -1. A ring busier than <see cref="RegulationSettings.SpreadBusy"/> whose
    /// inline continuations belong to several flows hands one to the idlest active ring that has room (below
    /// <see cref="RegulationSettings.SpreadTargetBusy"/>, not held), each saturated ring to its own, from the idlest.
    /// Never when the processors are contended: a ring that waits for one looks busy, and another ring has no more of
    /// them. Returns the moves.
    /// </summary>
    public static int Spread(RegulationSettings settings, in RegulationSample sample, bool contended, Span<int> spreadTo)
    {
        int active = sample.Active;
        ReadOnlySpan<double> shares = sample.Shares;
        Span<int> idlest = stackalloc int[RingPoolOptions.MaxRings];
        int targets = 0;
        if (settings.SpreadBusy > 0 && !contended)
        {
            for (int i = 0; i < active; i++)
            {
                if (shares[i] >= settings.SpreadTargetBusy || (i < 64 && (sample.Held & (1L << i)) != 0))
                    continue;
                int j = targets++;
                for (; j > 0 && shares[idlest[j - 1]] > shares[i]; j--)
                    idlest[j] = idlest[j - 1];
                idlest[j] = i;
            }
        }

        int moves = 0;
        for (int i = 0; i < active; i++)
        {
            spreadTo[i] = moves < targets && shares[i] >= settings.SpreadBusy && sample.Switches[i] >= settings.SpreadSwitches
                ? idlest[moves++]
                : -1;
        }

        return moves;
    }
}
