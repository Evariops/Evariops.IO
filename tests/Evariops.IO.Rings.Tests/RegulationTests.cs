using System.Diagnostics;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// The decisions of the adaptive rings (Regulation), fed synthetic periods: what they do does not depend on the machine
/// that runs the suite. The measured points they cite are in docs/rings/design.md ("Every mechanism, and why it is there").
/// </summary>
public sealed class RegulationTests
{
    private static readonly RegulationSettings Defaults = RegulationSettings.From(new RingPoolOptions { Rings = 32, RingFlows = 8 }.Validated()); // the rules, whatever number of flows a ring is to have
    private static readonly long Period = Stopwatch.Frequency / 50;
    private const double PeriodNanoseconds = 20e6;

    /// <summary>A regulation in progress: its memory and its clock, one period per call.</summary>
    private sealed class Loop(RegulationSettings settings, int active, double load = 0)
    {
        public RegulationMemory Memory = new() { Load = load };
        public long Now = 1_000 * Stopwatch.Frequency;
        public int Active = active;
        public bool Contended;

        /// <summary>
        /// One period: each active ring <paramref name="share"/> busy, and waiting <paramref name="waitedPerRing"/>
        /// nanoseconds for a processor over <paramref name="slicesPerRing"/> slices. Returns the active rings after it.
        /// </summary>
        public int Step(double share, long load, long waitedPerRing = 0, long slicesPerRing = 0, long completions = 0, long shed = 0)
        {
            Now += Period;
            double[] shares = Enumerable.Repeat(share, Active).ToArray();
            var sample = new RegulationSample
            {
                Now = Now,
                Active = Active,
                Shares = shares,
                BusyNanoseconds = share * Active * PeriodNanoseconds,
                Load = load,
                Completions = completions,
                Shed = shed,
                Waited = waitedPerRing * Active,
                Slices = slicesPerRing * Active,
                Switches = new long[Active],
            };
            Active = Regulation.Decide(settings, sample, Memory, out Memory, out Contended);
            return Active;
        }
    }

    // ---- How many rings ----------------------------------------------------------------------------

    [Fact]
    public void Sixteen_callers_have_eight_rings()
    {
        var loop = new Loop(RegulationSettings.From(new RingPoolOptions { Rings = 32 }.Validated()), active: 1);
        for (int period = 0; period < 40; period++)
            loop.Step(share: 0.2, load: 16);
        Assert.Equal(8, loop.Active);
    }

    [Fact]
    public void Light_load_settles_on_one_ring_per_eight_operations_one_ring_fewer_per_period()
    {
        var loop = new Loop(Defaults, active: 32);
        for (int period = 0; period < 60; period++)
        {
            int before = loop.Active;
            int after = loop.Step(share: 0.05, load: 16);
            Assert.InRange(before - after, 0, 1);
        }

        Assert.Equal(2, loop.Active); // 16 operations, 8 per ring
        Assert.False(loop.Contended);
    }

    [Fact]
    public void Saturated_rings_double()
    {
        Assert.Equal(4, new Loop(Defaults, active: 2, load: 16).Step(share: Defaults.GrowBusy + 0.1, load: 16));
        Assert.Equal(2, new Loop(Defaults, active: 2, load: 16).Step(share: Defaults.GrowBusy, load: 16)); // at the threshold: not above it
        Assert.Equal(32, new Loop(Defaults, active: 20, load: 16).Step(share: 0.9, load: 16)); // never beyond the pool
    }

    [Fact]
    public void Rings_that_hand_continuations_over_double()
    {
        // More than an eighth of the completions handed over to the thread pool: the inline budget is too small for them
        Assert.Equal(4, new Loop(Defaults, active: 2, load: 16).Step(share: 0.3, load: 16, completions: 1000, shed: 126));
        Assert.Equal(2, new Loop(Defaults, active: 2, load: 16).Step(share: 0.3, load: 16, completions: 1000, shed: 125));
        Assert.Equal(2, new Loop(Defaults, active: 2, load: 16).Step(share: 0.3, load: 16, completions: 63, shed: 63)); // too few to judge
    }

    [Fact]
    public void A_ring_is_taken_away_only_if_the_others_stay_well_below_saturation()
    {
        // Four rings 35 % busy would be three at 47 %, above 80 % of the 50 % that grows them: kept
        Assert.Equal(4, new Loop(Defaults, active: 4, load: 8).Step(share: 0.35, load: 8));
        Assert.Equal(3, new Loop(Defaults, active: 4, load: 8).Step(share: 0.29, load: 8));
    }

    [Fact]
    public void The_load_is_a_moving_average()
    {
        // One period of 256 operations after a quiet time is a quarter of it: 8 rings, not 32
        var loop = new Loop(Defaults, active: 1);
        Assert.Equal(8, loop.Step(share: 0.1, load: 256));
        Assert.Equal(14, loop.Step(share: 0.1, load: 256)); // 112 operations
    }

    // ---- Contention ---------------------------------------------------------------------------------

    /// <summary>
    /// Every ring while the processors are contended, for a second after the last contended period. A period of
    /// <paramref name="share"/> busy rings that waited <paramref name="waitShare"/> of it and <paramref name="sliceWaitMicroseconds"/>
    /// each time they got a processor, repeated until the moving averages settle.
    /// </summary>
    private static Loop Settle(double share, double waitShare, double sliceWaitMicroseconds, int active = 16, int periods = 40)
    {
        var loop = new Loop(Defaults, active, load: 8 * active);
        long busy = (long)(share * PeriodNanoseconds);
        long waited = (long)(waitShare * busy);
        long slices = sliceWaitMicroseconds <= 0 ? 0 : (long)Math.Max(1, waited / (sliceWaitMicroseconds * 1000));
        for (int period = 0; period < periods; period++)
            loop.Step(share, load: 8 * active, waitedPerRing: waited, slicesPerRing: slices);
        return loop;
    }

    [Theory]
    [InlineData(0.30, 0.41, 34)]  // 256 flows compute 20 µs after each read: the application fills the processors
    [InlineData(0.50, 0.69, 8)]   // 256 writers resumed on a thread pool that keeps 26 processors busy
    [InlineData(0.30, 2.2, 12)]   // next to a busy thread pool (the ring threads waited 2.2 times their busy time)
    [InlineData(0.20, 3.4, 49)]   // next to two busy loops per processor
    public void Measured_contention_gives_every_ring(double share, double waitShare, double sliceWaitMicroseconds)
    {
        Loop loop = Settle(share, waitShare, sliceWaitMicroseconds);
        Assert.True(loop.Contended);
        Assert.Equal(32, loop.Active);
    }

    [Theory]
    [InlineData(0.30, 0.002, 0.01)] // 256 flows, idle machine
    [InlineData(0.10, 0.04, 0.3)]   // 16 flows, idle machine
    [InlineData(0.02, 0.08, 0.3)]   // 16 flows on 16 rings: a few µs of work per wake-up, every wait short
    public void Measured_idle_machines_are_not_contended(double share, double waitShare, double sliceWaitMicroseconds)
    {
        Assert.False(Settle(share, waitShare, sliceWaitMicroseconds).Contended);
    }

    /// <summary>
    /// The defect fixed by 385f051: a ring thread that works a few µs each time it wakes waits, on an idle machine, for a
    /// share of that little work as large as under contention (16 flows on 16 rings: 8 %, up to 10 % and more), but
    /// each wait is short (0.3 µs). The share alone gave every ring to 7 runs of 16 flows in 66, for up to 5.5 µs of
    /// CPU per read instead of 3.0. It takes long waits too.
    /// </summary>
    [Fact]
    public void A_large_share_of_short_waits_is_not_contention()
    {
        Loop loop = Settle(share: 0.02, waitShare: 0.15, sliceWaitMicroseconds: 0.3);
        Assert.False(loop.Contended);
        Assert.Equal(16, loop.Active); // what its load wants, not every ring
    }

    /// <summary>
    /// The defect fixed by 0d7fdfa: with slices of 200 µs (RingSlice), ring threads preempt one another for
    /// microseconds on an idle machine, 4 to 11 times per 20 ms, and the count of preemptions it used kept every ring
    /// active (2 per ring and period was its threshold). Eleven preemptions of a microsecond each, next to the wake-ups
    /// of a ring that works a third of the time, are neither a share nor a length of wait.
    /// </summary>
    [Fact]
    public void Ring_threads_that_preempt_one_another_briefly_are_not_contention()
    {
        long busy = (long)(0.3 * PeriodNanoseconds);
        var loop = new Loop(Defaults, active: 16, load: 16);
        for (int period = 0; period < 40; period++)
            loop.Step(share: 0.3, load: 16, waitedPerRing: 11 * 1000, slicesPerRing: 11 + 50);
        Assert.True(11 * 1000 < busy / 100); // well under 1 % of the busy time
        Assert.False(loop.Contended);
    }

    [Fact]
    public void Contention_lasts_a_second_after_the_moving_averages_fall_below_the_thresholds()
    {
        Loop loop = Settle(share: 0.5, waitShare: 0.5, sliceWaitMicroseconds: 50, periods: 4);
        Assert.True(loop.Contended);

        // The waits stop: the moving averages decay for a few periods, then every ring stays a second more
        long until = loop.Memory.ContendedUntil;
        int periods = 0;
        while (loop.Contended && periods++ < 200)
        {
            loop.Step(share: 0.05, load: 16);
            if (loop.Memory.ContendedUntil != until)
            {
                until = loop.Memory.ContendedUntil;
                Assert.Equal(loop.Now + Stopwatch.Frequency, until); // still above both thresholds: a second from now
            }

            Assert.Equal(loop.Now < until, loop.Contended);
            Assert.Equal(loop.Contended ? 32 : 31, loop.Active); // then one ring fewer per period
        }

        Assert.False(loop.Contended);
        Assert.InRange(periods, 50, 70);
    }

    // ---- Sharing the flows of a crowded ring -------------------------------------------------------------

    private static (int[] Operations, int[][] Room) Spread(double[] shares, long[] loads, long[]? switches = null, bool contended = false, long held = 0, RegulationSettings? settings = null)
    {
        int active = shares.Length;
        var sample = new RegulationSample { Active = active, Shares = shares, Loads = loads, Switches = switches ?? [.. loads.Select(static l => l > 1 ? 1000L : 0)], Held = held };
        int[] operations = new int[active];
        long[] room = new long[active];
        int crowded = Regulation.Spread(settings ?? Defaults, sample, contended, operations, room);
        Assert.Equal(operations.Count(static n => n > 0), crowded);
        Assert.All(operations.Zip(room), static r => Assert.Equal(r.First > 0, r.Second != 0));
        return (operations, [.. room.Select(r => Enumerable.Range(0, active).Where(i => (r & (1L << i)) != 0).ToArray())]);
    }

    [Fact]
    public void A_busy_ring_sends_half_of_what_it_has_above_the_mean_to_those_that_have_time()
    {
        (int[] operations, int[][] room) = Spread([0.95, 0.3, 0.1, 0.49], [100, 4, 4, 4], switches: [1000, 0, 0, 0]);
        Assert.Equal([36, 0, 0, 0], operations); // (100 - 28) / 2
        Assert.Equal([1, 2, 3], room[0]);
        Assert.Equal([1, 2], Spread([0.95, 0.3, 0.1, 0.49], [14, 10, 10, 10]).Room[0]); // as many as the others, or about: to those that have time
    }

    /// <summary>What waits in the kernel takes no time of the ring: 256 writers of durable blocks left it idle 97 % of the time, and sixteen threads of the kernel wrote for 160 of them.</summary>
    [Fact]
    public void A_ring_that_has_far_more_operations_than_the_others_sends_some_however_idle_it_is()
    {
        (int[] operations, int[][] room) = Spread([0.03, 0.01, 0.01, 0.01], [160, 30, 34, 32]);
        Assert.Equal([48, 0, 0, 0], operations); // (160 - 64) / 2
        Assert.Equal([1, 2, 3], room[0]);
        Assert.Equal([0, 0], Spread([0.03, 0.01], [8, 0]).Operations);   // as many as a ring is to have
        Assert.Equal([0, 0], Spread([0.03, 0.01], [30, 20]).Operations); // not twice the mean
    }

    /// <summary>A flow stays where it resumed: a ring that the pool adds because those there are have no time left is of use only once some are sent to it, and a ring that is not busy enough for that sends none.</summary>
    [Fact]
    public void A_ring_is_busy_enough_to_send_flows_as_soon_as_the_pool_adds_rings_for_it()
    {
        Assert.Equal(Defaults.GrowBusy, Defaults.SpreadBusy);
        Assert.Equal([2, 0], Spread([Defaults.GrowBusy + 0.01, 0], [8, 0]).Operations);
        Assert.Equal([0, 0], Spread([Defaults.GrowBusy - 0.01, 0], [8, 0]).Operations);
    }

    [Fact]
    public void A_ring_that_is_busy_with_what_its_flows_compute_sends_one()
    {
        (int[] operations, int[][] room) = Spread([0.95, 0.92, 0.1], [2, 2, 2]);
        Assert.Equal([1, 1, 0], operations);
        Assert.Equal([2], room[0]);
        Assert.Equal([2], room[1]);
    }

    [Fact]
    public void A_ring_sends_nothing_unless_several_flows_crowd_it_while_another_has_room()
    {
        Assert.Equal([0, 0], Spread([0.95, 0.1], [32, 0], switches: [0, 0]).Operations);        // one flow
        Assert.Equal([0, 0], Spread([0.95, 0.5], [40, 24]).Operations);                         // no ring under half busy
        Assert.Equal([0, 0], Spread([0.95, 0.1], [12, 8], contended: true).Operations);         // it waits for a processor, and another ring has no more of them
        Assert.Equal([0, 0], Spread([0.95, 0.1], [100, 0], settings: Defaults with { SpreadBusy = 0 }).Operations);
        Assert.Equal([1], Spread([0.95, 0.3, 0.1], [100, 0, 0], held: 1 << 2).Room[0]);         // a held ring takes no flow
    }

    /// <summary>As many flows begin, they fill the processors: nothing was shared then, nor for a second after that, and one ring had sixteen times what the others had.</summary>
    [Fact]
    public void A_ring_that_has_far_more_operations_sends_some_when_the_processors_are_contended_too()
    {
        (int[] operations, int[][] room) = Spread([0.3, 0.3, 0.3, 0.3], [35_000, 2_000, 2_000, 2_000], contended: true);
        Assert.Equal([12_375, 0, 0, 0], operations);
        Assert.Equal([1, 2, 3], room[0]);
    }

    /// <summary>A pool of few rings may have no time left on any: those that began on one of them had a sixth of what the others had.</summary>
    [Fact]
    public void When_no_ring_has_time_left_they_share_the_flows_all_the_same()
    {
        (int[] operations, int[][] room) = Spread([1, 1, 1, 1], [98, 10, 10, 10]);
        Assert.Equal([33, 0, 0, 0], operations);
        Assert.Equal([1, 2, 3], room[0]);
        Assert.Equal(0, Spread([0.3, 1, 1, 1], [98, 10, 10, 10]).Operations[0]); // not to rings that are busier than it, with what their flows compute
    }

    /// <summary>Nothing goes back and forth: a flow does not go to a ring that it would make the busier of the two.</summary>
    [Fact]
    public void Two_rings_that_have_about_as_much_to_do_send_each_other_nothing()
    {
        Assert.Equal([0, 0], Spread([0.7, 0.4], [10, 6]).Operations);
        Assert.Equal([0, 0], Spread([0.4, 0.7], [6, 10]).Operations);
    }

    /// <summary>However many begin on one ring, they are shared in a few periods, and not in one for each.</summary>
    [Theory]
    [InlineData(16, 2)]
    [InlineData(256, 32)]
    [InlineData(4096, 32)]
    public void What_begins_on_one_ring_is_shared_in_a_few_periods(int flows, int rings)
    {
        long[] loads = new long[rings];
        loads[0] = flows;
        int periods = 0;
        for (; loads[0] > 1.5 * flows / rings + 1 && periods < 100; periods++)
        {
            (int[] operations, int[][] room) = Spread([.. loads.Select(l => Math.Min(1, (double)l / flows * rings / 3))], loads);
            for (int i = 0; i < rings; i++)
            {
                for (int k = 0; k < operations[i]; k++)
                {
                    loads[i]--;
                    loads[room[i][k % room[i].Length]]++;
                }
            }
        }

        Assert.InRange(periods, 1, 8);
        Assert.Equal(flows, loads.Sum());
        Assert.InRange(loads.Max(), 1, 2 * flows / rings + 1);
    }

    // ---- How busy a ring was -----------------------------------------------------------------------------

    [Fact]
    public void A_ring_is_busy_when_it_does_not_wait_or_when_its_thread_uses_the_processor()
    {
        double nanosecondsPerTick = 1e9 / Stopwatch.Frequency;
        long window = Period;
        Assert.Equal(0.25, Regulation.BusyShare(window * 3 / 4, -1, window, nanosecondsPerTick), 3);
        Assert.Equal(0.5, Regulation.BusyShare(window * 3 / 4, 10_000_000, window, nanosecondsPerTick), 3); // io_uring works in the call that sleeps
        Assert.Equal(0.25, Regulation.BusyShare(window * 3 / 4, 1_000_000, window, nanosecondsPerTick), 3);
        Assert.Equal(1, Regulation.BusyShare(0, 40_000_000, window, nanosecondsPerTick));
        Assert.Equal(0, Regulation.BusyShare(window * 2, -1, window, nanosecondsPerTick));
    }
}
