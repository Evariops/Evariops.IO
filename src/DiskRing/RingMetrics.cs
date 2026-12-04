using System.Diagnostics.Metrics;

namespace DiskRing;

/// <summary>
/// The counters of every live pool as .NET metrics: the meter <c>DiskRing</c>, one series per pool (tag
/// <c>diskring.pool</c>), read by dotnet-counters, OpenTelemetry or any <see cref="MeterListener"/>. Every instrument is
/// observable: the counters are summed over the rings only when a listener collects them, nothing is recorded on the
/// rings' paths. The names are a contract, documented in docs/guide.md.
/// </summary>
internal static class RingMetrics
{
    public const string MeterName = "DiskRing";
    public const string PoolTag = "diskring.pool";

    private static readonly Meter s_meter = new(MeterName, typeof(RingMetrics).Assembly.GetName().Version?.ToString());

    // The live pools, replaced whole by a CAS when one starts or stops (rare); a collection reads one array.
    private static RingPool[] s_pools = [];
    private static int s_lastId;

    static RingMetrics()
    {
        Counter("diskring.operations", "{operation}", "Operations completed by the rings.", s => s.Operations);
        Gauge("diskring.operations.in_flight", "{operation}", "Operations in the kernel right now.", s => s.InFlight);
        Gauge("diskring.operations.waiting", "{operation}", "Operations waiting for a ring right now: the load beyond what the rings keep in the kernel.", s => s.Waiting);
        Counter("diskring.operations.refused", "{operation}", "Operations refused by RingPoolOptions.QueueLimit.", s => s.RefusedOperations);
        Counter("diskring.continuations.inline", "{continuation}", "Continuations of callers outside the pool that a ring ran itself (no thread hop).", s => s.InlineContinuations);
        Counter("diskring.continuations.handed_over", "{continuation}", "Continuations of such callers that a ring handed to the thread pool instead.", s => s.HandedOverContinuations);
        Counter("diskring.continuations.overruns", "{continuation}", "Inline continuations that held a ring for more than 400 µs: CPU-heavy or blocking code after an await.", s => s.InlineOverruns);
        Counter("diskring.thread_pool.stalls", "{stall}", "Times a ring found that the thread pool started nothing it handed over, and kept its continuations.", s => s.ThreadPoolStalls);
        Counter("diskring.wait_timeouts", "{wait}", "Waits with operations in flight that ended on their one-second safety timeout: should stay at zero.", s => s.WaitTimeouts);
    }

    /// <summary>Adds a pool that has started; returns its number, the value of its <see cref="PoolTag"/>.</summary>
    public static int Register(RingPool pool)
    {
        int id = Interlocked.Increment(ref s_lastId);
        while (true)
        {
            RingPool[] current = Volatile.Read(ref s_pools);
            RingPool[] next = [.. current, pool];
            if (Interlocked.CompareExchange(ref s_pools, next, current) == current)
                return id;
        }
    }

    /// <summary>Removes a pool that is stopping: its series ends.</summary>
    public static void Unregister(RingPool pool)
    {
        while (true)
        {
            RingPool[] current = Volatile.Read(ref s_pools);
            int index = Array.IndexOf(current, pool);
            if (index < 0)
                return;
            RingPool[] next = [.. current.AsSpan(0, index), .. current.AsSpan(index + 1)];
            if (Interlocked.CompareExchange(ref s_pools, next, current) == current)
                return;
        }
    }

    private static void Counter(string name, string unit, string description, Func<RingPoolStatistics, long> value) =>
        s_meter.CreateObservableCounter(name, () => Measure(value), unit, description);

    private static void Gauge(string name, string unit, string description, Func<RingPoolStatistics, long> value) =>
        s_meter.CreateObservableUpDownCounter(name, () => Measure(value), unit, description);

    private static Measurement<long>[] Measure(Func<RingPoolStatistics, long> value)
    {
        RingPool[] pools = Volatile.Read(ref s_pools);
        var measurements = new Measurement<long>[pools.Length];
        for (int i = 0; i < pools.Length; i++)
            measurements[i] = new Measurement<long>(value(pools[i].GetStatistics()), new KeyValuePair<string, object?>(PoolTag, pools[i].Id));
        return measurements;
    }
}
