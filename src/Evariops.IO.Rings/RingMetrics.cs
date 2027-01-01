using System.Diagnostics.Metrics;

namespace Evariops.IO.Rings;

/// <summary>
/// The counters of every live pool as .NET metrics: the meter <c>Evariops.IO.Rings</c>, one series per pool (tag
/// <c>evariops.io.rings.pool</c>), read by dotnet-counters, OpenTelemetry or any <see cref="MeterListener"/>. Every instrument is
/// observable: the counters are summed over the rings only when a listener collects them, nothing is recorded on the
/// rings' paths. The names are a contract, documented in docs/rings/guide.md.
/// </summary>
internal static class RingMetrics
{
    public const string MeterName = "Evariops.IO.Rings";
    public const string PoolTag = "evariops.io.rings.pool";

    private static readonly Meter s_meter = new(MeterName, typeof(RingMetrics).Assembly.GetName().Version?.ToString());

    // The live pools, replaced whole by a CAS when one starts or stops (rare); a collection reads one array, and so does
    // a drainer that takes back what their rings handed to a starved thread pool (PoolContinuations).
    private static RingPool[] s_pools = [];
    private static int s_lastId;

    static RingMetrics()
    {
        // Each instrument sums its own counter over the rings, rather than taking a snapshot of all of them
        Counter("evariops.io.rings.operations", "{operation}", "Operations completed by the rings.", r => Volatile.Read(ref r.Completions));
        Gauge("evariops.io.rings.operations.in_flight", "{operation}", "Operations in the kernel right now.", r => r.InFlight);
        Gauge("evariops.io.rings.operations.waiting", "{operation}", "Operations waiting for a ring right now: the load beyond what the rings keep in the kernel.", r => r.Waiting);
        Counter("evariops.io.rings.operations.refused", "{operation}", "Operations refused by RingPoolOptions.QueueLimit.", r => r.Refused);
        // Ordinary code (ResumeMode.Ring and ResumeMode.ThreadPool): where its continuations ran, and the rings it held
        Counter("evariops.io.rings.ordinary_code.inline", "{continuation}", "Continuations of ordinary code that a ring ran itself, without a thread hop (ResumeMode.Ring).", r => Volatile.Read(ref r.Inlined));
        Counter("evariops.io.rings.ordinary_code.handed_over", "{continuation}", "Continuations of ordinary code that a ring handed to the thread pool: every one with ResumeMode.ThreadPool, long or blocking code with ResumeMode.Ring.", r => r.HandedOver);
        Counter("evariops.io.rings.ordinary_code.overruns", "{continuation}", "Continuations of ordinary code that held a ring for more than 400 µs: CPU-heavy or blocking code after an await (ResumeMode.Ring).", r => Volatile.Read(ref r.InlineOverruns));
        Counter("evariops.io.rings.ordinary_code.overrun_time", "ms", "The time those continuations held their ring.", r => Milliseconds(Volatile.Read(ref r.OverrunTicks)));
        PoolGauge("evariops.io.rings.ordinary_code.held_rings", "{ring}", "Rings that the ordinary code they resumed holds right now, for more than 25 ms: new operations go to the other rings.", p => p.HeldServiceRings);
        Counter("evariops.io.rings.ordinary_code.debts", "{continuation}", "Continuations of ordinary code longer than the inline budget on a ring with many operations waiting: inlining paused on that ring for 100 times their excess (ResumeMode.Ring).", r => Volatile.Read(ref r.InlineDebts));
        Counter("evariops.io.rings.ordinary_code.faulty_handed_over", "{continuation}", "Continuations handed to the thread pool because their async method held a ring for 25 ms or more not long ago (ResumeMode.Ring).", r => Volatile.Read(ref r.FaultyHandOffs));
        Counter("evariops.io.rings.thread_pool.stalls", "{stall}", "Times a ring found that the thread pool started nothing it handed over, and kept its continuations.", r => Volatile.Read(ref r.PoolStalls));
        Counter("evariops.io.rings.wait_timeouts", "{wait}", "Sleeps of a ring that lasted their whole second, and after which there was something to do: a wake-up was lost. Should stay at zero, but for one in twenty thousand.", r => r.WaitTimeouts);

        // The routing of ordinary callers (Linux, adaptive rings): the regulation's decisions, so that a service sees whether
        // a threshold fires on its machine (rings that come and go, contention on a quiet machine). Windows: every ring
        // active, the others stay at zero.
        PoolGauge("evariops.io.rings.routing.active_rings", "{ring}", "Rings that callers outside the pool are routed to right now: fewer than the pool's rings under light load (Linux).", p => p.ActiveRings);
        PoolCounter("evariops.io.rings.routing.active_ring_changes", "{change}", "Times the count of active rings changed (every 20 ms at most).", p => Volatile.Read(ref p.ActiveRingChanges));
        PoolGauge("evariops.io.rings.routing.contended", "{state}", "1 while the regulation finds the processors contended (the ring threads wait for one, long and often): every ring is active then; 0 otherwise.", p => p.Contended ? 1 : 0);
        PoolCounter("evariops.io.rings.routing.flows_moved", "{flow}", "Flows of ordinary code that a saturated ring sent to an idle ring (Linux).", p => Volatile.Read(ref p.FlowMoves));

        // What the rings ask of the kernel: operations per submission is operations.submitted / submissions
        Counter("evariops.io.rings.submissions", "{submission}", "System calls that handed operations to the kernel (on worker threads, when io_uring is unavailable: one per operation).", r => r.KernelSubmissions);
        Counter("evariops.io.rings.operations.submitted", "{operation}", "Operations handed to the kernel by those submissions (direct calls are not among them).", r => r.SubmittedOperations);
        Counter("evariops.io.rings.kernel_calls", "{call}", "System calls the rings made to submit operations or to wait for them.", r => r.KernelCalls);
        Counter("evariops.io.rings.wakeups", "{wakeup}", "Wake-ups other threads sent to a sleeping ring (a system call each).", r => r.WakesSent);
        Counter("evariops.io.rings.sleeps", "{sleep}", "Times a ring thread went to sleep with nothing to do.", r => Volatile.Read(ref r.Sleeps));
        Counter("evariops.io.rings.posted", "{item}", "Work items the rings took from their inboxes: work another thread handed to a ring (or a ring posted to itself), each one a hand-off of its state between processors.", r => Volatile.Read(ref r.Posted));

        // Native memory, to account for a process's working set beside the GC heap
        PoolGauge("evariops.io.rings.memory.allocated", "By", "Native memory of the pool: its rings' buffers (the leases' slab), its scans' windows, its writers' buffers.", p => p.NativeBytes);
        Gauge("evariops.io.rings.memory.registered", "By", "Memory the pool's rings have registered with the kernel now (pinned once instead of for each operation): their slabs, and RingMemory blocks counted once per ring.", r => r.RegisteredBytes);
        Counter("evariops.io.rings.memory.registrations_refused", "{registration}", "Registrations of memory the kernel refused (locked-memory limit, no place left, a block over 1 GiB): operations on that memory still work, at a higher cost each. The event MemoryRegistrationRefused says why.", r => r.RegistrationsRefused);
        s_meter.CreateObservableUpDownCounter("evariops.io.rings.memory.ring_memory", () => RingMemory.LiveBytes, "By",
            "Bytes of the RingMemory blocks allocated and not disposed, in the process: they belong to no pool.");

        // Files: what a file costs the pool beyond its own handle
        PoolGauge("evariops.io.rings.files.handles", "{handle}", "Handles the rings opened for the pool's files beyond each file's own (Windows: a file object per ring for a file used a lot, 256 operations within 10 ms, and one or two per ring that makes direct calls on it), open now.", p => p.FileHandles);
        Gauge("evariops.io.rings.files.registered", "{file}", "Files registered in the rings' tables now (Linux: each ring registers a file used a lot, 256 operations within 10 ms, 1,024 at most), counted once per ring.", r => r.RegisteredFiles);
        Counter("evariops.io.rings.files.registrations_refused", "{file}", "Files a ring could not register, every place of its table taken: their operations name their descriptor, as before, without the gain.", r => r.FileRegistrationsRefused);

        // Direct calls: a single operation run as a synchronous system call by the ring's thread, instead of a round trip
        // through the I/O ring. A write through made so lasts as long as the drive makes it.
        var directSeries = new List<(KeyValuePair<string, object?>[] Tags, int Index)>();
        for (int kind = 0; kind < RingThread.DirectKindNames.Length; kind++)
            directSeries.Add(([new("evariops.io.rings.direct_call.kind", RingThread.DirectKindNames[kind])], kind));

        TaggedCounter("evariops.io.rings.direct_calls", "{call}", "Single operations a ring ran as a synchronous system call instead of through the I/O ring, by kind (read, write, write_through, flush).",
            directSeries, (r, i) => Volatile.Read(ref r.DirectCalls[i]));
        TaggedCounter("evariops.io.rings.direct_calls.time", "ms", "The time those calls took, by kind: the ring's thread waited for the device meanwhile.",
            directSeries, (r, i) => Milliseconds(Volatile.Read(ref r.DirectTicks[i])));

        // The network (Evariops.IO.Rings.Network, and Kestrel on it)
        var kinds = new List<(KeyValuePair<string, object?>[] Tags, int Index)>();
        var ends = new List<(KeyValuePair<string, object?>[] Tags, int Index)>();
        for (int kind = 0; kind < RingThread.ConnectionKinds.Length; kind++)
        {
            KeyValuePair<string, object?> ofKind = new("evariops.io.rings.connection.kind", RingThread.ConnectionKinds[kind]);
            kinds.Add(([ofKind], kind));
            for (int end = 0; end < RingThread.ConnectionEnds.Length; end++)
                ends.Add(([ofKind, new("evariops.io.rings.connection.end", RingThread.ConnectionEnds[end])], kind * RingThread.ConnectionEnds.Length + end));
        }

        s_meter.CreateObservableUpDownCounter("evariops.io.rings.connections", () => MeasureTagged(kinds, static (r, kind) => ConnectionsOf(r, kind)), "{connection}",
            "TCP connections that live on the rings now, by kind: accepted by a server, or made by RingHttpHandler.");
        TaggedCounter("evariops.io.rings.connections.ended", "{connection}", "Connections that ended, by kind and by how: closed in order, reset by the peer, cut from this side (aborted, given up, a client that takes nothing any more), or lost: the peer's machine, or its network, answers no more.",
            ends, (r, i) => Volatile.Read(ref r.ConnectionsEnded[i]));
        Counter("evariops.io.rings.accept_failures", "{failure}", "Times that no connection was accepted, for want of descriptors or of memory. It is tried again every 100 ms, and the connections wait in the kernel: a count of the tries, and not of connections.", r => Volatile.Read(ref r.AcceptFailures));
        Counter("evariops.io.rings.datagrams.received", "{datagram}", "UDP datagrams given to their receiver.", r => Volatile.Read(ref r.DatagramsReceived));
        TaggedCounter("evariops.io.rings.datagrams.lost", "{datagram}", "UDP datagrams lost on this machine: received by the kernel and dropped, for their receiver did not follow (looked at once a second), or refused by the kernel as they were sent.",
            [([new("evariops.io.rings.direction", "receive")], 0), ([new("evariops.io.rings.direction", "send")], 1)], static (r, i) => i == 0 ? Volatile.Read(ref r.DatagramsNotTaken) : Volatile.Read(ref r.DatagramsNotSent));

        // Ring code (RingPool.Run): the rings its pieces held
        Counter("evariops.io.rings.ring_code.holds", "{hold}", "Pieces of ring code (started with RingPool.Run) that held their ring for more than 400 µs: blocking or CPU-heavy code.", r => Volatile.Read(ref r.Holds));
        Counter("evariops.io.rings.ring_code.held_time", "ms", "The time ring code held its ring, in pieces of more than 400 µs.", r => Milliseconds(Volatile.Read(ref r.HeldTicks)));
        PoolGauge("evariops.io.rings.ring_code.held_rings", "{ring}", "Code rings that their code holds right now, for more than 400 µs: new code goes to the other code rings.", p => p.HeldCodeRings);
    }

    /// <summary>Multiplied first, the ticks of 106 days (Linux: nanoseconds) no longer fit, and the counter went down.</summary>
    internal static long Milliseconds(long ticks) =>
        ticks / System.Diagnostics.Stopwatch.Frequency * 1000 + ticks % System.Diagnostics.Stopwatch.Frequency * 1000 / System.Diagnostics.Stopwatch.Frequency;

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

    /// <summary>The pools started and not disposed yet.</summary>
    public static RingPool[] LivePools => Volatile.Read(ref s_pools);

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

    private static void Counter(string name, string unit, string description, Func<RingThread, long> value) =>
        s_meter.CreateObservableCounter(name, () => Measure(value), unit, description);

    private static void Gauge(string name, string unit, string description, Func<RingThread, long> value) =>
        s_meter.CreateObservableUpDownCounter(name, () => Measure(value), unit, description);

    private static void PoolGauge(string name, string unit, string description, Func<RingPool, long> value) =>
        s_meter.CreateObservableUpDownCounter(name, () => MeasurePools(value), unit, description);

    private static void PoolCounter(string name, string unit, string description, Func<RingPool, long> value) =>
        s_meter.CreateObservableCounter(name, () => MeasurePools(value), unit, description);

    private static Measurement<long>[] MeasurePools(Func<RingPool, long> value)
    {
        RingPool[] pools = Volatile.Read(ref s_pools);
        var measurements = new Measurement<long>[pools.Length];
        for (int i = 0; i < pools.Length; i++)
            measurements[i] = new Measurement<long>(value(pools[i]), new KeyValuePair<string, object?>(PoolTag, pools[i].Id));
        return measurements;
    }

    /// <summary>A counter with one series per pool and per entry of <paramref name="series"/> (its tags, and the index its value reads).</summary>
    private static void TaggedCounter(string name, string unit, string description, List<(KeyValuePair<string, object?>[] Tags, int Index)> series, Func<RingThread, int, long> value) =>
        s_meter.CreateObservableCounter(name, () => MeasureTagged(series, value), unit, description);

    private static Measurement<long>[] MeasureTagged(List<(KeyValuePair<string, object?>[] Tags, int Index)> series, Func<RingThread, int, long> value)
    {
        RingPool[] pools = Volatile.Read(ref s_pools);
        var measurements = new Measurement<long>[pools.Length * series.Count];
        int m = 0;
        foreach (RingPool pool in pools)
        {
            foreach ((KeyValuePair<string, object?>[] tags, int index) in series)
            {
                long sum = 0;
                foreach (RingThread ring in pool.AllRings)
                    sum += value(ring, index);
                measurements[m++] = new Measurement<long>(sum, [new KeyValuePair<string, object?>(PoolTag, pool.Id), .. tags]);
            }
        }

        return measurements;
    }

    /// <summary>What a ring adds to the connections of its pool: below zero for one where more end than begin.</summary>
    private static long ConnectionsOf(RingThread ring, int kind)
    {
        long count = Volatile.Read(ref ring.ConnectionsBegun[kind]);
        for (int end = 0; end < RingThread.ConnectionEnds.Length; end++)
            count -= Volatile.Read(ref ring.ConnectionsEnded[kind * RingThread.ConnectionEnds.Length + end]);
        return count;
    }

    private static Measurement<long>[] Measure(Func<RingThread, long> value)
    {
        RingPool[] pools = Volatile.Read(ref s_pools);
        var measurements = new Measurement<long>[pools.Length];
        for (int i = 0; i < pools.Length; i++)
        {
            long sum = 0;
            foreach (RingThread ring in pools[i].AllRings)
                sum += value(ring);
            measurements[i] = new Measurement<long>(sum, new KeyValuePair<string, object?>(PoolTag, pools[i].Id));
        }

        return measurements;
    }
}
