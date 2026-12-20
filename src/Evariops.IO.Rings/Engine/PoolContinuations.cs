using System.Diagnostics;

namespace Evariops.IO.Rings;

/// <summary>
/// The thread pool's high-priority queue, where .NET itself runs the continuations of its I/O completions:
/// work queued there overtakes ordinary work items, so I/O keeps flowing when the pool is saturated or
/// starved. The entry point is internal to the runtime: without it, the ordinary queue is used.
/// </summary>
internal static class ThreadPoolHighPriority
{
    private static readonly Action<IThreadPoolWorkItem>? s_queue = Find();

    public static bool IsAvailable => s_queue is not null;

    public static void Queue(IThreadPoolWorkItem item)
    {
        if (s_queue is { } queue)
            queue(item);
        else
            ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false);
    }

    private static Action<IThreadPoolWorkItem>? Find()
    {
        try
        {
            return typeof(ThreadPool)
                .GetMethod("UnsafeQueueHighPriorityWorkItemInternal", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static, [typeof(IThreadPoolWorkItem)])
                ?.CreateDelegate<Action<IThreadPoolWorkItem>>();
        }
        catch (Exception)
        {
            return null;
        }
    }
}

/// <summary>
/// Where the continuations that must run on the thread pool go: its high-priority queue, as long as the pool starts
/// them. When a ring finds that it does not any more (every worker blocked by the application: starvation), they are
/// kept here instead, and a drainer, a thread of the library, runs them until the pool is fine again.
/// </summary>
/// <remarks>
/// <para>Why: a starved pool gets a new thread now and then (about one per second). That thread runs the queued
/// continuations, then takes one of the blocking items that starve the pool, for good, the first time its queue of
/// continuations is empty, which happens between any two I/O completions: each new thread serves one round of
/// continuations (measured: 63 reads per second for 64 callers). The awaiters of scans, streams, logs and writers
/// consumed from thread-pool code always resume through the pool, and so does every awaiter when the pool is asked
/// to run them all: without a drainer they stop with the pool. The default mode already keeps the continuations of
/// single operations on its rings when the pool stalls; a drainer does the same without holding a ring.</para>
/// <para>A continuation handed over belongs to whoever takes it first (RingCompletionCore.RunQueued). So a drainer
/// starts by taking what the rings of every pool handed over lately and the thread pool never started (each ring
/// remembers its last ones), and the pool items left behind find nothing when a worker gets to them at last.</para>
/// <para>A drainer leaves when nothing came for 2 ms (the I/O is idle), or when a probe item queued to the pool
/// (every 20 ms once one started late) was started within 1 ms (the pool is fine again). While the last probe waits
/// for a worker, the pool is still starved: the next continuation handed over starts a drainer at once. More drainers come (one
/// per logical processor at most) while rings still see their continuations wait: heavy or blocking continuations
/// then run in parallel. Lock-free: a stack any thread pushes onto, taken whole by a drainer; process-wide, like
/// the thread pool.</para>
/// </remarks>
internal static class PoolContinuations
{
    private static readonly int s_maxDrainers = Environment.ProcessorCount;
    private static readonly long s_lingerTicks = Stopwatch.Frequency / 500;  // 2 ms without a continuation: the I/O is idle
    private static readonly long s_probeTicks = Stopwatch.Frequency / 50;    // after a probe that started late, the next one leaves 20 ms later
    private static readonly long s_promptTicks = Stopwatch.Frequency / 1000; // a probe started within 1 ms: the pool is fine
    private static readonly Probe s_probe = new();

    // The bottom of the stack. A carrier whose link is null is not in the stack; in it, its link is the carrier
    // below, or this one. That is what keeps a carrier from being pushed twice (see Keep).
    private static readonly IPoolCarrier s_bottom = new Bottom();

    private static IPoolCarrier? s_head;                 // kept continuations: pushed by any thread, taken whole by a drainer
    private static int s_drainers;                       // drainers running: above 0, continuations are kept here
    private static long s_probeSent;                     // when the probe was queued (0: none is out)
    private static long s_probeLatency = long.MaxValue;  // how long the last probe waited for a worker (MaxValue: no verdict yet)
    private static long s_nextProbe;                     // not before: the last probe started late

    /// <summary>Continuations taken by drainers so far, and drainers started (diagnostics, tests).</summary>
    internal static long Drained, Captures;

    /// <summary>Whether continuations are kept for a drainer right now.</summary>
    internal static bool IsCaptive => Volatile.Read(ref s_drainers) > 0;

    public static void Queue(IPoolCarrier carrier)
    {
        if (Volatile.Read(ref s_drainers) == 0 && !StillStarved)
        {
            ThreadPoolHighPriority.Queue(carrier);
            return;
        }

        Keep(carrier);

        // Against the last drainer leaving: it lowers the count (a full fence) before it takes what is left, and Keep
        // is a full fence before the count is read: one of the two sees the other. Seen gone, a drainer starts again
        // if the pool is still starved (one that started meanwhile takes it too); otherwise the pool gets it too
        // (whoever comes first runs it).
        if (Volatile.Read(ref s_drainers) == 0)
        {
            if (StillStarved)
                Capture(another: false);
            else
                ThreadPoolHighPriority.Queue(carrier);
        }
    }

    /// <summary>
    /// The last drainer left for want of continuations, and the pool has not started the probe it sent: the pool is
    /// still starved. A ring would take 100 ms to find out again, for each continuation of a flow sparser than a
    /// drainer lingers (a device that answers in 5 ms paid 100 ms per operation): the next one starts a drainer at once.
    /// </summary>
    private static bool StillStarved => Volatile.Read(ref s_probeSent) != 0;

    /// <summary>
    /// Pushes a carrier, unless it is in the stack already. That happens: a carrier kept here may be served by a pool
    /// item left from an earlier hand-over, complete its next operation and be handed over again before a drainer
    /// took the stack. The drainer that reaches it runs whatever it carries then (the hand-over published its
    /// continuation before it came here, and the drainer takes the carrier out before it looks).
    /// </summary>
    private static void Keep(IPoolCarrier carrier)
    {
        if (Interlocked.CompareExchange(ref carrier.NextCaptive, s_bottom, null) is not null)
            return;
        IPoolCarrier? head = Volatile.Read(ref s_head);
        while (true)
        {
            Volatile.Write(ref carrier.NextCaptive, head ?? s_bottom);
            IPoolCarrier? seen = Interlocked.CompareExchange(ref s_head, carrier, head);
            if (ReferenceEquals(seen, head))
                return;
            head = seen;
        }
    }

    /// <summary>
    /// The thread pool does not start what the rings hand over (a ring found it, or a continuation came while it still
    /// does not): a drainer, if there is none (<paramref name="another"/>: one more, if there is room; they do not keep up).
    /// </summary>
    public static void Capture(bool another)
    {
        int drainers = Volatile.Read(ref s_drainers);
        while (drainers < (another ? s_maxDrainers : 1))
        {
            int seen = Interlocked.CompareExchange(ref s_drainers, drainers + 1, drainers);
            if (seen == drainers)
            {
                if (drainers == 0)
                    Volatile.Write(ref s_probeLatency, long.MaxValue); // a new episode: no verdict from an older one
                Interlocked.Increment(ref Captures);
                // The default stack and no ExecutionContext: it runs callers' continuations, as a thread-pool worker does
                new Thread(Drain) { IsBackground = true, Name = "Evariops.IO continuations" }.UnsafeStart();
                return;
            }

            drainers = seen;
        }
    }

    /// <summary>A drainer thread, for as long as the thread pool is starved and continuations come.</summary>
    private static void Drain()
    {
        // What the rings handed to the thread pool before one of them saw that it had stopped (the rings of every pool:
        // the thread pool is the process's): it would wait there for the next thread the pool creates
        foreach (RingPool pool in RingMetrics.LivePools)
        {
            foreach (RingThread ring in pool.AllRings)
            {
                foreach (IPoolCarrier? carrier in ring.RecentlyHandedOver)
                    carrier?.Execute(); // runs it only if it still waits
            }
        }

        long dry = 0; // when it last found nothing (0: it just ran something)
        while (true)
        {
            // Looked at before it is taken: an exchange on an empty stack would pull its line away from the rings
            // that push onto it, on every round of every drainer
            IPoolCarrier? batch = Volatile.Read(ref s_head) is null ? null : Interlocked.Exchange(ref s_head, null);
            if (batch is not null)
            {
                if (Run(batch) >= Backlog)
                    Capture(another: true); // that many waited for one thread: they do not keep up
                dry = 0;
            }

            long now = Stopwatch.GetTimestamp();
            if (batch is null && dry == 0)
                dry = now;
            bool leave = (batch is null && now - dry > s_lingerTicks) || PoolIsFine(now);
            if (leave)
            {
                if (Interlocked.Decrement(ref s_drainers) == 0 && Interlocked.Exchange(ref s_head, null) is { } last)
                    Run(last); // pushed before the count reached 0: nobody else would take them out of the stack
                return;
            }

            if (batch is null)
                Thread.SpinWait(32); // waiting for work (the next completion), not for another thread to release anything
        }
    }

    private const int Backlog = 64;

    /// <summary>Runs a batch, taken newest first, in the order it was handed over. Returns how many it held.</summary>
    private static int Run(IPoolCarrier newest)
    {
        // Reversed in place. Every link stays non-null meanwhile: these carriers are still "in the stack" for Keep.
        IPoolCarrier first = s_bottom;
        int count = 0;
        for (IPoolCarrier carrier = newest; !ReferenceEquals(carrier, s_bottom); count++)
        {
            IPoolCarrier next = carrier.NextCaptive!;
            carrier.NextCaptive = first;
            first = carrier;
            carrier = next;
        }

        Interlocked.Add(ref Drained, count);
        while (!ReferenceEquals(first, s_bottom))
        {
            IPoolCarrier next = first.NextCaptive!;
            Volatile.Write(ref first.NextCaptive, null); // out of the stack, then looked at: a hand-over from now on pushes it again
            first.Execute();
            first = next;
        }

        return count;
    }

    private sealed class Bottom : IPoolCarrier
    {
        private IPoolCarrier? _next;

        public ref IPoolCarrier? NextCaptive => ref _next;

        public void Execute()
        {
        }
    }

    /// <summary>
    /// The verdict of the last probe, and a new probe when it is time. A probe is a work item queued like a
    /// continuation: started at once, a worker was free (the pool is fine, and a drainer started for nothing leaves
    /// within a fraction of a millisecond); still waiting, or started late, there was none. Looked at on every round
    /// of a drainer: two reads.
    /// </summary>
    private static bool PoolIsFine(long now)
    {
        if (Volatile.Read(ref s_probeSent) != 0)
            return false; // the last probe still waits for a worker
        long latency = Volatile.Read(ref s_probeLatency);
        if (latency < s_promptTicks)
            return true;
        if (latency != long.MaxValue && now < Volatile.Read(ref s_nextProbe))
            return false; // the last one started late: the next one leaves a little later
        Volatile.Write(ref s_nextProbe, now + s_probeTicks);
        if (Interlocked.CompareExchange(ref s_probeSent, now, 0) == 0)
            ThreadPoolHighPriority.Queue(s_probe);
        return false;
    }

    private sealed class Probe : IThreadPoolWorkItem
    {
        public void Execute()
        {
            long sent = Volatile.Read(ref s_probeSent);
            if (sent == 0)
                return;
            Volatile.Write(ref s_probeLatency, Stopwatch.GetTimestamp() - sent);
            Volatile.Write(ref s_probeSent, 0);
        }
    }
}
