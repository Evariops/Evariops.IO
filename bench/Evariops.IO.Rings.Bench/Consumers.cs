using System.Diagnostics;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

internal static partial class Quick
{
    /// <summary>What a consumer does with the thread it resumes on, after each read.</summary>
    private enum Hold
    {
        /// <summary>A good consumer: it looks at the block and reads the next one.</summary>
        Nothing,

        /// <summary>It computes (a decode, a hash).</summary>
        Computes,

        /// <summary>It sleeps (Thread.Sleep: a wait in the kernel that no managed hook sees).</summary>
        Sleeps,

        /// <summary>It waits on a managed primitive (an event).</summary>
        Waits,

        /// <summary>It makes synchronous system calls (reads of a file through .NET's synchronous API).</summary>
        ReadsSynchronously,

        /// <summary>It waits synchronously for another operation of the same pool (on a ring's thread: a deadlock).</summary>
        WaitsForItsRing,
    }

    private static bool OnRingThread => Thread.CurrentThread.Name?.StartsWith("Evariops.IO ring", StringComparison.Ordinal) == true;

    /// <summary>
    /// Consumers of the library, good and bad, and both at once (docs/rings/spec-ring-code.md). The measure is always what the
    /// good consumers get: their reads per second, and how long their reads take (the maximum is what a held ring shows
    /// first). 4 rings and 64 good consumers, so that a ring that stops shows: a quarter of the reads go through it.
    /// The same ids as the family measured on the engine before the code rings (where each id ended in ".off").
    /// </summary>
    private static IEnumerable<QuickCase> ConsumerCases()
    {
        const int Good = 64, Bad = 4, HoldMs = 50;

        // ---- good consumers alone: what the contract costs when nothing goes wrong
        yield return new("cons.good.pool", $"{Good} good consumers, thread-pool code", () => Consumers(Good, goodOnRing: false, 0, Hold.Nothing, false, 0));
        yield return new("cons.good.ring", $"{Good} good consumers that live on the rings", () => Consumers(Good, goodOnRing: true, 0, Hold.Nothing, false, 0));
        yield return new("cons.good.dep", "4 dependent flows that live on the rings (direct calls)", () => Consumers(4, goodOnRing: true, 0, Hold.Nothing, false, 0));
        yield return new("cons.good.deppool", "4 dependent flows of thread-pool code (direct calls)", () => Consumers(4, goodOnRing: false, 0, Hold.Nothing, false, 0));

        // ---- one kind of bad consumer next to the good ones: 4 of them, each holds its thread 50 ms after each read
        foreach (Hold hold in new[] { Hold.Computes, Hold.Sleeps, Hold.Waits, Hold.ReadsSynchronously, Hold.WaitsForItsRing })
        {
            string kind = hold switch
            {
                Hold.Computes => "compute",
                Hold.Sleeps => "sleep",
                Hold.Waits => "wait",
                Hold.ReadsSynchronously => "syncread",
                _ => "ownring",
            };
            string what = hold switch
            {
                Hold.Computes => $"compute {HoldMs} ms",
                Hold.Sleeps => $"sleep {HoldMs} ms",
                Hold.Waits => $"wait {HoldMs} ms on an event",
                Hold.ReadsSynchronously => $"read synchronously for {HoldMs} ms",
                _ => "wait synchronously for a read of their own pool",
            };
            yield return new($"cons.mix.{kind}.pool", $"{Good} good + {Bad} thread-pool consumers that {what}",
                () => Consumers(Good, false, Bad, hold, badOnRing: false, HoldMs));
            if (hold != Hold.WaitsForItsRing) // on a ring's thread, a deadlock of that ring (the contract's limit 3)
            {
                yield return new($"cons.mix.{kind}.ring", $"{Good} good + {Bad} consumers living on the rings that {what}",
                    () => Consumers(Good, false, Bad, hold, badOnRing: true, HoldMs));
            }
        }

        // ---- good consumers that live on the rings, next to bad ones in ordinary code and on the rings
        yield return new("cons.mixring.sleep.pool", $"{Good} good on the rings + {Bad} thread-pool consumers that sleep {HoldMs} ms",
            () => Consumers(Good, goodOnRing: true, Bad, Hold.Sleeps, badOnRing: false, HoldMs));
        yield return new("cons.mixring.sleep.ring", $"{Good} good on the rings + {Bad} consumers on the rings that sleep {HoldMs} ms",
            () => Consumers(Good, goodOnRing: true, Bad, Hold.Sleeps, badOnRing: true, HoldMs));

        // ---- a few consumers that compute 150 or 300 µs after each read, short of an overrun: what the debt on a dense ring
        // is for (4 rings crowded with flows: before it, they held their rings at every turn and halved the good consumers)
        foreach (int micro in new[] { 150, 300 })
            yield return new($"cons.mix.compute{micro}us.pool", $"{Good} good + {Bad} thread-pool consumers that compute {micro} µs",
                () => Consumers(Good, false, Bad, Hold.Computes, badOnRing: false, micro / 1000.0));

        // ---- many bad consumers with short holds: a quarter of the callers block 5 ms after each read
        yield return new("cons.storm.sleep5.pool", $"{Good} good + 16 thread-pool consumers that sleep 5 ms",
            () => Consumers(Good, false, 16, Hold.Sleeps, badOnRing: false, 5));
        yield return new("cons.storm.sleep5.ring", $"{Good} good + 16 consumers on the rings that sleep 5 ms",
            () => Consumers(Good, false, 16, Hold.Sleeps, badOnRing: true, 5));

        // ---- only bad consumers: every caller sleeps 1 ms after each read (what they get themselves)
        yield return new("cons.allbad.sleep1.pool", $"{Good} thread-pool consumers that all sleep 1 ms after each read",
            () => Consumers(0, false, Good, Hold.Sleeps, badOnRing: false, 1, countBad: true));
        yield return new("cons.allbad.sleep1.ring", $"{Good} consumers on the rings that all sleep 1 ms after each read",
            () => Consumers(0, false, Good, Hold.Sleeps, badOnRing: true, 1, countBad: true));
    }

    /// <summary>
    /// <paramref name="good"/> good consumers (thread-pool code, or code that lives on the rings) and
    /// <paramref name="bad"/> consumers that hold their thread <paramref name="holdMs"/> after each read, wherever
    /// that read resumed them. The bad ones start with the measure, so that the window shows their first holds too.
    /// </summary>
    private static Setup Consumers(int good, bool goodOnRing, int bad, Hold hold, bool badOnRing, double holdMs, bool countBad = false)
    {
        Api api = goodOnRing ? Api.RingOnRing : Api.Ring;
        Client client = Client.Open(api, tweak: o => o with { Rings = 4 });
        RingPool pool = client.Pool!;
        RingFile file = client.File!;
        var load = new Workload(Math.Max(1, countBad ? bad : good));

        var tasks = new List<Task>();
        if (good > 0 && goodOnRing)
        {
            int rings = pool.RingCount;
            tasks.Add(pool.ForEachRing(async ring =>
            {
                var mine = new List<Task>();
                for (int w = ring; w < good; w += rings)
                    mine.Add(Caller(load, api, client, w, good, 0));
                await Task.WhenAll(mine);
            }));
        }
        else if (good > 0)
        {
            tasks.AddRange(Enumerable.Range(0, good).Select(w => Task.Run(() => Caller(load, api, client, w, good, 0))));
        }

        long deadline = Stopwatch.GetTimestamp() + 10 * Stopwatch.Frequency;
        while (load.Total() < good && Stopwatch.GetTimestamp() < deadline)
            Thread.Sleep(20);

        SafeFileHandle? synchronous = hold == Hold.ReadsSynchronously
            ? File.OpenHandle(s_data, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, NoBuffering)
            : null;
        long[] badStats = new long[16]; // [0] reads of the bad consumers, [8] holds made on a ring's thread

        void StartBad()
        {
            for (int b = 0; b < bad; b++)
            {
                int index = b;
                Func<Task> body = () => BadConsumer(load, file, synchronous, hold, holdMs, index, badStats, countBad);
                tasks.Add(badOnRing ? pool.Run(async () => await body()) : Task.Run(body));
            }
        }

        Setup window = Window(load, async () =>
        {
            load.Stop = true;
            await Task.WhenAll(tasks);
            Console.WriteLine($"           consumers: {good} good, {bad} bad ({Volatile.Read(ref badStats[0]):N0} reads, {Volatile.Read(ref badStats[8]):N0} holds on a ring's thread)" +
                $" | code rings {pool.CodeRings.Count()}, process threads {Process.GetCurrentProcess().Threads.Count}");
            synchronous?.Dispose();
            await client.DisposeAsync();
        });
        return window with
        {
            Body = () =>
            {
                StartBad();
                return window.Body();
            },
        };
    }

    private static async Task BadConsumer(Workload load, RingFile file, SafeFileHandle? synchronous, Hold hold, double holdMs, int index, long[] stats, bool counted)
    {
        var random = new Random(1000 + index);
        using RingMemory memory = RingMemory.Allocate(Small);
        using var never = new ManualResetEventSlim();
        Histogram? latency = counted ? load.LatencyFor(index) : null;
        long[] counts = load.Counts;
        while (!load.Stop)
        {
            long offset = s_offsets[random.Next(s_offsets.Length)];
            long t0 = Stopwatch.GetTimestamp();
            using (IoLease page = await file.ReadAsync(offset, Small))
                Verify(page.Span, offset);
            if (latency is not null && load.Measuring)
                latency.Record(Stopwatch.GetTimestamp() - t0);
            if (counted)
                counts[index * 8]++;
            Interlocked.Increment(ref stats[0]);

            // Bad code is bad wherever it runs: on the ring that resumed it, or on a thread-pool worker
            if (OnRingThread)
                Interlocked.Increment(ref stats[8]);
            switch (hold)
            {
                case Hold.Computes:
                    Burn(TimeSpan.FromMilliseconds(holdMs));
                    break;
                case Hold.Sleeps:
                    Thread.Sleep((int)holdMs);
                    break;
                case Hold.Waits:
                    never.Wait((int)holdMs);
                    break;
                case Hold.ReadsSynchronously:
                {
                    long until = Stopwatch.GetTimestamp() + (long)(holdMs * Stopwatch.Frequency / 1000);
                    while (Stopwatch.GetTimestamp() < until)
                        RandomAccess.Read(synchronous!, memory.GetSpan(), s_offsets[random.Next(s_offsets.Length)]);
                    break;
                }

                case Hold.WaitsForItsRing:
                {
                    long other = s_offsets[random.Next(s_offsets.Length)];
                    Task<int> pending = file.ReadAsync(other, memory.Memory).AsTask();
#pragma warning disable EVA1001 // the wait is the misbehavior this case measures
                    pending.Wait();
#pragma warning restore EVA1001
                    Verify(memory.GetSpan(), other);
                    break;
                }
            }
        }
    }
}
