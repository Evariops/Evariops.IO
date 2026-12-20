using System.Diagnostics;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

// Integration scenarios ("i." cases): how a data-intensive application behaves when it consumes the library
// the way applications do, from thread-pool code, next to its own CPU work, under starvation and overload.
// Every case runs the same consumer code against the best .NET API (RandomAccess.ReadAsync, NoBuffering) and
// against Evariops.IO.Rings in its consumption modes, with the pool options an application gets by default.
//
// Shape of a case: the workload starts during setup and reaches a steady state; the measured body only
// counts what completes during the window; cleanup stops it.
internal static partial class Quick
{
    private enum Api
    {
        /// <summary>RandomAccess.ReadAsync on an asynchronous NoBuffering handle, caller memory.</summary>
        Net,

        /// <summary>Evariops.IO.Rings from the thread pool, leases (default options).</summary>
        Ring,

        /// <summary>Evariops.IO.Rings from the thread pool, leases, continuations always on the thread pool.</summary>
        RingTp,

        /// <summary>Evariops.IO.Rings from the thread pool, caller memory (default options).</summary>
        RingMem,

        /// <summary>Evariops.IO.Rings from the thread pool with ExternalContinuations.Inline: callers move to the rings.</summary>
        RingResume,

        /// <summary>Evariops.IO.Rings with the callers started on the rings (ForEachRing).</summary>
        RingOnRing,
    }

    private enum Pressure
    {
        None,

        /// <summary>Every thread-pool worker is blocked (the textbook starvation: sync-over-async somewhere else in the app).</summary>
        Starved,

        /// <summary>The thread pool is saturated by CPU-bound work items of 2 ms.</summary>
        Busy,

        /// <summary>A thread allocates garbage at a steady rate: the garbage collector stops every thread many times per second.</summary>
        Collecting,

        /// <summary>A live heap and a blocking full collection of it ten times per second: every thread stops for milliseconds each time.</summary>
        Pausing,
    }

    /// <summary>
    /// Keeps a graph of small objects alive (built before this returns) and forces a blocking full collection of it
    /// every 100 ms until the workload stops: every thread is stopped for the time it takes to mark it.
    /// </summary>
    private static void PauseTheWorld(Workload load)
    {
        var live = new object[2 << 20];
        for (int i = 0; i < live.Length; i++)
            live[i] = new byte[32];
        GC.Collect();
        new Thread(() =>
        {
            long pauses = 0, ticks = 0;
            while (!load.Stop)
            {
                long t0 = Stopwatch.GetTimestamp();
                GC.Collect(2, GCCollectionMode.Forced, blocking: true);
                ticks += Stopwatch.GetTimestamp() - t0;
                pauses++;
                Thread.Sleep(100);
            }

            GC.KeepAlive(live);
            Console.WriteLine($"           {pauses} forced collections, {ticks * 1000.0 / Stopwatch.Frequency / Math.Max(1, pauses):F1} ms each");
        }) { IsBackground = true, Name = "pauses" }.Start();
    }

    /// <summary>Blocks every worker of the thread pool until the returned gate is set (the blockers queued behind them keep it starved).</summary>
    private static ManualResetEventSlim StarvePool()
    {
        var gate = new ManualResetEventSlim(false);
        for (int k = 0; k < 4096; k++)
            ThreadPool.UnsafeQueueUserWorkItem(static g => ((ManualResetEventSlim)g!).Wait(), gate);
        Thread.Sleep(300); // every worker has taken a blocker
        return gate;
    }

    /// <summary>Garbage at about 3 GB per second until the workload stops: tens of collections of generation 0 per second.</summary>
    private static void CollectGarbage(Workload load)
    {
        new Thread(() =>
        {
            while (!load.Stop)
            {
                for (int i = 0; i < 100; i++)
                    GC.KeepAlive(new byte[32 << 10]);
                Thread.Sleep(1);
            }
        }) { IsBackground = true, Name = "garbage" }.Start();
    }

    private static string Id(Api api) => api switch
    {
        Api.Net => "net",
        Api.Ring => "ring",
        Api.RingTp => "ring.tp",
        Api.RingMem => "ring.mem",
        Api.RingResume => "ring.resume",
        _ => "ring.on",
    };

    private static string Name(Api api) => api switch
    {
        Api.Net => "RandomAccess.ReadAsync NoBuffering",
        Api.Ring => "Evariops.IO.Rings leases (default)",
        Api.RingTp => "Evariops.IO.Rings leases, pool continuations",
        Api.RingMem => "Evariops.IO.Rings caller memory (default)",
        Api.RingResume => "Evariops.IO.Rings, callers resumed on the rings",
        _ => "Evariops.IO.Rings callers on the rings",
    };

    private static IEnumerable<QuickCase> IntegrationCases()
    {
        Api[] all = [Api.Net, Api.Ring, Api.RingTp, Api.RingMem, Api.RingResume, Api.RingOnRing];
        Api[] modes = [Api.Net, Api.Ring, Api.RingTp, Api.RingResume, Api.RingOnRing];

        // Callers that await one 4K read at a time, from 1 (latency) to 4096 (throughput)
        foreach (int callers in new[] { 1, 16, 256, 4096 })
            foreach (Api api in all)
                yield return new($"i.load.c{callers}.{Id(api)}", $"{callers} caller{(callers == 1 ? "" : "s")} · {Name(api)}", () => Callers(api, callers));

        // CPU work on every block (a lookup: 5 µs, a decode: 50 µs, a heavy parse: 500 µs), 256 callers
        foreach (int work in new[] { 5, 50, 500 })
            foreach (Api api in modes)
                yield return new($"i.work.w{work}.{Id(api)}", $"256 callers, {work} µs of CPU per block · {Name(api)}", () => Callers(api, 256, work));

        // The same heavy work at low concurrency, where a hop per block is not hidden by the queue
        foreach (int callers in new[] { 1, 16 })
            foreach (int work in new[] { 50, 500 })
                foreach (Api api in modes)
                    yield return new($"i.work.c{callers}.w{work}.{Id(api)}", $"{callers} caller{(callers == 1 ? "" : "s")}, {work} µs of CPU per block · {Name(api)}", () => Callers(api, callers, work));

        // The rest of the application starves the thread pool while 64 callers read
        foreach (Api api in modes)
            yield return new($"i.starved.{Id(api)}", $"64 callers, thread pool starved · {Name(api)}", () => Callers(api, 64, pressure: Pressure.Starved));

        // The rest of the application keeps every thread-pool worker busy with CPU work
        foreach (Api api in modes)
            yield return new($"i.busy.{Id(api)}", $"64 callers, thread pool busy · {Name(api)}", () => Callers(api, 64, pressure: Pressure.Busy));

        // Far more callers than the device can serve at once
        foreach (int callers in new[] { 10_000, 100_000 })
            foreach (Api api in new[] { Api.Net, Api.Ring, Api.RingResume })
                yield return new($"i.over.c{callers / 1000}k.{Id(api)}", $"{callers:N0} callers · {Name(api)}", () => Callers(api, callers));

        // Callers that write one 4 KiB block at a time (no flush: the steady state of a write-heavy application)
        foreach (int callers in new[] { 1, 16, 256 })
            foreach (Api api in new[] { Api.Net, Api.RingMem, Api.RingOnRing })
                yield return new($"i.write.c{callers}.{Id(api)}", $"{callers} writer{(callers == 1 ? "" : "s")} · {(api == Api.Net ? "RandomAccess.WriteAsync NoBuffering" : Name(api))}", () => Callers(api, callers, write: true));

        // Open loop on a pool of 4 rings (about 500K reads/s). Requests arrive at 1M per second whether or
        // not the previous ones are done: no limit, a queue limit (refusals are exceptions), and a caller that
        // looks at RingPool.Waiting before it starts a request
        yield return new("i.flood.free", "1M requests/s on 4 rings · no limit", () => Flood(1_000_000, queueLimit: 0, shed: false));
        yield return new("i.flood.limit", "1M requests/s on 4 rings · QueueLimit 256 per ring", () => Flood(1_000_000, queueLimit: 256, shed: false));
        yield return new("i.flood.shed", "1M requests/s on 4 rings · QueueLimit 256, caller sheds on Waiting", () => Flood(1_000_000, queueLimit: 256, shed: true));
        // One sequential reader of a whole file (1 MiB reads), alone and next to a busy thread pool
        foreach (Pressure pressure in new[] { Pressure.None, Pressure.Busy })
        {
            string p = pressure == Pressure.None ? "idle" : "busy";
            string label = pressure == Pressure.None ? "sequential read" : "sequential read, thread pool busy";
            yield return new($"i.scan.{p}.fs", $"{label} · FileStream.ReadAsync 1 MiB", () => Scans(ScanApi.FileStream, pressure));
            yield return new($"i.scan.{p}.ring.stream", $"{label} · RingStream.ReadAsync 1 MiB (default pool)", () => Scans(ScanApi.RingStream, pressure));
            yield return new($"i.scan.{p}.ring.scan", $"{label} · ScanAsync (default pool)", () => Scans(ScanApi.RingScan, pressure));
            yield return new($"i.scan.{p}.ring.scan1m", $"{label} · ScanAsync (16 x 1 MiB buffers)", () => Scans(ScanApi.RingScan, pressure, bigBuffers: true));
        }

        // Inline budget of the adaptive mode: what a turn may spend in inline continuations
        foreach (int budget in new[] { 10, 25, 50, 100, 200, 400 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { InlineBudget = TimeSpan.FromMicroseconds(budget) };
            yield return new($"def.budget.b{budget}.c16", $"budget {budget} µs · 16 callers", () => Callers(Api.Ring, 16, tweak: tweak));
            yield return new($"def.budget.b{budget}.c256", $"budget {budget} µs · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"def.budget.b{budget}.w5", $"budget {budget} µs · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: tweak));
            yield return new($"def.budget.b{budget}.w50", $"budget {budget} µs · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: tweak));
            yield return new($"def.budget.b{budget}.busy", $"budget {budget} µs · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
        }

        // Direct I/O: solo operations through a synchronous call (direct) or through the I/O ring
        foreach (bool direct in new[] { false, true })
        {
            string d = direct ? "direct" : "ring";
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { DirectIo = direct };
            yield return new($"def.direct.{d}.s8", $"solo operations {d} · dependent reads on a ring", () => AsyncLatency(One(4, 4, Small) with { DirectIo = direct }));
            yield return new($"def.direct.{d}.c1", $"solo operations {d} · 1 caller", () => Callers(Api.Ring, 1, tweak: tweak));
            yield return new($"def.direct.{d}.c16", $"solo operations {d} · 16 callers", () => Callers(Api.Ring, 16, tweak: tweak));
            yield return new($"def.direct.{d}.c256", $"solo operations {d} · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"def.direct.{d}.w5", $"solo operations {d} · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: tweak));
            yield return new($"def.direct.{d}.busy", $"solo operations {d} · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
        }

        // Number of rings of the default pool, for callers on the thread pool
        foreach (int rings in new[] { 8, 16, 24, 32 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { Rings = rings };
            yield return new($"def.rings.r{rings}.c16", $"{rings} rings · 16 callers", () => Callers(Api.Ring, 16, tweak: tweak));
            yield return new($"def.rings.r{rings}.c256", $"{rings} rings · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"def.rings.r{rings}.c4096", $"{rings} rings · 4096 callers", () => Callers(Api.Ring, 4096, tweak: tweak));
            yield return new($"def.rings.r{rings}.w5", $"{rings} rings · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: tweak));
            yield return new($"def.rings.r{rings}.w50", $"{rings} rings · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: tweak));
            yield return new($"def.rings.r{rings}.busy", $"{rings} rings · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
        }
    }

    // =============================================================================================
    // Workload plumbing
    // =============================================================================================

    private sealed class Workload
    {
        public volatile bool Stop;
        public volatile bool Measuring;
        public long[] Counts = [];      // one slot per caller, 64 bytes apart
        public Histogram[] Latency = []; // 64 callers spread over the population
        public long Checksum;
        private readonly int _latencyStep;

        public Workload(int callers)
        {
            Counts = new long[callers * 8];
            _latencyStep = Math.Max(1, callers / 64);
            Latency = Enumerable.Range(0, Math.Min(callers, 64)).Select(_ => new Histogram()).ToArray();
        }

        /// <summary>The latency histogram of caller <paramref name="w"/>, if it is one of the sampled callers.</summary>
        public Histogram? LatencyFor(int w) => w % _latencyStep == 0 && w / _latencyStep < Latency.Length ? Latency[w / _latencyStep] : null;

        public long Total()
        {
            long sum = 0;
            long[] counts = Counts;
            for (int i = 0; i < counts.Length; i += 8)
                sum += Volatile.Read(ref counts[i]);
            return sum;
        }

        public Histogram MergedLatency()
        {
            var merged = new Histogram();
            foreach (Histogram h in Latency)
                merged.Merge(h);
            return merged;
        }
    }

    private sealed class Client(RingPool? pool, RingFile? file, SafeFileHandle? handle)
    {
        public RingPool? Pool => pool;

        public RingFile? File => file;

        public SafeFileHandle? Handle => handle;

        public static Client Open(Api api, Func<RingPoolOptions, RingPoolOptions>? tweak = null, bool write = false, FileShare? share = null)
        {
            string path = write ? s_write : s_data;
            FileAccess access = write ? FileAccess.ReadWrite : FileAccess.Read;
            if (api == Api.Net)
            {
                FileOptions fileOptions = FileOptions.Asynchronous | NoBuffering;
                return new Client(null, null, Handles.Open(path, FileMode.Open, access, FileShare.ReadWrite, fileOptions));
            }

            // What an application gets without tuning anything: the options of RingPool.Shared. The modes named by a
            // case (.tp, .resume) are set; the others take the library's default (EVARIOPS_IO_RINGS_BENCH_CONTINUATIONS
            // replaces it for a whole run: Adaptive measures the engine as it was before the code rings).
            var options = api switch
            {
                Api.RingResume => new RingPoolOptions().With(ExternalContinuations.Inline),
                Api.RingTp => new RingPoolOptions().With(ExternalContinuations.ThreadPool),
                _ => new RingPoolOptions(),
            };
            RingPool pool = NewPool(tweak is null ? options : tweak(options));
            return new Client(pool, RingFile.Open(path, FileMode.Open, access, share, pool: pool), null);
        }

        public async ValueTask DisposeAsync()
        {
            handle?.Dispose();
            file?.Dispose();
            if (pool is not null)
                await pool.DisposeAsync();
        }
    }

    private static readonly Lazy<double> s_passesPerMicrosecond = new(() =>
    {
        byte[] block = new byte[Small];
        Work(block, 2000); // warm up
        long t0 = Stopwatch.GetTimestamp();
        Work(block, 20_000);
        return 20_000 / Stopwatch.GetElapsedTime(t0).TotalMicroseconds;
    });

    /// <summary>CPU work proportional to the data: <paramref name="passes"/> hashing passes over the block.</summary>
    private static long Work(ReadOnlySpan<byte> data, int passes)
    {
        long h = 1469598103934665603;
        ReadOnlySpan<long> words = MemoryMarshal.Cast<byte, long>(data);
        for (int p = 0; p < passes; p++)
        {
            foreach (long word in words)
                h = (h ^ word) * 1099511628211;
        }

        return h;
    }

    private static void Burn(TimeSpan duration)
    {
        long until = Stopwatch.GetTimestamp() + (long)(duration.TotalSeconds * Stopwatch.Frequency);
        while (Stopwatch.GetTimestamp() < until)
            Thread.SpinWait(50);
    }

    /// <summary>
    /// The measured window: count what completes while the workload is in its steady state. <paramref name="beforeSleep"/>
    /// opens the gate of a workload that waits for the window; <paramref name="finished"/> ends the window early (a
    /// workload that reads each byte once); <paramref name="afterSleep"/> runs inside the measured time (the flush that
    /// makes writes durable).
    /// </summary>
    private static Setup Window(Workload load, Func<ValueTask> cleanup, Func<string>? note = null, int unit = 0,
        Action? beforeSleep = null, Func<bool>? finished = null, Action? afterSleep = null)
    {
        long allocated = 0, ops = 1;
        var latency = new Histogram(); // filled by the cleanup, which the harness reads afterwards
        long[]? perFlowBefore = null;
        string? fairness = null;
        Activation acted = default;
        return new Setup(() =>
        {
            long allocated0 = GC.GetTotalAllocatedBytes();
            load.Measuring = true;
            s_trace?.Mark("measure");
            Activation actedBefore = Activation.Of(s_currentPool);
            long before = load.Total();
            if (load.Counts.Length >= 8 * 1000)
                perFlowBefore = (long[])load.Counts.Clone(); // thousands of flows: how evenly the window served them
            beforeSleep?.Invoke();
            if (finished is null)
            {
                Thread.Sleep(TimeSpan.FromSeconds(s_seconds));
            }
            else
            {
                long end = Stopwatch.GetTimestamp() + (long)(s_seconds * Stopwatch.Frequency);
                while (Stopwatch.GetTimestamp() < end && !finished())
                    Thread.Sleep(2);
            }

            afterSleep?.Invoke();
            long n = load.Total() - before;
            load.Measuring = false;
            s_trace?.Mark("end");
            acted = Activation.Of(s_currentPool) - actedBefore;
            if (perFlowBefore is not null)
            {
                long[] done = new long[perFlowBefore.Length / 8];
                for (int f = 0; f < done.Length; f++)
                    done[f] = Volatile.Read(ref load.Counts[f * 8]) - perFlowBefore[f * 8];
                Array.Sort(done);
                long At(double q) => done[Math.Min(done.Length - 1, (int)(q * done.Length))];
                fairness = $"           operations per flow in the window: min {done[0]}, p1 {At(0.01)}, p10 {At(0.10)}, median {At(0.5)}, p90 {At(0.90)}, p99 {At(0.99)}, max {done[^1]}; flows served none: {done.Count(d => d == 0):N0}";
                if (s_currentPool is { } pool)
                {
                    int[] waiting = pool.AllRings.Select(r => r.Waiting).Order().ToArray();
                    int[] inFlight = pool.AllRings.Select(r => r.InFlight).Order().ToArray();
                    RingPoolStatistics now = pool.GetStatistics();
                    fairness += $"; thread pool pending {ThreadPool.PendingWorkItemCount:N0}; waiting in the rings {waiting.Sum():N0} (per ring min {waiting[0]:N0}, median {waiting[waiting.Length / 2]:N0}, max {waiting[^1]:N0}), in flight {inFlight.Sum():N0}; handed over {100.0 * now.HandedOverContinuations / Math.Max(1, now.HandedOverContinuations + now.InlineContinuations):F0} %, faulty methods {pool.Faulty.Count()}, held rings {pool.HeldServiceRings}";
                }
            }
            allocated = GC.GetTotalAllocatedBytes() - allocated0;
            ops = Math.Max(unit > 0 ? n / unit : n, 1);
            if (unit > 0)
                return (ops, n); // the workload counts bytes
            return (ops, n * Small);
        }, async () =>
        {
            s_allocatedPerOp = allocated / (double)ops;
            latency.Merge(load.MergedLatency());
            if (fairness is not null)
                Console.WriteLine(fairness);
            if (s_currentPool is { } current)
            {
                Console.WriteLine($"           {string.Join(" | ", current.DebugState.Split('\n').Take(1).Select(l => System.Text.RegularExpressions.Regex.Match(l, @"ring \d+:.*?pool stalls [\d,]+").Value))}");
                // How the operations spread over the rings: flows that stay on the ring where they resume can gather on a few
                double all = Math.Max(1, current.AllRings.Sum(r => (double)r.Completions));
                Console.WriteLine($"           completions by ring: {string.Join(", ", current.AllRings.Where(r => r.Completions * 100 >= all).OrderByDescending(r => r.Completions).Select(r => $"{(r.IsCodeRing ? "c" : "")}{r.Index} {r.Completions / all:P0}"))}, spread {current.AllRings.Sum(r => r.Spread):N0}");
                RingPoolStatistics s = current.GetStatistics();
                double ops = Math.Max(1, s.Operations);
                long preemptions = OperatingSystem.IsLinux() ? current.AllRings.Sum(r => ProcStat.Preemptions(r.ThreadId)) : 0;
                double continuations = Math.Max(1, s.InlineContinuations + s.HandedOverContinuations);
                RecordCounters(new()
                {
                    ["KernelCallsPerOp"] = s.KernelCalls / ops,
                    ["SleepsPerOp"] = s.Sleeps / ops,
                    ["WakeupsPerOp"] = s.Wakeups / ops,
                    ["DirectShare"] = s.DirectOperations / ops,
                    ["SubmissionsPerOp"] = s.Submissions / ops,
                    ["InlineShare"] = s.InlineContinuations / continuations,
                    ["HandedOverShare"] = s.HandedOverContinuations / continuations,
                    ["InlineOverruns"] = s.InlineOverruns,
                    ["ThreadPoolStalls"] = s.ThreadPoolStalls,
                    ["InlinePauses"] = current.AllRings.Sum(r => r.InlinePauses),
                    ["InlineExcused"] = current.AllRings.Sum(r => r.InlineExcused),
                    ["Drainers"] = PoolContinuations.Captures,
                    ["Drained"] = PoolContinuations.Drained,
                    ["ActiveRings"] = s.ActiveRings,
                    ["Rings"] = current.RingCount,
                    ["ActiveRingChanges"] = current.ActiveRingChanges,
                    ["WaitTimeouts"] = s.WaitTimeouts,
                    ["PreemptionsPerOp"] = preemptions / ops,
                    ["SharedFlushesPerOp"] = current.AllRings.Sum(r => r.SharedFlushes) / ops,
                    // What the mechanisms did in the window (activation, docs/rings/design.md "Every mechanism"): a mechanism that never
                    // acted in a case says nothing of its threshold there. The counters above run from the pool's creation.
                    ["Regulations"] = acted.Regulations,
                    ["ContendedShare"] = acted.Contended / Math.Max(1.0, acted.Regulations),
                    ["WindowRingChanges"] = acted.RingChanges,
                    ["FlowMoves"] = acted.FlowMoves,
                    ["SpreadOps"] = acted.SpreadOps,
                    ["InlineDebts"] = acted.InlineDebts,
                    ["FaultyHandOffs"] = acted.FaultyHandOffs,
                    ["DirectCutoffs"] = acted.DirectCutoffs,
                    ["CpuBusyShare"] = acted.CpuBusy / Math.Max(1.0, acted.Regulations),
                    ["PenaltyHandOffs"] = acted.PenaltyHandOffs,
                    ["PartialSubmits"] = acted.PartialSubmits,
                    ["FetchSubmits"] = acted.FetchSubmits,
                });
                Console.WriteLine($"           per op: kernel calls {s.KernelCalls / ops:F2}, sleeps {s.Sleeps / ops:F2}, wake-ups {s.Wakeups / ops:F3}, direct {s.DirectOperations / ops:P0}" +
                    $" | active rings {s.ActiveRings}/{current.RingCount} ({current.ActiveRingChanges} changes{(current.Contended ? ", contended" : "")}; in the window {acted.RingChanges} changes, contended in {acted.Contended}/{acted.Regulations} regulations, {acted.FlowMoves} flows moved), wait timeouts {s.WaitTimeouts}, preemptions {preemptions:N0} | {current.Backend}");
            }
            using Process self = Process.GetCurrentProcess();
            Console.WriteLine($"           p99.9 {latency.PercentileMicroseconds(99.9):N0} µs, max {latency.PercentileMicroseconds(100):N0} µs | " +
                $"allocated {allocated / 1e6:F1} MB, working set {self.WorkingSet64 / 1e6:N0} MB, pool threads {ThreadPool.ThreadCount}{note?.Invoke()}");
            await cleanup();
        }, latency);
    }

    /// <summary>What the adaptive mechanisms of a pool have done since it was created; the window reports a difference.</summary>
    private readonly record struct Activation(long Regulations, long Contended, long RingChanges, long FlowMoves, long SpreadOps,
        long InlineDebts, long FaultyHandOffs, long DirectCutoffs, long CpuBusy, long PenaltyHandOffs, long PartialSubmits, long FetchSubmits)
    {
        public static Activation Of(RingPool? pool) => pool is null ? default : new(
            Volatile.Read(ref pool.Regulations), Volatile.Read(ref pool.ContendedRegulations), Volatile.Read(ref pool.ActiveRingChanges),
            Volatile.Read(ref pool.FlowMoves), pool.AllRings.Sum(r => r.Spread), pool.AllRings.Sum(r => r.InlineDebts),
            pool.AllRings.Sum(r => r.FaultyHandOffs), pool.AllRings.Sum(r => Volatile.Read(ref r.DirectCutoffs)),
            Volatile.Read(ref pool.CpuBusyRegulations), pool.AllRings.Sum(r => Volatile.Read(ref r.PenaltyHandOffs)),
            pool.AllRings.Sum(r => Volatile.Read(ref r.PartialSubmits)), pool.AllRings.Sum(r => r.FetchSubmits));

        public static Activation operator -(Activation a, Activation b) => new(a.Regulations - b.Regulations,
            a.Contended - b.Contended, a.RingChanges - b.RingChanges, a.FlowMoves - b.FlowMoves, a.SpreadOps - b.SpreadOps,
            a.InlineDebts - b.InlineDebts, a.FaultyHandOffs - b.FaultyHandOffs, a.DirectCutoffs - b.DirectCutoffs,
            a.CpuBusy - b.CpuBusy, a.PenaltyHandOffs - b.PenaltyHandOffs, a.PartialSubmits - b.PartialSubmits, a.FetchSubmits - b.FetchSubmits);
    }

    /// <summary>
    /// The adaptive rings (Linux) start with every ring active and take one away per period (20 ms): from 32 rings to 2,
    /// 600 ms. A window opened as the workload started measured that descent too (16 flows: a fifth of a 3 s window).
    /// It opens once the count of active rings has not moved for 100 ms, 1.5 s after the case was set up at most (RunCase).
    /// EVARIOPS_IO_RINGS_BENCH_NOSETTLE=1: at once, as before (an A/B against a build without this wait).
    /// </summary>
    internal static void SettleRings()
    {
        if (s_currentPool is not { } pool || !pool.Options.AdaptiveRings || pool.RingCount < 2 || s_noSettle)
            return;
        long start = Stopwatch.GetTimestamp(), since = start, changes = Volatile.Read(ref pool.ActiveRingChanges);
        while (Stopwatch.GetElapsedTime(start) < TimeSpan.FromSeconds(1.5) && Stopwatch.GetElapsedTime(since) < TimeSpan.FromMilliseconds(100))
        {
            Thread.Sleep(5);
            long now = Volatile.Read(ref pool.ActiveRingChanges);
            if (now != changes)
            {
                changes = now;
                since = Stopwatch.GetTimestamp();
            }
        }

        s_trace?.Mark("settled");
    }

    private static readonly bool s_noSettle = Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_BENCH_NOSETTLE") == "1";

    // =============================================================================================
    // Asynchronous callers
    // =============================================================================================

    private static Setup Callers(Api api, int callers, int workMicroseconds = 0, Pressure pressure = Pressure.None, Func<RingPoolOptions, RingPoolOptions>? tweak = null,
        bool write = false, FileShare? share = null, CancellationToken token = default)
    {
        Client client = Client.Open(api, tweak: tweak, write: write, share: share);
        var load = new Workload(callers);
        int passes = workMicroseconds == 0 ? 0 : Math.Max(1, (int)(workMicroseconds * s_passesPerMicrosecond.Value));

        Task all;
        if (api == Api.RingOnRing)
        {
            int rings = client.Pool!.RingCount;
            all = client.Pool.ForEachRing(async ring =>
            {
                var mine = new List<Task>();
                for (int w = ring; w < callers; w += rings)
                    mine.Add(Caller(load, api, client, w, callers, passes, write, token));
                await Task.WhenAll(mine);
            });
        }
        else
        {
            all = Task.WhenAll(Enumerable.Range(0, callers).Select(w => Task.Run(() => Caller(load, api, client, w, callers, passes, write, token))));
        }

        // Steady state: every caller has completed its first read (bounded wait: a starved pool may never get there).
        long deadline = Stopwatch.GetTimestamp() + 10 * Stopwatch.Frequency;
        while (load.Total() < callers && Stopwatch.GetTimestamp() < deadline)
            Thread.Sleep(20);

        var background = new List<Task>();
        ManualResetEventSlim? gate = null;
        if (pressure == Pressure.Starved)
        {
            gate = StarvePool();
        }
        else if (pressure == Pressure.Collecting)
        {
            CollectGarbage(load);
            Thread.Sleep(300);
        }
        else if (pressure == Pressure.Pausing)
        {
            PauseTheWorld(load);
            Thread.Sleep(300);
        }
        else if (pressure == Pressure.Busy)
        {
            for (int k = 0; k < Environment.ProcessorCount * 2; k++)
            {
                background.Add(Task.Run(async () =>
                {
                    while (!load.Stop)
                    {
                        Burn(TimeSpan.FromMilliseconds(2));
                        await Task.Yield();
                    }
                }));
            }

            Thread.Sleep(300);
        }

        return Window(load, async () =>
        {
            load.Stop = true;
            gate?.Set();
            await all;
            await Task.WhenAll(background);
            await client.DisposeAsync();
        });
    }

    private static async Task Caller(Workload load, Api api, Client client, int w, int callers, int passes, bool write = false, CancellationToken token = default)
    {
        Histogram? latency = load.LatencyFor(w);
        RingFile? file = client.File;
        bool lease = !write && api is Api.Ring or Api.RingTp or Api.RingResume or Api.RingOnRing;
        using RingMemory? memory = lease ? null : RingMemory.Allocate(Small);
        Memory<byte> block = memory?.Memory ?? default;

        long[] offsets = write ? s_writeOffsets : s_offsets;
        int stride = Math.Max(1, offsets.Length / callers);
        int start = Math.Min((int)((long)w * stride % offsets.Length), offsets.Length - stride), i = 0;
        long[] counts = load.Counts;
        int slot = w * 8;
        long sum = 0;
        while (!load.Stop)
        {
            long offset = offsets[start + i];
            i = i + 1 == stride ? 0 : i + 1;
            long t0 = latency is null ? 0 : Stopwatch.GetTimestamp();
            if (write)
            {
                TestData.Stamp(block.Span, offset);
                if (file is null)
                    await RandomAccess.WriteAsync(client.Handle!, block, offset);
                else
                    await file.WriteAsync(offset, block, cancellationToken: token);
            }
            else if (lease)
            {
                using IoLease page = await file!.ReadAsync(offset, Small, token);
                Verify(page.Span, offset);
                if (passes > 0)
                    sum += Work(page.Span, passes);
            }
            else
            {
                if (file is null)
                    await RandomAccess.ReadAsync(client.Handle!, block, offset);
                else
                    await file.ReadAsync(offset, block, token);
                Verify(block.Span, offset);
                if (passes > 0)
                    sum += Work(block.Span, passes);
            }

            if (latency is not null && load.Measuring)
                latency.Record(Stopwatch.GetTimestamp() - t0);
            counts[slot]++;
        }

        Interlocked.Add(ref load.Checksum, sum);
    }

    // =============================================================================================
    // Open loop: arrivals do not wait for completions
    // =============================================================================================

    private static Setup Flood(double ratePerSecond, int queueLimit, bool shed)
    {
        const int Generators = 8;
        Client client = Client.Open(Api.Ring, tweak: o => o with { Rings = 4, QueueLimit = queueLimit });
        RingPool pool = client.Pool!;
        RingFile file = client.File!;
        var load = new Workload(256); // counters and histograms striped by thread
        long issued = 0, refused = 0, done = 0;
        int shedAbove = queueLimit * pool.RingCount / 2;

        async Task One(long offset)
        {
            long started = Stopwatch.GetTimestamp();
            try
            {
                using IoLease page = await file.ReadAsync(offset, Small);
                Verify(page.Span, offset);
                int stripe = Environment.CurrentManagedThreadId & 255;
                if (load.Measuring)
                    load.Latency[stripe & 63].Record(Stopwatch.GetTimestamp() - started);
                load.Counts[stripe * 8]++;
            }
            catch (RingOverloadedException)
            {
                Interlocked.Increment(ref refused);
            }

            Interlocked.Increment(ref done);
        }

        var threads = new Thread[Generators];
        for (int g = 0; g < Generators; g++)
        {
            int id = g;
            threads[g] = new Thread(() =>
            {
                long[] offsets = s_offsets;
                int stride = offsets.Length / Generators, i = 0, at = id * stride;
                double perTick = ratePerSecond / Generators / Stopwatch.Frequency;
                long start = Stopwatch.GetTimestamp(), sent = 0, mine = 0, shedByMe = 0;
                while (!load.Stop)
                {
                    long now = Stopwatch.GetTimestamp();
                    if (sent >= (long)((now - start) * perTick))
                    {
                        Thread.SpinWait(10);
                        continue;
                    }

                    sent++;
                    if (shed && pool.Waiting >= shedAbove)
                    {
                        shedByMe++;
                        continue; // what an application does: answer "busy" without starting anything
                    }

                    mine++;
                    _ = One(offsets[at + i]);
                    i = i + 1 == stride ? 0 : i + 1;
                }

                Interlocked.Add(ref issued, mine);
                Interlocked.Add(ref refused, shedByMe);
            })
            { IsBackground = true, Name = $"arrivals {g}" };
            threads[g].Start();
        }

        Thread.Sleep(500);
        return Window(load, async () =>
        {
            load.Stop = true;
            foreach (Thread thread in threads)
                thread.Join();
            int backlog = pool.Waiting;
            long deadline = Stopwatch.GetTimestamp() + 60 * Stopwatch.Frequency;
            while (Volatile.Read(ref done) < Volatile.Read(ref issued) && Stopwatch.GetTimestamp() < deadline)
                Thread.Sleep(10);
            Console.WriteLine($"           arrivals started {issued:N0}, refused or shed {refused:N0}, waiting when the arrivals stopped {backlog:N0}");
            await client.DisposeAsync();
        });
    }
    // =============================================================================================
    // One sequential reader
    // =============================================================================================

    private enum ScanApi { FileStream, RingStream, RingScan }

    private static Setup Scans(ScanApi api, Pressure pressure, bool bigBuffers = false, Func<RingPoolOptions, RingPoolOptions>? tweak = null, int chunkSize = 0)
    {
        TestData.PurgeCache(s_stream);
        var load = new Workload(1);
        RingPoolOptions options = bigBuffers ? new RingPoolOptions { BufferSize = Large, Buffers = 16, Depth = 16 } : new RingPoolOptions();
        RingPool? pool = api == ScanApi.FileStream ? null : NewPool(tweak is null ? options : tweak(options));
        RingFile? file = pool is null ? null : RingFile.Open(s_stream, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, pool: pool);
        Task reader = Task.Run(() => api switch
        {
            ScanApi.FileStream => ReadStream(load, new FileStream(s_stream, new FileStreamOptions
            {
                Mode = FileMode.Open, Access = FileAccess.Read, Share = FileShare.ReadWrite, BufferSize = 0,
                Options = FileOptions.Asynchronous | FileOptions.SequentialScan,
            })),
            ScanApi.RingStream => ReadStream(load, RingStream.ForReading(file!, 0, chunkSize, ownsFile: false)),
            _ => ReadScan(load, file!, chunkSize),
        });

        var background = new List<Task>();
        ManualResetEventSlim? gate = null;
        if (pressure == Pressure.Busy)
        {
            for (int k = 0; k < Environment.ProcessorCount * 2; k++)
            {
                background.Add(Task.Run(async () =>
                {
                    while (!load.Stop)
                    {
                        Burn(TimeSpan.FromMilliseconds(2));
                        await Task.Yield();
                    }
                }));
            }
        }
        else if (pressure == Pressure.Starved)
        {
            Thread.Sleep(300); // the reader is running before the pool stops
            gate = StarvePool();
        }

        Thread.Sleep(300);
        return Window(load, async () =>
        {
            load.Stop = true;
            gate?.Set();
            await reader;
            await Task.WhenAll(background);
            file?.Dispose();
            if (pool is not null)
                await pool.DisposeAsync();
        }, unit: Large);
    }

    private static async Task ReadStream(Workload load, Stream stream)
    {
        await using (stream)
        {
            byte[] buffer = GC.AllocateUninitializedArray<byte>(Large);
            long[] counts = load.Counts;
            while (!load.Stop)
            {
                int n = await stream.ReadAsync(buffer);
                if (n == 0)
                    stream.Position = 0;
                counts[0] += n;
            }
        }
    }

    private static async Task ReadScan(Workload load, RingFile file, int chunkSize = 0)
    {
        long[] counts = load.Counts;
        while (!load.Stop)
        {
            await foreach (IoBlock block in file.ScanAsync(0, -1, chunkSize))
            {
                counts[0] += block.Length;
                if (load.Stop)
                    break;
            }
        }
    }
}
