using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;
using Microsoft.Win32.SafeHandles;

namespace DiskRing.Bench;

/// <summary>
/// The inner loop (≤ 2 min): per-operation CPU cost of each execution model, measured in exact cycles
/// plus DPC/ISR time, 5 alternating repetitions. Decides the parity question (A-0 in docs/experiments.md) and every
/// micro-decision after it. <c>bench quick [--reps 5] [--seconds 2] [--filter id] [--out file.json]</c>
/// </summary>
internal static partial class Quick
{
    private const FileOptions NoBuffering = (FileOptions)0x20000000;
    private const int Small = 4096;
    private const int Large = 1 << 20;
    private const int Depth = 128;

    private sealed record QuickCase(string Id, string Name, Func<Setup> Prepare);

    /// <summary>A prepared run: the measured body, then the cleanup (not measured).</summary>
    private sealed record Setup(Func<(long Ops, long Bytes)> Body, Func<ValueTask> Cleanup, Histogram? Latency = null);

    private static string s_data = "";
    private static string s_write = "";
    private static string s_stream = "";
    private static long[] s_offsets = [];
    private static long[] s_writeOffsets = [];
    private static long[] s_c3Offsets = [];
    private static double s_seconds;
    private static long s_deadline;
    private static bool Expired => Stopwatch.GetTimestamp() > s_deadline;

    /// <summary>Prints every case id and name (tools/trace.ps1 checks its case against this list).</summary>
    public static void ListCases()
    {
        foreach (QuickCase c in Cases())
            Console.WriteLine($"{c.Id,-24} {c.Name}");
    }

    private static readonly string[] s_optIn = ["x.", "m.", "r.", "c3.", "e.", "g.", "t.", "i.", "u.", "p12.", "p13.", "p14."];

    /// <summary>The cases whose id starts with one of the comma-separated prefixes of <paramref name="filter"/>.</summary>
    private static QuickCase[] Select(string? filter) => Cases().Where(c => (filter is null
        ? !s_optIn.Any(p => c.Id.StartsWith(p))
        : filter.Split(',', StringSplitOptions.RemoveEmptyEntries).Any(p => c.Id.StartsWith(p, StringComparison.OrdinalIgnoreCase))) && (OperatingSystem.IsWindows() || !IsWindowsOnly(c.Id))).ToArray();

    /// <returns>Process exit code: 2 when no case matches the filter.</returns>
    public static int Run(string dir, int reps, double seconds, string? filter, string? output)
    {
        QuickCase[] cases = Select(filter);
        if (cases.Length == 0)
        {
            Console.Error.WriteLine($"no quick case id starts with '{filter}' (list them with: DiskRing.Bench cases)");
            return 2;
        }

        s_seconds = seconds;
        s_data = Path.Combine(dir, "data-uncached.bin");
        Log("checking the data files and generating random offsets (no disk activity yet)");
        TestData.Ensure(s_data, (long)Sizes.DataGiB << 30);
        s_offsets = TestData.RandomBlockOffsets(new FileInfo(s_data).Length, 4 << 20, seed: 11);
        s_write = Path.Combine(dir, "write-uncached.bin");
        bool Wants(params string[] prefixes) => filter is not null && filter.Split(',').Any(f => prefixes.Any(p => f.StartsWith(p)));
        if (filter is null || Wants("r", "x.k15", "x.def", "i.", "u.", "p12.", "p13."))
        {
            TestData.Ensure(s_write, (long)Sizes.WriteGiB << 30);
            s_writeOffsets = TestData.RandomBlockOffsets((long)Sizes.WriteGiB << 30, 2 << 20, seed: 12);
        }

        s_stream = Path.Combine(dir, "stream.bin");
        if (Wants("t", "i.", "x.def", "p13."))
            TestData.Ensure(s_stream, StreamBytes);

        if (Wants("c3"))
        {
            for (int i = 0; i < 8; i++)
                TestData.Ensure(C3File(i), 2L << 30);
            s_c3Offsets = TestData.RandomBlockOffsets(2L << 30, 1 << 19, seed: 13);
        }
        StartWatchdog(seconds);

        Log($"DiskRing quick | {reps} reps x {seconds}s | cycle counter {Cpu.CyclesPerSecond / 1e9:F3} GHz | measuring idle noise (2 s)");
        double idle = Cpu.IdleCores(TimeSpan.FromSeconds(1));
        var busy = Cpu.BusyProcesses(TimeSpan.FromSeconds(1));
        string noise = string.Join(", ", busy.Select(b => $"{b.Name} {b.Cores:F1}"));
        Console.WriteLine($"noise gate: idle machine load {idle:F2} cores{(idle > 0.5 ? "  ** NOISY: results less reliable **" : "")}{(busy.Count > 0 ? $" ({noise})" : "")}\n");

        var samples = cases.ToDictionary(c => c.Id, _ => new List<Sample>());
        var counters = cases.ToDictionary(c => c.Id, _ => new List<Dictionary<string, double>>());
        var latencies = cases.ToDictionary(c => c.Id, _ => new Histogram());

        for (int rep = 0; rep < reps; rep++)
        {
            IEnumerable<QuickCase> order = rep % 2 == 0 ? cases : cases.Reverse();
            foreach (QuickCase c in order)
            {
                TestData.PurgeCache(s_data);
                GC.Collect();
                GC.WaitForPendingFinalizers();
                s_currentPool = null;
                s_currentCase = $"rep {rep + 1}/{reps} {c.Id}";
                s_phase = "setup";
                s_phaseStart = Stopwatch.GetTimestamp();
                Setup setup = c.Prepare();
                s_phase = "run";
                s_phaseStart = Stopwatch.GetTimestamp();
                s_deadline = s_phaseStart + (long)(Stopwatch.Frequency * seconds);
                Sample sample = Meter.Measure(setup.Body);
                s_phase = "cleanup";
                s_phaseStart = Stopwatch.GetTimestamp();
                Harness.WaitFor(setup.Cleanup().AsTask());
                if (s_counters is { } recorded)
                    counters[c.Id].Add(recorded);
                s_counters = null;
                s_phase = "idle";
                samples[c.Id].Add(sample);
                if (setup.Latency is { } h)
                    latencies[c.Id].Merge(h);
                string throughput = IsBandwidth(c.Id) ? $"{sample.GBps:F2} GB/s" : $"{sample.Iops:N0} IOPS";
                Log($"{s_currentCase,-30} {throughput,14}  {sample.TotalUsPerOp,7:F2} µs/op  ({sample.Seconds:F1} s)");
            }
        }

        Console.WriteLine("\n");
        Console.WriteLine($"{"id",-22} {"case",-58} {"IOPS / GB/s",14} {"proc µs/op",13} {"+DPC µs/op",11} {"= total",13} {"p50/p99 µs",14}");
        var report = new List<object>();
        foreach (QuickCase c in cases)
        {
            List<Sample> s = samples[c.Id];
            (double total, double totalSd) = MeanSd(s.Select(x => x.TotalUsPerOp));
            (double proc, double procSd) = MeanSd(s.Select(x => x.ProcessUsPerOp));
            (double dpc, _) = MeanSd(s.Select(x => x.DpcUsPerOp));
            (double iops, _) = MeanSd(s.Select(x => x.Iops));
            (double gbps, _) = MeanSd(s.Select(x => x.GBps));
            Histogram h = latencies[c.Id];
            string throughput = IsBandwidth(c.Id) ? $"{gbps:F2} GB/s" : $"{iops,10:N0}";
            string lat = h.Count > 0 ? $"{h.PercentileMicroseconds(50):F0}/{h.PercentileMicroseconds(99):F0}" : "";
            Console.WriteLine($"{c.Id,-22} {c.Name,-58} {throughput,14} {proc,7:F2} ±{procSd,4:F2} {dpc,10:F2} {total,7:F2} ±{totalSd,4:F2} {lat,14}");
            report.Add(new
            {
                c.Id,
                c.Name,
                Iops = iops,
                GBps = gbps,
                ProcessUsPerOp = proc,
                ProcessUsPerOpSd = procSd,
                DpcUsPerOp = dpc,
                TotalUsPerOp = total,
                TotalUsPerOpSd = totalSd,
                P50Us = h.Count > 0 ? h.PercentileMicroseconds(50) : 0,
                P99Us = h.Count > 0 ? h.PercentileMicroseconds(99) : 0,
                Counters = counters[c.Id].Count == 0 ? null : counters[c.Id].SelectMany(d => d).GroupBy(kv => kv.Key).ToDictionary(g => g.Key, g => g.Average(kv => kv.Value)),
                Samples = s,
            });
        }

        string json = JsonSerializer.Serialize(new
        {
            Date = DateTime.Now,
            Reps = reps,
            Seconds = seconds,
            IdleCores = idle,
            BusyProcesses = busy.Select(b => new { b.Name, b.Cores }),
            Environment = Fingerprint.Collect(s_data),
            Cases = report,
        }, new JsonSerializerOptions { WriteIndented = true });
        string file = output ?? Path.Combine(ResultsDir(), $"quick-{DateTime.Now:yyyyMMdd-HHmmss}-{Fingerprint.RuntimeLabel}.json");
        File.WriteAllText(file, json);
        Console.WriteLine($"\nsaved {file}");
        return 0;
    }

    // =============================================================================================
    // Progress and stall watchdog
    // =============================================================================================

    private static volatile string s_currentCase = "";
    private static volatile string s_phase = "idle";
    private static long s_phaseStart;
    private static volatile RingPool? s_currentPool;
    private static Dictionary<string, double>? s_counters;

    /// <summary>Pool counters of the run that just ended (per operation or shares), saved with the case in the JSON.</summary>
    private static void RecordCounters(Dictionary<string, double> counters) => s_counters = counters;

    private static void Log(string message) => Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] {message}");

    /// <summary>If a case overruns its budget by 15 s, dump where every ring is (in flight, pending, inbox, asleep).</summary>
    private static void StartWatchdog(double seconds)
    {
        var thread = new Thread(() =>
        {
            long lastReport = 0;
            while (true)
            {
                Thread.Sleep(2000);
                if (s_phase == "idle")
                    continue;
                double elapsed = Stopwatch.GetElapsedTime(Volatile.Read(ref s_phaseStart)).TotalSeconds;
                double budget = s_phase == "run" ? seconds + 15 : 15;
                if (elapsed < budget || Stopwatch.GetElapsedTime(lastReport).TotalSeconds < 10)
                    continue;
                lastReport = Stopwatch.GetTimestamp();
                Log($"** STALL? {s_currentCase} stuck in '{s_phase}' for {elapsed:F0} s");
                if (s_currentPool is { } pool)
                    Console.WriteLine(pool.DebugState);
                using Process self = Process.GetCurrentProcess();
                Console.WriteLine($"   process threads: {string.Join(", ", self.Threads.Cast<ProcessThread>().GroupBy(t => t.ThreadState == System.Diagnostics.ThreadState.Wait ? $"Wait/{t.WaitReason}" : t.ThreadState.ToString()).Select(g => $"{g.Key} x{g.Count()}"))}");
            }
        })
        { IsBackground = true, Name = "quick watchdog" };
        thread.Start();
    }

    internal static string ResultsDir()
    {
        // bench/results of the repository, whatever the build flavor (bin/Release/..., bin/rtasync/Release/...)
        string? root = AppContext.BaseDirectory;
        while (root is not null && !File.Exists(Path.Combine(root, "DiskRing.slnx")))
            root = Path.GetDirectoryName(root);
        string dir = root is null ? Path.Combine(AppContext.BaseDirectory, "results") : Path.Combine(root, "bench", "results");
        Directory.CreateDirectory(dir);
        return dir;
    }

    private static (double Mean, double Sd) MeanSd(IEnumerable<double> values)
    {
        double[] v = values.ToArray();
        if (v.Length == 0)
            return (0, 0);
        double mean = v.Average();
        double sd = v.Length > 1 ? Math.Sqrt(v.Sum(x => (x - mean) * (x - mean)) / (v.Length - 1)) : 0;
        return (mean, sd);
    }

    // =============================================================================================
    // Cases
    // =============================================================================================

    /// <summary>Core cases run by default; "x." (kernel/wait experiments) and "m." (multi-ring) only on request.</summary>
    private static IEnumerable<QuickCase> Cases()
    {
        RingPoolOptions s1 = One(Depth, Depth, Small);
        yield return new("f0.pull", "F0 NUL write 4K QD128 · PoC pull, 1 thread", () => PullNul());
        yield return new("f0.async", "F0 NUL write 4K QD128 · async on ring, 128 tasks", () => AsyncNul(One(Depth, 0, Small)));
        yield return new("s1.pull", "S1 rand read 4K QD128 · PoC pull, 1 thread", () => PullRandom());
        yield return new("s1.async.tasks", "S1 rand read 4K QD128 · async on ring, 128 tasks", () => AsyncRandomTasks(external: false, s1));
        yield return new("s1.async.many", "S1 rand read 4K QD128 · ReadManyAsync on ring", () => AsyncReadMany(onRing: true));
        yield return new("s1.async.many.ext", "S1 rand read 4K QD128 · ReadManyAsync off ring", () => AsyncReadMany(onRing: false));
        yield return new("s1.async.ext", "S1 rand read 4K QD128 · 128 tasks off ring (thread pool)", () => AsyncRandomTasks(external: true, s1));
        yield return new("s1.net", "S1 rand read 4K QD128 · RandomAccess.ReadAsync NoBuffering", () => NetRandom(Depth));
        yield return new("s2.pull", "S2 scan 1 MiB QD8 · PoC pull Scan", () => PullScan());
        yield return new("s2.async", "S2 scan 1 MiB QD8 · ScanAsync on ring", () => AsyncScan(onRing: true));
        yield return new("s2.async.ext", "S2 scan 1 MiB QD8 · ScanAsync off ring", () => AsyncScan(onRing: false));
        yield return new("s8.pull", "S8 dependent reads QD1 · PoC pull", () => PullLatency());
        yield return new("s8.async", "S8 dependent reads QD1 · async on ring", () => AsyncLatency(One(4, 4, Small)));
        yield return new("s8.net", "S8 dependent reads QD1 · RandomAccess.ReadAsync NoBuffering", () => NetLatency());

        // ---- experiments: one knob at a time against s1.async.tasks / f0.async / s8.async
        yield return new("x.base.s1", "S1 async on ring (reference for x.*)", () => AsyncRandomTasks(external: false, s1));
        yield return new("x.k3.s1.raw", "K-3 S1 · raw buffer pointers (not registered)", () => AsyncRandomTasks(false, s1 with { RegisterBuffers = false }));
        yield return new("x.k6.s1.skipchecks", "K-6 S1 · IORING_CREATE_SKIP_BUILDER_PARAM_CHECKS", () => AsyncRandomTasks(false, s1 with { SkipBuilderChecks = true }));
        yield return new("x.k11.s1.skipevent", "K-11 S1 · FILE_SKIP_SET_EVENT_ON_HANDLE", () => AsyncRandomTasks(false, s1, skipSetEvent: true));
        yield return new("x.x4.s1.batched", "X-4 S1 · batched waits (SubmitIoRing wait d/4)", () => AsyncRandomTasks(false, s1 with { WaitMode = RingWaitMode.Batched }));
        yield return new("x.x10.s1.spin", "X-10 S1 · spin 2 ms before sleeping", () => AsyncRandomTasks(false, s1 with { SpinBeforeSleep = TimeSpan.FromMilliseconds(2) }));
        yield return new("x.base.f0", "F0 async on ring (reference for x.*)", () => AsyncNul(One(Depth, 0, Small)));
        yield return new("x.k6.f0.skipchecks", "K-6 F0 · IORING_CREATE_SKIP_BUILDER_PARAM_CHECKS", () => AsyncNul(One(Depth, 0, Small) with { SkipBuilderChecks = true }));
        yield return new("x.x4.f0.batched", "X-4 F0 · batched waits", () => AsyncNul(One(Depth, 0, Small) with { WaitMode = RingWaitMode.Batched }));
        yield return new("x.base.s8", "S8 async on ring (reference for x.*)", () => AsyncLatency(One(4, 4, Small)));
        yield return new("x.x4.s8.batched", "X-4 S8 · batched waits", () => AsyncLatency(One(4, 4, Small) with { WaitMode = RingWaitMode.Batched }));
        yield return new("x.x10.s8.spin", "X-10 S8 · spin 2 ms before sleeping", () => AsyncLatency(One(4, 4, Small) with { SpinBeforeSleep = TimeSpan.FromMilliseconds(2) }));

        // ---- K-15: auto-reset (default) vs manual-reset completion event (completions skip the event lock)
        foreach (bool manual in new[] { false, true })
        {
            string m = manual ? "manual" : "auto";
            yield return new($"x.k15.{m}.s1", $"K-15 {m}-reset · 1 ring x QD128, async on ring", () => AsyncRandomTasks(false, s1 with { ManualResetCompletionEvent = manual }));
            yield return new($"x.k15.{m}.r32", $"K-15 {m}-reset · 32 rings x QD16, async on ring", () => AsyncMultiRing(32, 16, pin: false, manualReset: manual));
            yield return new($"x.k15.{m}.r16", $"K-15 {m}-reset · 16 rings x QD32, async on ring", () => AsyncMultiRing(16, 32, pin: false, manualReset: manual));
            yield return new($"x.k15.{m}.ext16", $"K-15 {m}-reset · 256 thread-pool tasks, 16 rings, inline + RR", () => ExternalMultiRing(16, 16, 256, ExternalRouting.RoundRobin, ExternalContinuations.Inline, manualReset: manual));
            yield return new($"x.k15.{m}.w32", $"K-15 {m}-reset · write 32 rings x QD1, handle per ring", () => AsyncMultiRingWrite(32, 1, handlePerRing: true, manualReset: manual));
            yield return new($"x.k15.{m}.s8", $"K-15 {m}-reset · dependent reads QD1", () => AsyncLatency(One(4, 4, Small) with { ManualResetCompletionEvent = manual }));
        }

        // ---- multi-ring (phase 3): total QD 128-512 spread over rings
        foreach ((int rings, int depth) in new[] { (4, 64), (8, 32), (16, 32), (32, 16) })
            yield return new($"m.async.r{rings}", $"S1 · {rings} rings x QD{depth}, async on ring", () => AsyncMultiRing(rings, depth, pin: false));
        yield return new("m.async.r16.pin", "S1 · 16 rings x QD32 pinned to physical cores", () => AsyncMultiRing(16, 32, pin: true));
        yield return new("m.net.qd512", "S1 · RandomAccess.ReadAsync NoBuffering QD512", () => NetRandom(512));

        // ---- R-2: classic overlapped I/O + private completion port, same execution model as a ring
        yield return new("r.read.ring.1x128", "R-2 read · 1 ring x QD128 (async on ring)", () => AsyncMultiRing(1, 128, pin: false));
        yield return new("r.read.iocp.1x128", "R-2 read · 1 thread x QD128, ReadFile + IOCP", () => Iocp(write: false, 1, 128));
        yield return new("r.read.ring.32x16", "R-2 read · 32 rings x QD16", () => AsyncMultiRing(32, 16, pin: false));
        yield return new("r.read.iocp.32x16", "R-2 read · 32 threads x QD16, ReadFile + IOCP", () => Iocp(write: false, 32, 16));
        yield return new("r.write.ring.32x1", "R-2 write · 32 rings x QD1", () => AsyncMultiRingWrite(32, 1));
        yield return new("r.write.iocp.32x1", "R-2 write · 32 threads x QD1, WriteFile + IOCP", () => Iocp(write: true, 32, 1));
        yield return new("r.write.sync.32", "R-2 write · 32 threads, RandomAccess.Write NoBuffering", () => SyncWrite(32));
        yield return new("r.write.ring.32x1.h", "R-2 write · 32 rings x QD1, one handle per ring", () => AsyncMultiRingWrite(32, 1, handlePerRing: true));
        yield return new("r.write.ring.8x4", "R-2 write · 8 rings x QD4", () => AsyncMultiRingWrite(8, 4));
        yield return new("r.write.ring.8x4.h", "R-2 write · 8 rings x QD4, one handle per ring", () => AsyncMultiRingWrite(8, 4, handlePerRing: true));
        yield return new("r.write.iocp.8x4", "R-2 write · 8 threads x QD4, WriteFile + IOCP", () => Iocp(write: true, 8, 4));
        yield return new("r.write.ring.1x128", "R-2 write · 1 ring x QD128", () => AsyncMultiRingWrite(1, 128));
        yield return new("r.write.iocp.1x128", "R-2 write · 1 thread x QD128, WriteFile + IOCP", () => Iocp(write: true, 1, 128));

        // ---- A-2: 16 contiguous pages into 16 separate page buffers (a database buffer pool's read)
        yield return new("g.pages.x16", "A-2 · 16 contiguous pages as 16 reads of 4K", () => PageReads(PageMode.Separate));
        yield return new("g.pages.scatter", "A-2 · 16 contiguous pages as 1 scatter read", () => PageReads(PageMode.Scatter));
        yield return new("g.pages.copy", "A-2 · 16 contiguous pages as 1 read of 64K + 16 copies", () => PageReads(PageMode.Copy));

        // ---- T: Stream adapters, whole 8 GiB file read sequentially into Stream.Null (cold cache)
        yield return new("t.ring.copy", "T stream · RingStream.CopyToAsync, thread pool", () => StreamRead(StreamMode.RingCopy));
        yield return new("t.ring.copy.onring", "T stream · RingStream.CopyToAsync on the ring", () => StreamRead(StreamMode.RingCopyOnRing));
        yield return new("t.ring.read", "T stream · RingStream.ReadAsync 80 KiB, thread pool", () => StreamRead(StreamMode.RingRead));
        yield return new("t.fs.copy", "T stream · FileStream.CopyToAsync (async, seq. scan)", () => StreamRead(StreamMode.FileCopy));
        yield return new("t.fs.copy1m", "T stream · FileStream.CopyToAsync 1 MiB buffer", () => StreamRead(StreamMode.FileCopy1M));
        yield return new("t.fs.read", "T stream · FileStream.ReadAsync 80 KiB (async, seq. scan)", () => StreamRead(StreamMode.FileRead));

        // ---- C-3: is the multi-ring contention per file?
        yield return new("c3.same.8x32", "C-3 · 8 rings x QD32 on one file", () => AsyncMultiRing(8, 32, pin: false));
        yield return new("c3.files.8x32", "C-3 · 8 rings x QD32, one file per ring", () => AsyncMultiRing(8, 32, pin: false, filePerRing: true));

        // ---- external callers (an app calling from the thread pool), A-8
        foreach (int rings in new[] { 4, 8, 16 })
        {
            int d = 256 / rings;
            yield return new($"e.ring.r{rings}.thread", $"S1 off ring · 256 thread-pool tasks, {rings} rings, bound per thread", () => ExternalMultiRing(rings, d, 256, ExternalRouting.Thread, ExternalContinuations.ThreadPool));
            yield return new($"e.ring.r{rings}.cpu", $"S1 off ring · 256 thread-pool tasks, {rings} rings, by processor", () => ExternalMultiRing(rings, d, 256, ExternalRouting.Processor, ExternalContinuations.ThreadPool));
            yield return new($"e.ring.r{rings}.rr", $"S1 off ring · 256 thread-pool tasks, {rings} rings, round-robin", () => ExternalMultiRing(rings, d, 256, ExternalRouting.RoundRobin, ExternalContinuations.ThreadPool));
            yield return new($"e.ring.r{rings}.inline", $"S1 off ring · 256 thread-pool tasks, {rings} rings, continuations inline", () => ExternalMultiRing(rings, d, 256, ExternalRouting.Thread, ExternalContinuations.Inline));
            yield return new($"e.ring.r{rings}.inline.rr", $"S1 off ring · 256 thread-pool tasks, {rings} rings, inline + round-robin", () => ExternalMultiRing(rings, d, 256, ExternalRouting.RoundRobin, ExternalContinuations.Inline));
        }
        yield return new("e.net.qd256", "S1 off ring · RandomAccess.ReadAsync NoBuffering QD256", () => NetRandom(256));

        foreach (QuickCase c in IntegrationCases())
            yield return c;
        foreach (QuickCase c in DefaultsCases())
            yield return c;
        foreach (QuickCase c in LinuxCases())
            yield return c;
        foreach (QuickCase c in Phase12Cases())
            yield return c;
        foreach (QuickCase c in Phase13Cases())
            yield return c;
        foreach (QuickCase c in Phase14Cases())
            yield return c;
    }

    private static RingPoolOptions One(int depth, int buffers, int bufferSize) =>
        new() { Rings = 1, Depth = depth, Buffers = buffers, BufferSize = bufferSize };

    private static RingPool NewPool(RingPoolOptions options)
    {
        var pool = new RingPool(options);
        s_currentPool = pool;
        return pool;
    }

    private static RingPool NewPool(int depth, int buffers, int bufferSize) => NewPool(One(depth, buffers, bufferSize));

    private static void Verify(ReadOnlySpan<byte> block, long offset)
    {
        if (MemoryMarshal.Read<long>(block) != offset)
            throw new InvalidDataException($"Unexpected data at offset {offset}");
    }

    private static ValueTask Done(params IDisposable[] items)
    {
        foreach (IDisposable item in items)
            item.Dispose();
        return default;
    }

    // ---- F0: \\.\NUL completes immediately: the floor of syscall + I/O manager + ring --------------

    private static Setup PullNul()
    {
        RingFile nul = RingFile.Open(@"\\.\NUL", FileMode.Open, FileAccess.Write, FileShare.ReadWrite, RingFileOptions.None);
        var ring = new PullRing(Depth, Small);
        return new Setup(() =>
        {
            long n = 0;
            while (!Expired)
            {
                for (int k = 0; k < 64; k++)
                {
                    ring.BeginWrite();
                    ring.CommitWrite(nul, 0, Small);
                }

                n += 64;
            }

            ring.Drain();
            return (n, n * Small);
        }, () => Done(ring, nul));
    }

    /// <summary>F0 async. Linux: /dev/null, whose writes io_uring completes while it submits them (the floor of the Linux path).</summary>
    private static Setup AsyncNul(RingPoolOptions options)
    {
        RingPool pool = NewPool(options);
        RingFile nul = RingFile.Open(OperatingSystem.IsLinux() ? "/dev/null" : @"\\.\NUL", FileMode.Open, FileAccess.Write, FileShare.ReadWrite, RingFileOptions.None, pool);
        return new Setup(() =>
        {
            long n = Harness.WaitFor(pool.Run(async () =>
            {
                var tasks = new Task<long>[Depth];
                for (int w = 0; w < Depth; w++)
                    tasks[w] = Writer();
                long total = 0;
                foreach (Task<long> t in tasks)
                    total += await t;
                return total;
            }));
            return (n, n * Small);

            async Task<long> Writer()
            {
                using RingMemory memory = RingMemory.Allocate(Small);
                long count = 0;
                while (!Expired)
                {
                    for (int k = 0; k < 16; k++)
                        await nul.WriteAsync(0, memory.Memory);
                    count += 16;
                }

                return count;
            }
        }, async () =>
        {
            nul.Dispose();
            await pool.DisposeAsync();
        });
    }

    // ---- S1: random 4K reads at QD128 ------------------------------------------------------------

    private static Setup PullRandom()
    {
        RingFile file = RingFile.Open(s_data);
        var ring = new PullRing(Depth, Small);
        return new Setup(() =>
        {
            long n = 0;
            ReadOnlySpan<long> offsets = s_offsets;
            while (true)
            {
                foreach (PullBlock block in ring.Read(file, offsets))
                {
                    Verify(block.Data, block.Offset);
                    if ((++n & 63) == 0 && Expired)
                        return (n, n * Small);
                }
            }
        }, () => Done(ring, file));
    }

    private static Setup AsyncRandomTasks(bool external, RingPoolOptions options, bool skipSetEvent = false)
    {
        RingPool pool = NewPool(options);
        RingFile file = RingFile.Open(s_data, pool: pool);
        if (skipSetEvent && DiskRing.Interop.Native.SetFileCompletionNotificationModes(file.Handle, DiskRing.Interop.Native.FILE_SKIP_SET_EVENT_ON_HANDLE) == 0)
            throw new IOException("SetFileCompletionNotificationModes failed");
        return new Setup(() =>
        {
            long n = external
                ? Harness.WaitFor(Task.WhenAll(Enumerable.Range(0, Depth).Select(w => Task.Run(() => Reader(w))))).Sum()
                : Harness.WaitFor(pool.Run(async () =>
                {
                    var tasks = new Task<long>[Depth];
                    for (int w = 0; w < Depth; w++)
                        tasks[w] = Reader(w);
                    long total = 0;
                    foreach (Task<long> t in tasks)
                        total += await t;
                    return total;
                }));
            return (n, n * Small);

            async Task<long> Reader(int w)
            {
                long[] offsets = s_offsets;
                int stride = offsets.Length / Depth;
                int start = w * stride, i = 0;
                long count = 0;
                while (!Expired)
                {
                    for (int k = 0; k < 16; k++)
                    {
                        long offset = offsets[start + i];
                        i = i + 1 == stride ? 0 : i + 1;
                        using IoLease lease = await file.ReadAsync(offset, Small);
                        Verify(lease.Span, offset);
                    }

                    count += 16;
                }

                return count;
            }
        }, async () =>
        {
            file.Dispose();
            await pool.DisposeAsync();
        });
    }

    private static Setup AsyncReadMany(bool onRing)
    {
        RingPool pool = NewPool(Depth, Depth, Small);
        RingFile file = RingFile.Open(s_data, pool: pool);
        return new Setup(() =>
        {
            long n = onRing ? Harness.WaitFor(pool.Run(Consume)) : Harness.WaitFor(Consume().AsTask());
            return (n, n * Small);

            async ValueTask<long> Consume()
            {
                long count = 0;
                while (true)
                {
                    await foreach (IoBlock block in file.ReadManyAsync(s_offsets, Small))
                    {
                        Verify(block.Span, block.Offset);
                        if ((++count & 63) == 0 && Expired)
                            return count;
                    }
                }
            }
        }, async () =>
        {
            file.Dispose();
            await pool.DisposeAsync();
        });
    }

    // Phase 3: one ring per core, each ring runs its own QD-deep set of readers on its own slice of offsets.
    private static Setup AsyncMultiRing(int rings, int depth, bool pin, bool filePerRing = false, bool manualReset = false)
    {
        RingPool pool = NewPool(new RingPoolOptions { Rings = rings, Depth = depth, Buffers = depth, BufferSize = Small, PinThreads = pin, ManualResetCompletionEvent = manualReset });
        RingFile[] files = filePerRing
            ? Enumerable.Range(0, rings).Select(i => RingFile.Open(C3File(i), pool: pool)).ToArray()
            : [RingFile.Open(s_data, pool: pool)];
        long[] offsets = filePerRing ? s_c3Offsets : s_offsets;
        int workers = rings * depth;
        return new Setup(() =>
        {
            long total = 0;
            Harness.WaitFor(pool.ForEachRing(async ring =>
            {
                RingFile file = files[filePerRing ? ring : 0];
                var tasks = new Task<long>[depth];
                for (int w = 0; w < depth; w++)
                    tasks[w] = Reader(file, filePerRing ? w : ring * depth + w, filePerRing ? depth : workers);
                long sum = 0;
                foreach (Task<long> t in tasks)
                    sum += await t;
                Interlocked.Add(ref total, sum);
            }));
            return (total, total * Small);

            async Task<long> Reader(RingFile file, int w, int count)
            {
                int stride = offsets.Length / count;
                int start = w * stride, i = 0;
                long n = 0;
                while (!Expired)
                {
                    for (int k = 0; k < 16; k++)
                    {
                        long offset = offsets[start + i];
                        i = i + 1 == stride ? 0 : i + 1;
                        using IoLease lease = await file.ReadAsync(offset, Small);
                        Verify(lease.Span, offset);
                    }

                    n += 16;
                }

                return n;
            }
        }, async () =>
        {
            foreach (RingFile file in files)
                file.Dispose();
            await pool.DisposeAsync();
        });
    }

    private static string C3File(int i) => Path.Combine(Path.GetDirectoryName(s_data)!, $"c3-{i}.bin");

    private static bool IsBandwidth(string id) => id.StartsWith("s2") || id.StartsWith("t.") || id.StartsWith("i.scan") || id.StartsWith("x.def.scan") || id.StartsWith("x.def.writer") || id.StartsWith("x.def.create");

    // ---- T: Stream adapters ---------------------------------------------------------------------

    private static long StreamBytes => (long)Sizes.StreamGiB << 30;

    private enum StreamMode { RingCopy, RingCopyOnRing, RingRead, FileCopy, FileCopy1M, FileRead }

    private static Setup StreamRead(StreamMode mode)
    {
        TestData.PurgeCache(s_stream);
        bool ring = mode is StreamMode.RingCopy or StreamMode.RingCopyOnRing or StreamMode.RingRead;
        RingPool? pool = ring ? NewPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = Large }) : null;
        Stream stream = ring
            ? RingStream.OpenRead(s_stream, pool: pool)
            : new FileStream(s_stream, new FileStreamOptions { Mode = FileMode.Open, Access = FileAccess.Read, Share = FileShare.Read, BufferSize = 0, Options = FileOptions.Asynchronous | FileOptions.SequentialScan });
        return new Setup(() =>
        {
            long bytes = mode == StreamMode.RingCopyOnRing
                ? Harness.WaitFor(pool!.Run(Consume))
                : Harness.WaitFor(Consume().AsTask());
            if (bytes != StreamBytes)
                throw new InvalidDataException($"read {bytes} bytes, expected {StreamBytes}");
            return (bytes / Large, bytes);

            async ValueTask<long> Consume()
            {
                switch (mode)
                {
                    case StreamMode.RingCopy or StreamMode.RingCopyOnRing or StreamMode.FileCopy:
                        await stream.CopyToAsync(Stream.Null);
                        return stream.Position;
                    case StreamMode.FileCopy1M:
                        await stream.CopyToAsync(Stream.Null, Large);
                        return stream.Position;
                    default:
                        byte[] buffer = new byte[81920];
                        long total = 0;
                        int n;
                        while ((n = await stream.ReadAsync(buffer)) > 0)
                            total += n;
                        return total;
                }
            }
        }, async () =>
        {
            await stream.DisposeAsync();
            if (pool is not null)
                await pool.DisposeAsync();
        });
    }

    private enum PageMode { Separate, Scatter, Copy }

    // 8 workers on one ring, each reading random 64K regions as 16 pages: 128 pages in flight. Ops = pages.
    private static Setup PageReads(PageMode mode)
    {
        const int Workers = 8, Pages = 16;
        RingPool pool = NewPool(new RingPoolOptions { Rings = 1, Depth = 128, Buffers = 0, BufferSize = Small });
        RingFile file = RingFile.Open(s_data, pool: pool);
        long regions = new FileInfo(s_data).Length / (Pages * Small);
        return new Setup(() =>
        {
            long n = Harness.WaitFor(pool.Run(async () =>
            {
                var tasks = new Task<long>[Workers];
                for (int w = 0; w < Workers; w++)
                    tasks[w] = Worker(w);
                long total = 0;
                foreach (Task<long> t in tasks)
                    total += await t;
                return total;
            }));
            return (n, n * Small);

            async Task<long> Worker(int w)
            {
                using RingMemory pageMemory = RingMemory.Allocate(Pages * Small);   // 16 "buffer pool frames"
                using RingMemory contiguous = RingMemory.Allocate(Pages * Small);
                var frames = new Memory<byte>[Pages];
                for (int p = 0; p < Pages; p++)
                    frames[p] = pageMemory.Memory.Slice(p * Small, Small);
                var reads = new ValueTask<int>[Pages];
                var rng = new Random(w);
                long count = 0;
                while (!Expired)
                {
                    long offset = rng.NextInt64(regions) * Pages * Small;
                    switch (mode)
                    {
                        case PageMode.Separate:
                            for (int p = 0; p < Pages; p++)
                                reads[p] = file.ReadAsync(offset + p * Small, frames[p]);
                            for (int p = 0; p < Pages; p++)
                                await reads[p];
                            break;
                        case PageMode.Scatter:
                            await file.ReadScatterAsync(offset, frames);
                            break;
                        case PageMode.Copy:
                            await file.ReadAsync(offset, contiguous.Memory);
                            contiguous.GetSpan().CopyTo(pageMemory.GetSpan()); // 16 page copies, one call
                            break;
                    }

                    VerifyPages(pageMemory, offset, Pages);
                    count += Pages;
                }

                return count;
            }
        }, async () =>
        {
            file.Dispose();
            await pool.DisposeAsync();
        });
    }

    private static void VerifyPages(RingMemory pages, long offset, int count)
    {
        for (int i = 0; i < count; i++)
            Verify(pages.GetSpan().Slice(i * Small, Small), offset + i * Small);
    }

    private static Setup AsyncMultiRingWrite(int rings, int depth, bool handlePerRing = false, bool manualReset = false)
    {
        RingPool pool = NewPool(new RingPoolOptions { Rings = rings, Depth = depth, Buffers = 0, BufferSize = Small, ManualResetCompletionEvent = manualReset });
        RingFile[] files = Enumerable.Range(0, handlePerRing ? rings : 1)
            .Select(_ => RingFile.Open(s_write, FileMode.Open, FileAccess.Write, FileShare.ReadWrite, pool: pool)).ToArray();
        int workers = rings * depth;
        return new Setup(() =>
        {
            long total = 0;
            Harness.WaitFor(pool.ForEachRing(async ring =>
            {
                RingFile file = files[handlePerRing ? ring : 0];
                var tasks = new Task<long>[depth];
                for (int w = 0; w < depth; w++)
                    tasks[w] = Writer(file, ring * depth + w);
                long sum = 0;
                foreach (Task<long> t in tasks)
                    sum += await t;
                Interlocked.Add(ref total, sum);
            }));
            return (total, total * Small);

            async Task<long> Writer(RingFile file, int w)
            {
                using RingMemory memory = RingMemory.Allocate(Small);
                long[] offsets = s_writeOffsets;
                int stride = offsets.Length / workers;
                int start = w * stride, i = 0;
                long n = 0;
                while (!Expired)
                {
                    for (int k = 0; k < 16; k++)
                    {
                        long offset = offsets[start + i];
                        i = i + 1 == stride ? 0 : i + 1;
                        MemoryMarshal.Write(memory.GetSpan(), in offset);
                        await file.WriteAsync(offset, memory.Memory);
                    }

                    n += 16;
                }

                return n;
            }
        }, async () =>
        {
            foreach (RingFile file in files)
                file.Dispose();
            await pool.DisposeAsync();
        });
    }

    private static Setup Iocp(bool write, int threads, int depth) =>
        new(() =>
        {
            long n = IocpBaseline.Run(write ? s_write : s_data, write, threads, depth, write ? s_writeOffsets : s_offsets, () => Expired);
            return (n, n * Small);
        }, () => default);

    private static Setup SyncWrite(int threads)
    {
        SafeFileHandle[] handles = Enumerable.Range(0, threads)
            .Select(_ => Handles.Open(s_write, FileMode.Open, FileAccess.Write, FileShare.ReadWrite, NoBuffering)).ToArray();
        return new Setup(() =>
        {
            long total = 0;
            var workers = Enumerable.Range(0, threads).Select(t => new Thread(() =>
            {
                using RingMemory memory = RingMemory.Allocate(Small);
                long[] offsets = s_writeOffsets;
                int stride = offsets.Length / threads;
                int start = t * stride, i = 0;
                long n = 0;
                while (!Expired)
                {
                    long offset = offsets[start + i];
                    i = i + 1 == stride ? 0 : i + 1;
                    MemoryMarshal.Write(memory.GetSpan(), in offset);
                    RandomAccess.Write(handles[t], memory.GetSpan(), offset);
                    n++;
                }

                Interlocked.Add(ref total, n);
            })).ToList();
            workers.ForEach(w => w.Start());
            workers.ForEach(w => w.Join());
            return (total, total * Small);
        }, () => Done(handles));
    }

    // An app calling from the thread pool: each task is bound to one ring of the pool by its thread.
    private static Setup ExternalMultiRing(int rings, int depthPerRing, int tasks, ExternalRouting routing, ExternalContinuations continuations, bool manualReset = false)
    {
        RingPool pool = NewPool(new RingPoolOptions { Rings = rings, Depth = depthPerRing, Buffers = depthPerRing, BufferSize = Small, ExternalRouting = routing, ExternalContinuations = continuations, ManualResetCompletionEvent = manualReset });
        RingFile file = RingFile.Open(s_data, pool: pool);
        return new Setup(() =>
        {
            long n = Harness.WaitFor(Task.WhenAll(Enumerable.Range(0, tasks).Select(w => Task.Run(() => Reader(w))))).Sum();
            return (n, n * Small);

            async Task<long> Reader(int w)
            {
                long[] offsets = s_offsets;
                int stride = offsets.Length / tasks;
                int start = w * stride, i = 0;
                long count = 0;
                while (!Expired)
                {
                    long offset = offsets[start + i];
                    i = i + 1 == stride ? 0 : i + 1;
                    using IoLease lease = await file.ReadAsync(offset, Small);
                    Verify(lease.Span, offset);
                    count++;
                }

                return count;
            }
        }, async () =>
        {
            Console.WriteLine(pool.DebugState);
            file.Dispose();
            await pool.DisposeAsync();
        });
    }

    private static Setup NetRandom(int depth)
    {
        SafeFileHandle handle = Handles.Open(s_data, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, FileOptions.Asynchronous | NoBuffering);
        return new Setup(() =>
        {
            long n = Harness.WaitFor(Task.WhenAll(Enumerable.Range(0, depth).Select(Reader))).Sum();
            return (n, n * Small);

            async Task<long> Reader(int w)
            {
                await Task.Yield();
                using RingMemory memory = RingMemory.Allocate(Small);
                long[] offsets = s_offsets;
                int stride = offsets.Length / depth;
                int start = w * stride, i = 0;
                long count = 0;
                while (!Expired)
                {
                    for (int k = 0; k < 16; k++)
                    {
                        long offset = offsets[start + i];
                        i = i + 1 == stride ? 0 : i + 1;
                        await RandomAccess.ReadAsync(handle, memory.Memory, offset);
                        Verify(memory.GetSpan(), offset);
                    }

                    count += 16;
                }

                return count;
            }
        }, () => Done(handle));
    }

    // ---- S2: sequential scan, 1 MiB x QD8, 8 GiB ---------------------------------------------------

    private static long ScanBytes => Math.Min(8L << 30, (long)Sizes.DataGiB << 30);

    private static void VerifyChunk(ReadOnlySpan<byte> chunk, long offset)
    {
        for (int b = 0; b < chunk.Length; b += Small)
            Verify(chunk[b..], offset + b);
    }

    private static Setup PullScan()
    {
        RingFile file = RingFile.Open(s_data);
        var ring = new PullRing(8, Large);
        return new Setup(() =>
        {
            long bytes = 0, n = 0;
            foreach (PullBlock chunk in ring.Scan(file, 0, ScanBytes))
            {
                VerifyChunk(chunk.Data, chunk.Offset);
                bytes += chunk.Data.Length;
                n++;
            }

            return (n, bytes);
        }, () => Done(ring, file));
    }

    private static Setup AsyncScan(bool onRing)
    {
        RingPool pool = NewPool(8, 8, Large);
        RingFile file = RingFile.Open(s_data, pool: pool);
        return new Setup(() =>
        {
            var result = onRing ? Harness.WaitFor(pool.Run(Consume)) : Harness.WaitFor(Consume().AsTask());
            return result;

            async ValueTask<(long, long)> Consume()
            {
                long bytes = 0, n = 0;
                await foreach (IoBlock chunk in file.ScanAsync(0, ScanBytes))
                {
                    VerifyChunk(chunk.Span, chunk.Offset);
                    bytes += chunk.Length;
                    n++;
                }

                return (bytes / Large, bytes); // per MiB, whatever the chunk size the scan chose
            }
        }, async () =>
        {
            file.Dispose();
            await pool.DisposeAsync();
        });
    }

    // ---- S8: one read at a time (dependent reads): latency --------------------------------------

    private static Setup PullLatency()
    {
        RingFile file = RingFile.Open(s_data);
        var ring = new PullRing(1, Small);
        var histogram = new Histogram();
        return new Setup(() =>
        {
            long n = 0;
            long[] offsets = s_offsets;
            while (!Expired)
            {
                long t0 = Stopwatch.GetTimestamp();
                foreach (PullBlock block in ring.Read(file, offsets.AsSpan((int)(n % offsets.Length), 1)))
                    Verify(block.Data, block.Offset);
                histogram.Record(Stopwatch.GetTimestamp() - t0);
                n++;
            }

            return (n, n * Small);
        }, () => Done(ring, file), histogram);
    }

    private static Setup AsyncLatency(RingPoolOptions options)
    {
        RingPool pool = NewPool(options);
        RingFile file = RingFile.Open(s_data, pool: pool);
        var histogram = new Histogram();
        return new Setup(() =>
        {
            long n = Harness.WaitFor(pool.Run(async () =>
            {
                long count = 0;
                long[] offsets = s_offsets;
                while (!Expired)
                {
                    long offset = offsets[count % offsets.Length];
                    long t0 = Stopwatch.GetTimestamp();
                    using (IoLease lease = await file.ReadAsync(offset, Small))
                        Verify(lease.Span, offset);
                    histogram.Record(Stopwatch.GetTimestamp() - t0);
                    count++;
                }

                return count;
            }));
            return (n, n * Small);
        }, async () =>
        {
            file.Dispose();
            await pool.DisposeAsync();
        }, histogram);
    }

    private static Setup NetLatency()
    {
        SafeFileHandle handle = Handles.Open(s_data, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, FileOptions.Asynchronous | NoBuffering);
        RingMemory memory = RingMemory.Allocate(Small);
        var histogram = new Histogram();
        return new Setup(() =>
        {
            long n = Harness.WaitFor(Task.Run(async () =>
            {
                long count = 0;
                long[] offsets = s_offsets;
                while (!Expired)
                {
                    long offset = offsets[count % offsets.Length];
                    long t0 = Stopwatch.GetTimestamp();
                    await RandomAccess.ReadAsync(handle, memory.Memory, offset);
                    Verify(memory.GetSpan(), offset);
                    histogram.Record(Stopwatch.GetTimestamp() - t0);
                    count++;
                }

                return count;
            }));
            return (n, n * Small);
        }, () => Done(handle, memory), histogram);
    }

    // =============================================================================================
    // compare a.json b.json
    // =============================================================================================

    /// <summary>
    /// A/B of two builds run in alternation (tools/ab.ps1, tools/linux/ab.sh): every JSON of each side is pooled,
    /// case by case and sample by sample. A difference counts only if it exceeds twice the combined standard
    /// deviation of the samples, on throughput and on CPU per operation separately. Prints a Markdown table.
    /// </summary>
    public static int Ab(string a, string b, string? output)
    {
        static Dictionary<string, (string Name, List<double> Throughput, List<double> Cpu, List<double> P50, List<double> P99)> Load(string dir)
        {
            var cases = new Dictionary<string, (string, List<double>, List<double>, List<double>, List<double>)>();
            foreach (string file in Directory.GetFiles(dir, "*.json").Order())
            {
                foreach (JsonElement c in JsonDocument.Parse(File.ReadAllText(file)).RootElement.GetProperty("Cases").EnumerateArray())
                {
                    string id = c.GetProperty("Id").GetString()!;
                    if (!cases.TryGetValue(id, out var entry))
                        cases[id] = entry = (c.GetProperty("Name").GetString()!, [], [], [], []);
                    foreach (JsonElement s in c.GetProperty("Samples").EnumerateArray())
                    {
                        entry.Item2.Add(s.GetProperty(IsBandwidth(id) ? "GBps" : "Iops").GetDouble());
                        entry.Item3.Add(s.GetProperty("TotalUsPerOp").GetDouble());
                    }

                    if (c.GetProperty("P50Us").GetDouble() > 0)
                    {
                        entry.Item4.Add(c.GetProperty("P50Us").GetDouble());
                        entry.Item5.Add(c.GetProperty("P99Us").GetDouble());
                    }
                }
            }

            return cases;
        }

        var left = Load(a);
        var right = Load(b);
        if (left.Count == 0 || right.Count == 0)
        {
            Console.Error.WriteLine($"no results in {(left.Count == 0 ? a : b)}");
            return 1;
        }

        var sb = new System.Text.StringBuilder();
        sb.AppendLine(CultureInfo.InvariantCulture, $"A = `{a}` ({left.Values.First().Throughput.Count} samples per case), B = `{b}` ({right.Values.First().Throughput.Count}). Verdict: the difference exceeds twice the combined standard deviation.");
        sb.AppendLine();
        sb.AppendLine("| Case | A | B | B/A | Throughput | A µs/op | B µs/op | B/A | CPU per op | p50 A / B µs |");
        sb.AppendLine("|---|---:|---:|---:|---|---:|---:|---:|---|---:|");
        int better = 0, worse = 0;
        foreach ((string id, var x) in left)
        {
            if (!right.TryGetValue(id, out var y))
                continue;
            (double ta, double tsa) = MeanSd(x.Throughput);
            (double tb, double tsb) = MeanSd(y.Throughput);
            (double ca, double csa) = MeanSd(x.Cpu);
            (double cb, double csb) = MeanSd(y.Cpu);
            bool throughput = Math.Abs(tb - ta) > 2 * Math.Sqrt(tsa * tsa + tsb * tsb);
            bool cpu = Math.Abs(cb - ca) > 2 * Math.Sqrt(csa * csa + csb * csb);
            string tVerdict = !throughput ? "noise" : tb > ta ? "**B faster**" : "**B slower**";
            string cVerdict = !cpu ? "noise" : cb < ca ? "**B cheaper**" : "**B costlier**";
            better += (throughput && tb > ta ? 1 : 0) + (cpu && cb < ca ? 1 : 0);
            worse += (throughput && tb < ta ? 1 : 0) + (cpu && cb > ca ? 1 : 0);
            string Format(double v, double sd) => IsBandwidth(id) ? $"{v:F2} ±{sd:F2} GB/s" : $"{v / 1000:#,0.#}K ±{sd / 1000:#,0.#}K";
            string p50 = x.P50.Count > 0 && y.P50.Count > 0 ? $"{x.P50.Average():F0} / {y.P50.Average():F0}" : "";
            sb.AppendLine(CultureInfo.InvariantCulture,
                $"| `{id}` {x.Name} | {Format(ta, tsa)} | {Format(tb, tsb)} | {tb / ta:F2}x | {tVerdict} | {ca:F1} ±{csa:F1} | {cb:F1} ±{csb:F1} | {cb / ca:F2}x | {cVerdict} | {p50} |");
        }

        sb.AppendLine();
        sb.AppendLine(CultureInfo.InvariantCulture, $"{better} significant gain(s), {worse} significant loss(es).");
        string text = sb.ToString();
        Console.Write(text);
        if (output is not null)
            File.WriteAllText(output, text);
        return 0;
    }

    public static void Compare(string a, string b)
    {
        static Dictionary<string, JsonElement> Load(string path) =>
            JsonDocument.Parse(File.ReadAllText(path)).RootElement.GetProperty("Cases").EnumerateArray()
                .ToDictionary(c => c.GetProperty("Id").GetString()!, c => c);

        var left = Load(a);
        var right = Load(b);
        Console.WriteLine($"{"id",-22} {"A total µs/op",16} {"B total µs/op",16} {"B/A",7}  verdict");
        foreach ((string id, JsonElement x) in left)
        {
            if (!right.TryGetValue(id, out JsonElement y))
                continue;
            double ma = x.GetProperty("TotalUsPerOp").GetDouble(), sa = x.GetProperty("TotalUsPerOpSd").GetDouble();
            double mb = y.GetProperty("TotalUsPerOp").GetDouble(), sb = y.GetProperty("TotalUsPerOpSd").GetDouble();
            bool significant = Math.Abs(mb - ma) > 2 * Math.Sqrt(sa * sa + sb * sb);
            string verdict = !significant ? "noise" : mb < ma ? "B cheaper" : "B costlier";
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
                $"{id,-22} {ma,9:F2} ±{sa,4:F2} {mb,9:F2} ±{sb,4:F2} {mb / ma,7:F3}  {verdict}"));
        }
    }
}
