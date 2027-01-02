using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text.Json;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

/// <summary>
/// The inner loop (≤ 2 min): per-operation CPU cost of each execution model, measured in exact cycles
/// plus DPC/ISR time, 5 alternating repetitions. Every default of the library
/// was chosen with it (docs/rings/benchmarks.md). <c>bench quick [--reps 5] [--seconds 2] [--filter id] [--out file.json]</c>
/// </summary>
internal static partial class Quick
{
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
    private static double s_seconds;
    private static long s_deadline;
    private static bool Expired => Stopwatch.GetTimestamp() > s_deadline;

    /// <summary>Prints every case id and name.</summary>
    public static void ListCases()
    {
        foreach (QuickCase c in Cases())
            Console.WriteLine($"{c.Id,-24} {c.Name}");
    }

    private static readonly string[] s_default = ["f0.", "s1.", "s2.", "s8."];

    /// <summary>
    /// The cases whose id starts with one of the comma-separated prefixes of <paramref name="filter"/>; a prefix that ends
    /// with '$' names one case exactly ("i.load.c1.ring$" is that case alone, not also "i.load.c1.ring.tp").
    /// </summary>
    private static QuickCase[] Select(string? filter) => Cases().Where(c => (filter is null
        ? s_default.Any(p => c.Id.StartsWith(p))
        : filter.Split(',', StringSplitOptions.RemoveEmptyEntries).Any(p => p.EndsWith('$')
            ? c.Id.Equals(p[..^1], StringComparison.OrdinalIgnoreCase)
            : c.Id.StartsWith(p, StringComparison.OrdinalIgnoreCase))) && (OperatingSystem.IsWindows() || !IsWindowsOnly(c.Id))).ToArray();

    /// <returns>Process exit code: 2 when no case matches the filter.</returns>
    public static int Run(string dir, int reps, double seconds, string? filter, string? output)
    {
        ApplyTuning();
        QuickCase[] cases = Select(filter);
        if (cases.Length == 0)
        {
            Console.Error.WriteLine($"no quick case id starts with '{filter}' (list them with: Evariops.IO.Rings.Bench cases)");
            return 2;
        }

        s_seconds = seconds;
        if (s_rawDevice is { } raw)
        {
            // A block device that keeps no data (null_blk with memory_backed=0): the reads are not verified
            s_data = raw.Path;
            Log($"raw device {raw.Path}, {raw.Bytes >> 30} GiB: reads are not verified");
            s_offsets = TestData.RandomBlockOffsets(raw.Bytes, 4 << 20, seed: 11);
        }
        else
        {
            s_data = Path.Combine(dir, "data-uncached.bin");
            Log("checking the data files and generating random offsets (no disk activity yet)");
            TestData.Ensure(s_data, (long)Sizes.DataGiB << 30);
            s_offsets = TestData.RandomBlockOffsets(new FileInfo(s_data).Length, 4 << 20, seed: 11);
        }

        s_write = Path.Combine(dir, "write-uncached.bin");
        bool Wants(params string[] prefixes) => filter is not null && filter.Split(',').Any(f => prefixes.Any(p => f.StartsWith(p)));
        if (filter is null || Wants("iocp", "def", "i.", "linux", "commit", "append", "adaptive", "starved", "gc", "cdm", "m."))
        {
            TestData.Ensure(s_write, (long)Sizes.WriteGiB << 30);
            s_writeOffsets = TestData.RandomBlockOffsets((long)Sizes.WriteGiB << 30, 2 << 20, seed: 12);
        }

        s_stream = Path.Combine(dir, "stream.bin");
        if (Wants("stream", "i.", "def", "starved"))
            TestData.Ensure(s_stream, StreamBytes);

        // The "m." cases: copies for the standard ways, which go through the system cache (NTFS serializes uncached I/O
        // on a file that has a cache section), and the files of the commits
        s_dataCached = Path.Combine(dir, "data-cached.bin");
        s_writeCached = Path.Combine(dir, "write-cached.bin");
        s_walCached = Path.Combine(dir, "wal-cached.bin");
        s_walUncached = Path.Combine(dir, "wal-uncached.bin");
        if (Wants("m.") && s_rawDevice is null)
        {
            TestData.Ensure(s_dataCached, (long)Sizes.DataGiB << 30);
            s_everyBlock = TestData.RandomBlockOffsets((long)Sizes.DataGiB << 30, int.MaxValue, seed: 11);
            TestData.Ensure(s_writeCached, (long)Sizes.WriteGiB << 30);
        }

        if (s_rawDevice is null && cases.Any(c => c.Id.StartsWith("m.warm.")))
            PrepareWarm(dir);

        if (Wants("m.cm", "w.journal"))
        {
            TestData.Ensure(s_walCached, WalBytes);
            TestData.Ensure(s_walUncached, WalBytes);
        }

        StartWatchdog(seconds);

        Log($"Evariops.IO.Rings quick | {reps} reps x {seconds}s | cycle counter {Cpu.CyclesPerSecond / 1e9:F3} GHz | measuring idle noise (2 s)");
        double idle = Cpu.IdleCores(TimeSpan.FromSeconds(1));
        var busy = Cpu.BusyProcesses(TimeSpan.FromSeconds(1));
        string noise = string.Join(", ", busy.Select(b => $"{b.Name} {b.Cores:F1}"));
        Console.WriteLine($"noise gate: idle machine load {idle:F2} cores{(idle > 0.5 ? "  ** NOISY: results less reliable **" : "")}{(busy.Count > 0 ? $" ({noise})" : "")}\n");

        var samples = cases.ToDictionary(c => c.Id, _ => new List<Sample>());
        var counters = cases.ToDictionary(c => c.Id, _ => new List<Dictionary<string, double>>());
        var latencies = cases.ToDictionary(c => c.Id, _ => new Histogram());

        // The first case of a process would also pay for compiling the code its continuations run: every ring waits for
        // the JIT at once, each counts an overrun and stops running continuations inline for 100 times as long. One
        // unmeasured run of that case absorbs it (Linux, 256 callers with leases: 487K to 665K reads/s and 14 to 17
        // overruns as the first case of a process, 757K to 883K and 1 to 4 after another case). Since compilations are no
        // longer charged (10 December), a cold first case reads as much as a warm one on Linux (1.26M to 1.33M against 1.25M
        // to 1.35M) and 4 % less on Windows: the warm-up stays, for the 4 %.
        // EVARIOPS_IO_RINGS_BENCH_COLD=1: no warm-up, the first case is measured as a process starts (the cold start)
        if (Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_BENCH_COLD") != "1")
        {
            RunCase(cases[0], $"warm-up {cases[0].Id}");
            s_counters = null;
            s_allocatedPerOp = null;
            Log($"{s_currentCase,-30} (not measured)");
        }

        for (int rep = 0; rep < reps; rep++)
        {
            IEnumerable<QuickCase> order = rep % 2 == 0 ? cases : cases.Reverse();
            foreach (QuickCase c in order)
            {
                (Sample sample, Setup setup) = RunCase(c, $"rep {rep + 1}/{reps} {c.Id}");
                if (s_allocatedPerOp is double allocated)
                    (s_counters ??= [])["AllocatedBytesPerOp"] = allocated;
                s_allocatedPerOp = null;
                if (s_counters is { } recorded)
                    counters[c.Id].Add(recorded);
                s_counters = null;
                samples[c.Id].Add(sample);
                if (setup.Latency is { } h)
                    latencies[c.Id].Merge(h);
                string throughput = IsBandwidth(c.Id) ? $"{sample.GBps:F2} GB/s" : $"{sample.Iops:N0} IOPS";
                Log($"{s_currentCase,-30} {throughput,14}  {sample.TotalUsPerOp,7:F2} µs/op  {sample.TotalCores,5:F2} cores  ({sample.Seconds:F1} s)");
            }
        }

        (Sample, Setup) RunCase(QuickCase c, string label)
        {
            TestData.PurgeCache(s_data);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            s_currentPool = null;
            s_currentCase = label;
            s_currentCaseId = c.Id;
            s_phase = "setup";
            s_phaseStart = Stopwatch.GetTimestamp();
            Setup setup = c.Prepare();
            SettleRings();
            s_phase = "run";
            s_phaseStart = Stopwatch.GetTimestamp();
            s_deadline = s_phaseStart + (long)(Stopwatch.Frequency * seconds);
            Sample sample = Meter.Measure(setup.Body);
            s_phase = "cleanup";
            s_phaseStart = Stopwatch.GetTimestamp();
            Harness.WaitFor(setup.Cleanup().AsTask());
            s_trace?.Dispose();
            s_trace = null;
            if (s_overrunTally?.TakeSummary() is { Length: > 0 } overran)
                Console.WriteLine($"           overruns by method: {overran}");
            s_phase = "idle";
            return (sample, setup);
        }

        Console.WriteLine("\n");
        Console.WriteLine($"{"id",-22} {"case",-58} {"IOPS / GB/s",14} {"proc µs/op",13} {"+DPC µs/op",11} {"= total",13} {"cores",6} {"p50/p99/p99.9/max µs",26}");
        var report = new List<object>();
        foreach (QuickCase c in cases)
        {
            List<Sample> s = samples[c.Id];
            (double total, double totalSd) = MeanSd(s.Select(x => x.TotalUsPerOp));
            (double proc, double procSd) = MeanSd(s.Select(x => x.ProcessUsPerOp));
            (double dpc, _) = MeanSd(s.Select(x => x.DpcUsPerOp));
            (double iops, _) = MeanSd(s.Select(x => x.Iops));
            (double gbps, _) = MeanSd(s.Select(x => x.GBps));
            (double cores, _) = MeanSd(s.Select(x => x.TotalCores));
            Histogram h = latencies[c.Id];
            string throughput = IsBandwidth(c.Id) ? $"{gbps:F2} GB/s" : $"{iops,10:N0}";
            string lat = h.Count > 0 ? $"{h.PercentileMicroseconds(50):F0}/{h.PercentileMicroseconds(99):F0}/{h.PercentileMicroseconds(99.9):F0}/{h.PercentileMicroseconds(100):F0}" : "";
            Console.WriteLine($"{c.Id,-22} {c.Name,-58} {throughput,14} {proc,7:F2} ±{procSd,4:F2} {dpc,10:F2} {total,7:F2} ±{totalSd,4:F2} {cores,6:F2} {lat,26}");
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
                Cores = cores,
                P50Us = h.Count > 0 ? h.PercentileMicroseconds(50) : 0,
                P99Us = h.Count > 0 ? h.PercentileMicroseconds(99) : 0,
                P999Us = h.Count > 0 ? h.PercentileMicroseconds(99.9) : 0,
                MaxUs = h.Count > 0 ? h.PercentileMicroseconds(100) : 0,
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
    private static string s_currentCaseId = "";

    /// <summary>The trace of the regulation of the case running now (EVARIOPS_IO_RINGS_BENCH_TRACE), or null.</summary>
    private static RegulationTraceWriter? s_trace;
    private static volatile string s_phase = "idle";
    private static long s_phaseStart;
    private static volatile RingPool? s_currentPool;
    private static Dictionary<string, double>? s_counters;
    private static double? s_allocatedPerOp; // bytes the process allocated per operation during the last window (Window)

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
        while (root is not null && !File.Exists(Path.Combine(root, "Evariops.IO.slnx")))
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

    /// <summary>
    /// Every case, by family (the id's first segment). Without a filter, quick runs the cost family: f0, s1, s2 and
    /// s8. The others run on request with --filter (docs/rings/benchmarks.md lists them).
    /// </summary>
    private static IEnumerable<QuickCase> Cases()
    {
        // ---- cost: CPU per operation of each way to call the ring (F0 null device, S1 random reads, S2 scan, S8 dependent reads)
        RingPoolOptions s1 = One(Depth, Depth, Small);
        yield return new("f0.async", "F0 null device, 4 KiB writes QD128 · async on the ring, 128 tasks", () => AsyncNul(One(Depth, 0, Small)));
        yield return new("s1.async.tasks", "S1 random 4 KiB reads QD128 · async on the ring, 128 tasks", () => AsyncRandomTasks(external: false, s1));
        foreach (int rings in new[] { 1, 2, 4, 8, 16 })
            yield return new($"s1.rings.{rings}", $"S1 random 4 KiB reads QD128 per ring · {rings} code ring(s), 128 tasks each", () => AsyncRandomRings(rings, lease: true));
        foreach (int rings in new[] { 1, 4, 8 })
            yield return new($"s1.memrings.{rings}", $"S1 random 4 KiB reads QD128 per ring into RingMemory · {rings} code ring(s), 128 tasks each", () => AsyncRandomRings(rings, lease: false));
        yield return new("s1.async.many", "S1 random 4 KiB reads QD128 · ReadManyAsync on the ring", () => AsyncReadMany(onRing: true));
        yield return new("s1.async.many.ext", "S1 random 4 KiB reads QD128 · ReadManyAsync off the ring", () => AsyncReadMany(onRing: false));
        yield return new("s1.async.ext", "S1 random 4 KiB reads QD128 · 128 tasks off the ring (thread pool)", () => AsyncRandomTasks(external: true, s1));
        yield return new("s1.net", "S1 random 4 KiB reads QD128 · RandomAccess.ReadAsync unbuffered", () => NetRandom(Depth));
        yield return new("s2.async", "S2 scan in 1 MiB chunks QD8 · ScanAsync on the ring", () => AsyncScan(onRing: true));
        yield return new("s2.async.ext", "S2 scan in 1 MiB chunks QD8 · ScanAsync off the ring", () => AsyncScan(onRing: false));
        yield return new("s8.async", "S8 dependent reads QD1 · async on the ring", () => AsyncLatency(One(4, 4, Small)));
        yield return new("s8.net", "S8 dependent reads QD1 · RandomAccess.ReadAsync unbuffered", () => NetLatency());

        // ---- rings: a total queue depth of 128 to 512 spread over rings
        foreach ((int rings, int depth) in new[] { (4, 64), (8, 32), (16, 32), (32, 16) })
            yield return new($"rings.r{rings}", $"S1 · {rings} rings x QD{depth}, async on the ring", () => AsyncMultiRing(rings, depth));
        yield return new("rings.net", "S1 · RandomAccess.ReadAsync unbuffered QD512", () => NetRandom(512));

        // ---- iocp: the I/O ring against overlapped I/O and a private completion port, in the same execution model
        yield return new("iocp.read.ring.1x128", "random reads · 1 ring x QD128 (async on the ring)", () => AsyncMultiRing(1, 128));
        yield return new("iocp.read.iocp.1x128", "random reads · 1 thread x QD128, ReadFile + IOCP", () => Iocp(write: false, 1, 128));
        yield return new("iocp.read.ring.32x16", "random reads · 32 rings x QD16", () => AsyncMultiRing(32, 16));
        yield return new("iocp.read.iocp.32x16", "random reads · 32 threads x QD16, ReadFile + IOCP", () => Iocp(write: false, 32, 16));
        yield return new("iocp.write.ring.32x1", "random writes · 32 rings x QD1", () => AsyncMultiRingWrite(32, 1));
        yield return new("iocp.write.iocp.32x1", "random writes · 32 threads x QD1, WriteFile + IOCP", () => Iocp(write: true, 32, 1));
        yield return new("iocp.write.sync.32", "random writes · 32 threads, RandomAccess.Write unbuffered", () => SyncWrite(32));
        yield return new("iocp.write.ring.32x1.h", "random writes · 32 rings x QD1, one handle per ring", () => AsyncMultiRingWrite(32, 1, handlePerRing: true));
        yield return new("iocp.write.ring.8x4", "random writes · 8 rings x QD4", () => AsyncMultiRingWrite(8, 4));
        yield return new("iocp.write.ring.8x4.h", "random writes · 8 rings x QD4, one handle per ring", () => AsyncMultiRingWrite(8, 4, handlePerRing: true));
        yield return new("iocp.write.iocp.8x4", "random writes · 8 threads x QD4, WriteFile + IOCP", () => Iocp(write: true, 8, 4));
        yield return new("iocp.write.ring.1x128", "random writes · 1 ring x QD128", () => AsyncMultiRingWrite(1, 128));
        yield return new("iocp.write.iocp.1x128", "random writes · 1 thread x QD128, WriteFile + IOCP", () => Iocp(write: true, 1, 128));

        // ---- pages: 16 contiguous pages into 16 separate page buffers (a database buffer pool's read)
        yield return new("pages.x16", "16 contiguous pages · 16 reads of 4 KiB", () => PageReads(PageMode.Separate));
        yield return new("pages.scatter", "16 contiguous pages · 1 scatter read", () => PageReads(PageMode.Scatter));
        yield return new("pages.copy", "16 contiguous pages · 1 read of 64 KiB + 16 copies", () => PageReads(PageMode.Copy));

        // ---- stream: Stream adapters, a whole 8 GiB file read sequentially into Stream.Null (cold cache)
        yield return new("stream.ring.copy", "whole file into Stream.Null · RingStream.CopyToAsync, thread pool", () => StreamRead(StreamMode.RingCopy));
        yield return new("stream.ring.copy.onring", "whole file into Stream.Null · RingStream.CopyToAsync on the ring", () => StreamRead(StreamMode.RingCopyOnRing));
        yield return new("stream.ring.read", "whole file into Stream.Null · RingStream.ReadAsync 80 KiB, thread pool", () => StreamRead(StreamMode.RingRead));
        yield return new("stream.fs.copy", "whole file into Stream.Null · FileStream.CopyToAsync (async, sequential scan)", () => StreamRead(StreamMode.FileCopy));
        yield return new("stream.fs.copy1m", "whole file into Stream.Null · FileStream.CopyToAsync 1 MiB buffer", () => StreamRead(StreamMode.FileCopy1M));
        yield return new("stream.fs.read", "whole file into Stream.Null · FileStream.ReadAsync 80 KiB (async, sequential scan)", () => StreamRead(StreamMode.FileRead));

        foreach (QuickCase c in IntegrationCases())
            yield return c;
        foreach (QuickCase c in DefaultsCases())
            yield return c;
        foreach (QuickCase c in CommitCases())
            yield return c;
        foreach (QuickCase c in AdaptiveCases())
            yield return c;
        foreach (QuickCase c in ResilienceCases())
            yield return c;
        foreach (QuickCase c in FileCases())
            yield return c;
        foreach (QuickCase c in LinuxCases())
            yield return c;
        foreach (QuickCase c in ConsumerCases())
            yield return c;
        foreach (QuickCase c in CdmCases())
            yield return c;
        foreach (QuickCase c in MethodCases())
            yield return c;
        foreach (QuickCase c in WitnessCases())
            yield return c;
        foreach (QuickCase c in ChaseCases())
            yield return c;
    }

    private static RingPoolOptions One(int depth, int buffers, int bufferSize) =>
        new() { Rings = 1, Depth = depth, Buffers = buffers, BufferSize = bufferSize };

    private static RingPool NewPool(RingPoolOptions options)
    {
        if (s_continuations is { } forced && options.ExternalContinuations == new RingPoolOptions().ExternalContinuations)
            options = options.With(forced); // cases that name a mode (.tp, .resume) keep it
        options = WithForcedOptions(options);
        if (s_shift > 0)
            s_shiftObject = new byte[s_shift]; // the pool's own allocations land that much further (layout modes)
        var pool = new RingPool(options);
        s_currentPool = pool;
        if (s_trace is not null || (s_trace = RegulationTraceWriter.Open(s_currentCaseId, s_currentCase)) is not null)
            s_trace.Attach(pool);
        return pool;
    }

    /// <summary>
    /// EVARIOPS_IO_RINGS_BENCH_OPTIONS="Name=value;Name=value": internal options of the pool set for every case (the
    /// same build measures several variants of an option in alternation), and constants of the library (Tuning), set
    /// once before the first pool (<see cref="ApplyTuning"/>). Unknown names fail the run.
    /// </summary>
    private static RingPoolOptions WithForcedOptions(RingPoolOptions options)
    {
        string? forced = Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_BENCH_OPTIONS");
        if (string.IsNullOrWhiteSpace(forced))
            return options;
        RingPoolOptions copy = options with { };
        foreach (string pair in forced.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            string[] parts = pair.Split('=', 2, StringSplitOptions.TrimEntries);
            System.Reflection.PropertyInfo? property = typeof(RingPoolOptions).GetProperty(parts[0],
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic);
            if (property is null)
                continue; // a constant of the library (ApplyTuning)
            Type type = property.PropertyType;
            object value = type.IsEnum ? Enum.Parse(type, parts[1], ignoreCase: true)
                : type == typeof(TimeSpan) ? TimeSpan.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture)
                : Convert.ChangeType(parts[1], type, System.Globalization.CultureInfo.InvariantCulture);
            property.SetValue(copy, value);
        }

        return copy;
    }

    /// <summary>
    /// The names of EVARIOPS_IO_RINGS_BENCH_OPTIONS that are constants of the library (fields of Tuning) rather than
    /// options of the pool: set as AppContext data, which the library reads once, before anything here touches it.
    /// </summary>
    private static void ApplyTuning()
    {
        string? forced = Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_BENCH_OPTIONS");
        if (string.IsNullOrWhiteSpace(forced))
            return;
        var applied = new List<string>();
        foreach (string pair in forced.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            string[] parts = pair.Split('=', 2, StringSplitOptions.TrimEntries);
            const System.Reflection.BindingFlags any = System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic;
            if (typeof(RingPoolOptions).GetProperty(parts[0], any | System.Reflection.BindingFlags.Instance) is not null)
                continue;
            if (typeof(Tuning).GetField(parts[0], any | System.Reflection.BindingFlags.Static) is null || parts.Length < 2)
                throw new ArgumentException($"EVARIOPS_IO_RINGS_BENCH_OPTIONS: no option nor constant {parts[0]}");
            double.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture); // fails the run here rather than in a ring
            AppContext.SetData("Evariops.IO.Rings.Tuning." + parts[0], parts[1]);
            applied.Add($"{parts[0]}={parts[1]}");
        }

        if (applied.Count > 0)
            Log($"constants of the library set: {string.Join(", ", applied)}");
    }

    /// <summary>
    /// EVARIOPS_IO_RINGS_BENCH_CONTINUATIONS=ThreadPool|Adaptive|Inline: where awaiters without a ring context resume,
    /// for every case that leaves it to the default. The same build then measures the cases under another default.
    /// </summary>
    private static readonly ExternalContinuations? s_continuations =
        Enum.TryParse(Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_BENCH_CONTINUATIONS"), ignoreCase: true, out ExternalContinuations mode) ? mode : null;

    private static RingPool NewPool(int depth, int buffers, int bufferSize) => NewPool(One(depth, buffers, bufferSize));

    /// <summary>EVARIOPS_IO_RINGS_BENCH_SHIFT=bytes: an allocation of that size right before each pool (layout modes).</summary>
    private static readonly int s_shift = int.TryParse(Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_BENCH_SHIFT"), out int shift) ? shift : 0;
#pragma warning disable IDE0052 // never read: it only has to stay where it is
    private static byte[]? s_shiftObject;
#pragma warning restore IDE0052

    /// <summary>
    /// EVARIOPS_IO_RINGS_BENCH_RAW_DEVICE=/dev/name:GiB: the random reads go to that block device instead of the data
    /// file, unverified. For a device that keeps no data, where a case measures the library and the kernel only.
    /// </summary>
    private static readonly (string Path, long Bytes)? s_rawDevice =
        Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_BENCH_RAW_DEVICE") is { Length: > 0 } spec && spec.LastIndexOf(':') is int colon and > 0
            ? (spec[..colon], long.Parse(spec[(colon + 1)..], System.Globalization.CultureInfo.InvariantCulture) << 30)
            : null;

    private static readonly bool s_verify = s_rawDevice is null;

    private static void Verify(ReadOnlySpan<byte> block, long offset)
    {
        if (!s_verify)
            return;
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

    /// <summary>F0 async. Linux: /dev/null, whose writes io_uring completes while it submits them (the floor of the Linux path).</summary>
    private static Setup AsyncNul(RingPoolOptions options)
    {
        RingPool pool = NewPool(options);
        RingFile nul = RingFile.Open(!OperatingSystem.IsWindows() ? "/dev/null" : @"\\.\NUL", FileMode.Open, FileAccess.Write, FileShare.ReadWrite, buffered: true, pool: pool);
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

    private static Setup AsyncRandomTasks(bool external, RingPoolOptions options)
    {
        RingPool pool = NewPool(options);
        RingFile file = RingFile.Open(s_data, pool: pool);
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

    /// <summary>
    /// S1 on several rings: the throughput ceiling of the library, each code ring running 128 readers of leased 4 KiB
    /// blocks (the shape of fio's jobs at QD128, one per ring).
    /// </summary>
    private static Setup AsyncRandomRings(int rings, bool lease)
    {
        RingPool pool = NewPool(new RingPoolOptions { Rings = rings, Depth = Depth, Buffers = Depth, BufferSize = Small });
        RingFile file = RingFile.Open(s_data, pool: pool);
        return new Setup(() =>
        {
            var perRing = new Task<long>[rings];
            for (int r = 0; r < rings; r++)
            {
                int ring = r;
                perRing[r] = pool.Run(async () =>
                {
                    var tasks = new Task<long>[Depth];
                    for (int w = 0; w < Depth; w++)
                        tasks[w] = Reader(ring * Depth + w);
                    long total = 0;
                    foreach (Task<long> t in tasks)
                        total += await t;
                    return total;
                });
            }

            long n = Harness.WaitFor(Task.WhenAll(perRing)).Sum();
            return (n, n * Small);

            async Task<long> Reader(int w)
            {
                long[] offsets = s_offsets;
                int stride = offsets.Length / (Depth * rings);
                int start = w * stride, i = 0;
                long count = 0;
                using RingMemory? memory = lease ? null : RingMemory.Allocate(Small);
                while (!Expired)
                {
                    for (int k = 0; k < 16; k++)
                    {
                        long offset = offsets[start + i];
                        i = i + 1 == stride ? 0 : i + 1;
                        if (memory is null)
                        {
                            using IoLease block = await file.ReadAsync(offset, Small);
                            Verify(block.Span, offset);
                        }
                        else
                        {
                            await file.ReadAsync(offset, memory.Memory);
                            Verify(memory.Memory.Span, offset);
                        }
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

    // One ring per core, each ring runs its own QD-deep set of readers on its own slice of offsets.
    private static Setup AsyncMultiRing(int rings, int depth)
    {
        RingPool pool = NewPool(new RingPoolOptions { Rings = rings, Depth = depth, Buffers = depth, BufferSize = Small });
        RingFile file = RingFile.Open(s_data, pool: pool);
        long[] offsets = s_offsets;
        int workers = rings * depth;
        return new Setup(() =>
        {
            long total = 0;
            Harness.WaitFor(pool.ForEachRing(async ring =>
            {
                var tasks = new Task<long>[depth];
                for (int w = 0; w < depth; w++)
                    tasks[w] = Reader(file, ring * depth + w, workers);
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
            file.Dispose();
            await pool.DisposeAsync();
        });
    }

    private static bool IsBandwidth(string id) => IsCdmBandwidth(id) || id.StartsWith("m.sr.") || id.StartsWith("m.sw.") || id.StartsWith("m.sc.") || id.StartsWith("s2") || id.StartsWith("stream.") || id.StartsWith("i.scan") || id.StartsWith("def.scan") || id.StartsWith("def.writer") || id.StartsWith("def.create");

    // ---- Stream adapters ------------------------------------------------------------------------

    private static long StreamBytes => (long)Sizes.StreamGiB << 30;

    private enum StreamMode { RingCopy, RingCopyOnRing, RingRead, FileCopy, FileCopy1M, FileRead }

    private static Setup StreamRead(StreamMode mode)
    {
        TestData.PurgeCache(s_stream);
        bool ring = mode is StreamMode.RingCopy or StreamMode.RingCopyOnRing or StreamMode.RingRead;
        RingPool? pool = ring ? NewPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = Large }) : null;
        Stream stream = ring
            ? RingFile.Open(s_stream, pool: pool).CreateReadStream(leaveOpen: false)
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

    private static Setup AsyncMultiRingWrite(int rings, int depth, bool handlePerRing = false)
    {
        RingPool pool = NewPool(new RingPoolOptions { Rings = rings, Depth = depth, Buffers = 0, BufferSize = Small });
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
            .Select(_ => Handles.OpenUnbuffered(s_write, FileMode.Open, FileAccess.Write, FileShare.ReadWrite)).ToArray();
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

    private static Setup NetRandom(int depth)
    {
        SafeFileHandle handle = Handles.OpenUnbuffered(s_data, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, FileOptions.Asynchronous);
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
        SafeFileHandle handle = Handles.OpenUnbuffered(s_data, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, FileOptions.Asynchronous);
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
    /// A/B of two builds run in alternation, each side's reports in a folder of its own: every JSON of each side is pooled,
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
        sb.AppendLine("| Case | A | B | B/A | Throughput | A µs/op | B µs/op | B/A | CPU per op | p50 A / B µs | p99 A µs | p99 B µs | B/A | p99 |");
        sb.AppendLine("|---|---:|---:|---:|---|---:|---:|---:|---|---:|---:|---:|---:|---|");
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
            // The p99 is one value per run (per JSON), not per sample: its spread is the spread between runs
            string p99a = "", p99b = "", p99Ratio = "", pVerdict = "";
            if (x.P99.Count > 0 && y.P99.Count > 0)
            {
                (double pa, double psa) = MeanSd(x.P99);
                (double pb, double psb) = MeanSd(y.P99);
                bool p99 = Math.Abs(pb - pa) > 2 * Math.Sqrt(psa * psa + psb * psb);
                p99a = $"{pa:F0} ±{psa:F0}";
                p99b = $"{pb:F0} ±{psb:F0}";
                p99Ratio = $"{pb / pa:F2}x";
                pVerdict = !p99 ? "noise" : pb < pa ? "**B shorter**" : "**B longer**";
                better += p99 && pb < pa ? 1 : 0;
                worse += p99 && pb > pa ? 1 : 0;
            }

            sb.AppendLine(CultureInfo.InvariantCulture,
                $"| `{id}` {x.Name} | {Format(ta, tsa)} | {Format(tb, tsb)} | {tb / ta:F2}x | {tVerdict} | {ca:F1} ±{csa:F1} | {cb:F1} ±{csb:F1} | {cb / ca:F2}x | {cVerdict} | {p50} | {p99a} | {p99b} | {p99Ratio} | {pVerdict} |");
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
