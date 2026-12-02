using System.Diagnostics;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace DiskRing.Bench;

// Integration scenarios ("i." cases): how a data-intensive application behaves when it consumes the library
// the way applications do, from thread-pool code, next to its own CPU work, under starvation and overload.
// Every case runs the same consumer code against the best .NET API (RandomAccess.ReadAsync, NoBuffering) and
// against DiskRing in its consumption modes, with the pool options an application gets by default.
//
// Shape of a case: the workload starts during setup and reaches a steady state; the measured body only
// counts what completes during the window; cleanup stops it.
internal static partial class Quick
{
    private enum Api
    {
        /// <summary>RandomAccess.ReadAsync on an asynchronous NoBuffering handle, caller memory.</summary>
        Net,

        /// <summary>DiskRing from the thread pool, leases (default options: adaptive resumption).</summary>
        Ring,

        /// <summary>DiskRing from the thread pool, leases, continuations always on the thread pool.</summary>
        RingTp,

        /// <summary>DiskRing from the thread pool, caller memory (default options).</summary>
        RingMem,

        /// <summary>DiskRing from the thread pool with ResumeCallersOnRing: callers move to the rings.</summary>
        RingResume,

        /// <summary>DiskRing with the callers started on the rings (ForEachRing).</summary>
        RingOnRing,
    }

    private enum Pressure
    {
        None,

        /// <summary>Every thread-pool worker is blocked (the textbook starvation: sync-over-async somewhere else in the app).</summary>
        Starved,

        /// <summary>The thread pool is saturated by CPU-bound work items of 2 ms.</summary>
        Busy,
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
        Api.Ring => "DiskRing leases (default)",
        Api.RingTp => "DiskRing leases, pool continuations",
        Api.RingMem => "DiskRing caller memory (default)",
        Api.RingResume => "DiskRing ResumeCallersOnRing",
        _ => "DiskRing callers on the rings",
    };

    private static IEnumerable<QuickCase> IntegrationCases()
    {
        Api[] all = [Api.Net, Api.Ring, Api.RingTp, Api.RingMem, Api.RingResume, Api.RingOnRing];
        Api[] modes = [Api.Net, Api.Ring, Api.RingTp, Api.RingResume, Api.RingOnRing];

        // I-1 / I-2: callers that await one 4K read at a time, from 1 (latency) to 4096 (throughput)
        foreach (int callers in new[] { 1, 16, 256, 4096 })
            foreach (Api api in all)
                yield return new($"i.load.c{callers}.{Id(api)}", $"I-1 {callers} caller{(callers == 1 ? "" : "s")} · {Name(api)}", () => Callers(api, callers));

        // I-3: CPU work on every block (a lookup: 5 µs, a decode: 50 µs, a heavy parse: 500 µs), 256 callers
        foreach (int work in new[] { 5, 50, 500 })
            foreach (Api api in modes)
                yield return new($"i.work.w{work}.{Id(api)}", $"I-3 256 callers, {work} µs of CPU per block · {Name(api)}", () => Callers(api, 256, work));

        // I-4: the rest of the application starves the thread pool while 64 callers read
        foreach (Api api in modes)
            yield return new($"i.starved.{Id(api)}", $"I-4 64 callers, thread pool starved · {Name(api)}", () => Callers(api, 64, pressure: Pressure.Starved));

        // I-5: the rest of the application keeps every thread-pool worker busy with CPU work
        foreach (Api api in modes)
            yield return new($"i.busy.{Id(api)}", $"I-5 64 callers, thread pool busy · {Name(api)}", () => Callers(api, 64, pressure: Pressure.Busy));

        // I-6: far more callers than the device can serve at once
        foreach (int callers in new[] { 10_000, 100_000 })
            foreach (Api api in new[] { Api.Net, Api.Ring, Api.RingResume })
                yield return new($"i.over.c{callers / 1000}k.{Id(api)}", $"I-6 {callers:N0} callers · {Name(api)}", () => Callers(api, callers));

        // I-9: callers that write one 4 KiB block at a time (no flush: the steady state of a write-heavy application)
        foreach (int callers in new[] { 1, 16, 256 })
            foreach (Api api in new[] { Api.Net, Api.RingMem, Api.RingOnRing })
                yield return new($"i.write.c{callers}.{Id(api)}", $"I-9 {callers} writer{(callers == 1 ? "" : "s")} · {(api == Api.Net ? "RandomAccess.WriteAsync NoBuffering" : Name(api))}", () => Callers(api, callers, write: true));

        // I-10: open loop on a pool of 4 rings (about 500K reads/s). Requests arrive at 1M per second whether or
        // not the previous ones are done: no limit, a queue limit (refusals are exceptions), and a caller that
        // looks at RingPool.Waiting before it starts a request
        yield return new("i.flood.free", "I-10 1M requests/s on 4 rings · no limit", () => Flood(1_000_000, queueLimit: 0, shed: false));
        yield return new("i.flood.limit", "I-10 1M requests/s on 4 rings · QueueLimit 256 per ring", () => Flood(1_000_000, queueLimit: 256, shed: false));
        yield return new("i.flood.shed", "I-10 1M requests/s on 4 rings · QueueLimit 256, caller sheds on Waiting", () => Flood(1_000_000, queueLimit: 256, shed: true));
        // I-8: one sequential reader of a whole file (1 MiB reads), alone and next to a busy thread pool
        foreach (Pressure pressure in new[] { Pressure.None, Pressure.Busy })
        {
            string p = pressure == Pressure.None ? "idle" : "busy";
            string label = pressure == Pressure.None ? "sequential read" : "sequential read, thread pool busy";
            yield return new($"i.scan.{p}.fs", $"I-8 {label} · FileStream.ReadAsync 1 MiB", () => Scans(ScanApi.FileStream, pressure));
            yield return new($"i.scan.{p}.ring.stream", $"I-8 {label} · RingStream.ReadAsync 1 MiB (default pool)", () => Scans(ScanApi.RingStream, pressure));
            yield return new($"i.scan.{p}.ring.scan", $"I-8 {label} · ScanAsync (default pool)", () => Scans(ScanApi.RingScan, pressure));
            yield return new($"i.scan.{p}.ring.scan1m", $"I-8 {label} · ScanAsync (16 x 1 MiB buffers)", () => Scans(ScanApi.RingScan, pressure, bigBuffers: true));
        }

        // Inline budget of the adaptive mode (x.budget.*): what a turn may spend in inline continuations
        foreach (int budget in new[] { 10, 25, 50, 100, 200, 400 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { InlineBudget = TimeSpan.FromMicroseconds(budget) };
            yield return new($"x.budget.b{budget}.c16", $"budget {budget} µs · 16 callers", () => Callers(Api.Ring, 16, tweak: tweak));
            yield return new($"x.budget.b{budget}.c256", $"budget {budget} µs · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"x.budget.b{budget}.w5", $"budget {budget} µs · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: tweak));
            yield return new($"x.budget.b{budget}.w50", $"budget {budget} µs · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: tweak));
            yield return new($"x.budget.b{budget}.busy", $"budget {budget} µs · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
        }

        // K-16: solo operations through a synchronous call (direct) or through the I/O ring
        foreach (bool direct in new[] { false, true })
        {
            string d = direct ? "direct" : "ring";
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { DirectIo = direct };
            yield return new($"x.k16.{d}.s8", $"K-16 {d} · dependent reads on a ring", () => AsyncLatency(One(4, 4, Small) with { DirectIo = direct }));
            yield return new($"x.k16.{d}.c1", $"K-16 {d} · 1 caller", () => Callers(Api.Ring, 1, tweak: tweak));
            yield return new($"x.k16.{d}.c16", $"K-16 {d} · 16 callers", () => Callers(Api.Ring, 16, tweak: tweak));
            yield return new($"x.k16.{d}.c256", $"K-16 {d} · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"x.k16.{d}.w5", $"K-16 {d} · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: tweak));
            yield return new($"x.k16.{d}.busy", $"K-16 {d} · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
        }

        // Number of rings of the default pool, for callers on the thread pool (x.rings.*)
        foreach (int rings in new[] { 8, 16, 24, 32 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { Rings = rings };
            yield return new($"x.rings.r{rings}.c16", $"{rings} rings · 16 callers", () => Callers(Api.Ring, 16, tweak: tweak));
            yield return new($"x.rings.r{rings}.c256", $"{rings} rings · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"x.rings.r{rings}.c4096", $"{rings} rings · 4096 callers", () => Callers(Api.Ring, 4096, tweak: tweak));
            yield return new($"x.rings.r{rings}.w5", $"{rings} rings · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: tweak));
            yield return new($"x.rings.r{rings}.w50", $"{rings} rings · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: tweak));
            yield return new($"x.rings.r{rings}.busy", $"{rings} rings · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
        }

        // I-7: synchronous code that blocks on asynchronous reads, on its own threads and on the thread pool
        foreach (bool onPool in new[] { false, true })
        {
            string where = onPool ? "pool" : "threads";
            string label = onPool ? "64 blocking loops on the thread pool" : "64 blocking threads";
            yield return new($"i.sync.{where}.net.sync", $"I-7 {label} · RandomAccess.Read (synchronous API)", () => Blocking(Api.Net, 64, onPool, syncApi: true));
            yield return new($"i.sync.{where}.net", $"I-7 {label} · RandomAccess.ReadAsync + .Result", () => Blocking(Api.Net, 64, onPool));
            yield return new($"i.sync.{where}.ring", $"I-7 {label} · DiskRing ReadAsync + .Result", () => Blocking(Api.RingMem, 64, onPool));
            yield return new($"i.sync.{where}.ring.resume", $"I-7 {label} · DiskRing ResumeCallersOnRing + .Result", () => Blocking(Api.RingResume, 64, onPool));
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

        public static Client Open(Api api, bool syncHandle = false, Func<RingPoolOptions, RingPoolOptions>? tweak = null, bool write = false, FileShare? share = null)
        {
            string path = write ? s_write : s_data;
            FileAccess access = write ? FileAccess.ReadWrite : FileAccess.Read;
            if (api == Api.Net)
            {
                FileOptions fileOptions = (syncHandle ? FileOptions.None : FileOptions.Asynchronous) | NoBuffering;
                return new Client(null, null, Handles.Open(path, FileMode.Open, access, FileShare.ReadWrite, fileOptions));
            }

            // What an application gets without tuning anything: the options of RingPool.Shared.
            var options = new RingPoolOptions { ResumeCallersOnRing = api == Api.RingResume };
            if (api == Api.RingTp)
                options = options with { ExternalContinuations = ExternalContinuations.ThreadPool };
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

    /// <summary>The measured window: count what completes while the workload is in its steady state.</summary>
    private static Setup Window(Workload load, Func<ValueTask> cleanup, Func<string>? note = null, int unit = 0)
    {
        long allocated = 0;
        var latency = new Histogram(); // filled by the cleanup, which the harness reads afterwards
        return new Setup(() =>
        {
            long allocated0 = GC.GetTotalAllocatedBytes();
            load.Measuring = true;
            long before = load.Total();
            Thread.Sleep(TimeSpan.FromSeconds(s_seconds));
            long n = load.Total() - before;
            load.Measuring = false;
            allocated = GC.GetTotalAllocatedBytes() - allocated0;
            if (unit > 0)
                return (Math.Max(n / unit, 1), n); // the workload counts bytes
            return (Math.Max(n, 1), n * Small);
        }, async () =>
        {
            latency.Merge(load.MergedLatency());
            if (s_currentPool is { } current)
            {
                Console.WriteLine($"           {string.Join(" | ", current.DebugState.Split('\n').Take(1).Select(l => System.Text.RegularExpressions.Regex.Match(l, @"ring \d+:.*?pool stalls [\d,]+").Value))}");
                RingPoolStatistics s = current.GetStatistics();
                double ops = Math.Max(1, s.Operations);
                long preemptions = current.Rings.Sum(r => r.Preemptions);
                Console.WriteLine($"           per op: kernel calls {s.KernelCalls / ops:F2}, sleeps {s.Sleeps / ops:F2}, wake-ups {s.Wakeups / ops:F3}, direct {s.DirectOperations / ops:P0}" +
                    $" | active rings {s.ActiveRings}/{current.RingCount} ({current.ActiveRingChanges} changes{(current.Contended ? ", contended" : "")}), wait timeouts {s.WaitTimeouts}, preemptions {preemptions:N0} | {current.Backend}");
            }
            using Process self = Process.GetCurrentProcess();
            Console.WriteLine($"           p99.9 {latency.PercentileMicroseconds(99.9):N0} µs, max {latency.PercentileMicroseconds(100):N0} µs | " +
                $"allocated {allocated / 1e6:F1} MB, working set {self.WorkingSet64 / 1e6:N0} MB, pool threads {ThreadPool.ThreadCount}{note?.Invoke()}");
            await cleanup();
        }, latency);
    }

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
            gate = new ManualResetEventSlim(false);
            for (int k = 0; k < 4096; k++)
                ThreadPool.UnsafeQueueUserWorkItem(static g => ((ManualResetEventSlim)g!).Wait(), gate);
            Thread.Sleep(300); // every worker has taken a blocker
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
            ScanApi.RingStream => ReadStream(load, file!.CreateReadStream(chunkSize: chunkSize)),
            _ => ReadScan(load, file!, chunkSize),
        });

        var background = new List<Task>();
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

        Thread.Sleep(300);
        return Window(load, async () =>
        {
            load.Stop = true;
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
            await foreach (IoBlock block in file.ScanAsync(chunkSize: chunkSize))
            {
                counts[0] += block.Length;
                if (load.Stop)
                    break;
            }
        }
    }

    // =============================================================================================
    // Synchronous code blocking on asynchronous reads
    // =============================================================================================

    private static Setup Blocking(Api api, int loops, bool onPool, bool syncApi = false, Func<RingPoolOptions, RingPoolOptions>? tweak = null)
    {
        Client client = Client.Open(api, syncHandle: syncApi, tweak: tweak);
        var load = new Workload(loops);
        var done = new List<Task>();
        for (int w = 0; w < loops; w++)
        {
            int worker = w;
            if (onPool)
            {
                done.Add(Task.Run(() => BlockingLoop(load, client, worker, loops, syncApi)));
            }
            else
            {
                var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                new Thread(() =>
                {
                    BlockingLoop(load, client, worker, loops, syncApi);
                    finished.SetResult();
                })
                { IsBackground = true, Name = $"blocking caller {w}" }.Start();
                done.Add(finished.Task);
            }
        }

        Thread.Sleep(500);
        return Window(load, async () =>
        {
            load.Stop = true;
            await Task.WhenAll(done);
            await client.DisposeAsync();
        });
    }

    private static void BlockingLoop(Workload load, Client client, int w, int loops, bool syncApi)
    {
        Histogram? latency = load.LatencyFor(w);
        // Synchronous code opens its own handle: a synchronous handle shared between threads serializes them.
        using SafeFileHandle? own = syncApi ? Handles.Open(s_data, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, NoBuffering) : null;
        using RingMemory memory = RingMemory.Allocate(Small);
        Memory<byte> block = memory.Memory;
        RingFile? file = client.File;
        long[] offsets = s_offsets;
        int stride = offsets.Length / loops;
        int start = w * stride, i = 0;
        long[] counts = load.Counts;
        int slot = w * 8;
        while (!load.Stop)
        {
            long offset = offsets[start + i];
            i = i + 1 == stride ? 0 : i + 1;
            long t0 = Stopwatch.GetTimestamp();
            if (syncApi)
                RandomAccess.Read(own!, block.Span, offset);
            else if (file is null)
                RandomAccess.ReadAsync(client.Handle!, block, offset).AsTask().GetAwaiter().GetResult();
            else
                file.ReadAsync(offset, block).AsTask().GetAwaiter().GetResult();
            Verify(block.Span, offset);
            if (latency is not null && load.Measuring)
                latency.Record(Stopwatch.GetTimestamp() - t0);
            counts[slot]++;
        }
    }
}
