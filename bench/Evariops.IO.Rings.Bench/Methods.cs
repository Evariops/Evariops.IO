using System.Diagnostics;
using System.IO.MemoryMappedFiles;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

// The detailed benchmark tables ("m." cases): the same workloads written with every standard .NET way to do them,
// without tuning; with a tuned .NET; and with the three modes of the library. Table 1 puts nothing after an await but
// the check of the block; table 2 ("m.work.") does some work after each read, to show what it costs in each mode.
//
// Standard ways use the API with the arguments it requires and nothing else: the system cache, a managed buffer, the
// default sharing (FileShare.ReadWrite where several writers open one file). They read and write their own copies of
// the files: on NTFS, uncached I/O on a file that has a cache section serializes. The tuned .NET, the library and the
// native tools go around the cache.
internal static partial class Quick
{
    /// <summary>How a flow does its I/O (docs/rings/performance-details.md describes each one).</summary>
    internal enum Way
    {
        /// <summary>S1: <c>new FileStream(path, FileMode.Open, access)</c>, Position + Read/Write, one stream per flow, a thread per flow.</summary>
        FileStream,

        /// <summary>S2: the same with <c>useAsync: true</c>, ReadAsync/WriteAsync (one operation in flight per stream).</summary>
        FileStreamAsync,

        /// <summary>S3: <c>File.OpenHandle(path)</c> shared by the flows, RandomAccess.Read/Write, a thread per flow.</summary>
        RandomAccess,

        /// <summary>S4: the same handle (synchronous), RandomAccess.ReadAsync/WriteAsync.</summary>
        RandomAccessAsyncSyncHandle,

        /// <summary>S5: <c>File.OpenHandle(path, options: FileOptions.Asynchronous)</c>, RandomAccess.ReadAsync/WriteAsync.</summary>
        RandomAccessAsync,

        /// <summary>S6: <c>MemoryMappedFile.CreateFromFile(path, FileMode.Open)</c> + <c>CreateViewAccessor()</c>, ReadArray/WriteArray, a thread per flow.</summary>
        MemoryMapped,

        /// <summary>S7: <c>File.ReadAllBytesAsync(path)</c> (small files).</summary>
        WholeFile,

        /// <summary>
        /// .NET tuned: an asynchronous handle without the system cache (O_DIRECT on Linux: Handles.OpenUnbuffered), the
        /// access hint (RandomAccess or SequentialScan), 4 KiB-aligned native memory, several operations in flight.
        /// </summary>
        Tuned,

        /// <summary>.NET tuned, synchronous: an unbuffered synchronous handle per flow, a thread per flow, aligned memory, RandomAccess.Read/Write.</summary>
        TunedSync,

        /// <summary>.NET tuned with an asynchronous unbuffered handle per flow instead of one shared (NTFS serializes writes per file object).</summary>
        TunedOwn,

        /// <summary>.NET tuned with the thread pool's minimum raised to the number of flows for the case (Linux: its pool bounds it).</summary>
        TunedMin,

        /// <summary>The library, default pool (<c>ResumeMode.Ring</c>), called from ordinary code (Task.Run).</summary>
        Ring,

        /// <summary>The library, <c>RingPoolOptions.Resume = ResumeMode.ThreadPool</c>.</summary>
        ThreadPool,

        /// <summary>The library, each flow started with <c>pool.Run</c>.</summary>
        Run,

        /// <summary>The library, <c>pool.Run</c>, the work after each read handed to the thread pool (<c>await Task.Run</c>).</summary>
        RunOffload,

        /// <summary>The library, default pool, the file opened through the system cache (<c>RingFile.Open(..., buffered: true)</c>).</summary>
        RingBuffered,
    }

    private static string WayId(Way way) => way switch
    {
        Way.FileStream => "fs",
        Way.FileStreamAsync => "fs.async",
        Way.RandomAccess => "ra",
        Way.RandomAccessAsyncSyncHandle => "ra.async.sync",
        Way.RandomAccessAsync => "ra.async",
        Way.MemoryMapped => "mmf",
        Way.WholeFile => "whole",
        Way.Tuned => "tuned",
        Way.TunedSync => "tuned.sync",
        Way.TunedOwn => "tuned.own",
        Way.TunedMin => "tuned.min",
        Way.Ring => "ring",
        Way.ThreadPool => "threadpool",
        Way.Run => "run",
        Way.RunOffload => "run.offload",
        _ => "ring.buffered",
    };

    private static string WayName(Way way) => way switch
    {
        Way.FileStream => "FileStream, synchronous",
        Way.FileStreamAsync => "FileStream, useAsync",
        Way.RandomAccess => "RandomAccess.Read/Write, File.OpenHandle",
        Way.RandomAccessAsyncSyncHandle => "RandomAccess.*Async, File.OpenHandle (synchronous handle)",
        Way.RandomAccessAsync => "RandomAccess.*Async, File.OpenHandle Asynchronous",
        Way.MemoryMapped => "MemoryMappedFile view accessor",
        Way.WholeFile => "File.ReadAllBytesAsync",
        Way.Tuned => ".NET tuned (unbuffered, aligned, hint)",
        Way.TunedSync => ".NET tuned, synchronous (unbuffered, a handle and a thread per flow)",
        Way.TunedOwn => ".NET tuned, a handle per flow",
        Way.TunedMin => ".NET tuned, thread pool minimum at the number of flows",
        Way.Ring => "Evariops.IO.Rings, ResumeMode.Ring (default)",
        Way.ThreadPool => "Evariops.IO.Rings, ResumeMode.ThreadPool",
        Way.Run => "Evariops.IO.Rings, pool.Run",
        Way.RunOffload => "Evariops.IO.Rings, pool.Run + Task.Run for the work",
        _ => "Evariops.IO.Rings, ResumeMode.Ring, RingFile.Open(buffered: true)",
    };

    private static bool IsLibrary(Way way) => way >= Way.Ring;

    private static bool IsThreaded(Way way) => way is Way.FileStream or Way.RandomAccess or Way.MemoryMapped or Way.TunedSync;

    /// <summary>The tuned ways that open a handle of their own per flow.</summary>
    private static bool OwnHandle(Way way) => way is Way.TunedSync or Way.TunedOwn;

    private static bool UsesCache(Way way) => way < Way.Tuned;

    // The files of the "m." cases that the other families do not create (Quick.Run creates them when asked for)
    private static string s_dataCached = "";
    private static string s_writeCached = "";
    private static string s_walCached = "";
    private static string s_walUncached = "";
    private const long WalBytes = 1L << 30;
    private static long[] s_everyBlock = []; // of the data files, each once, in a random order: no random read of a case finds its block in memory, as long as it does not come to the end
    private static string s_warm = "";            // the data of the "m.warm." cases, read whole before each one
    private static long[] s_warmOffsets = [];
    private const long WarmBytes = 1L << 30;

    /// <summary>The "m.warm." cases are selected: their file and offsets (no raw device).</summary>
    private static void PrepareWarm(string dir)
    {
        s_warm = Path.Combine(dir, "warm.bin");
        TestData.Ensure(s_warm, WarmBytes);
        s_warmOffsets = TestData.RandomBlockOffsets(WarmBytes, 1 << 20, seed: 13);
    }

    /// <summary>Reads a file whole through the system cache, so that the case finds its data there.</summary>
    private static void ReadWhole(string path)
    {
        using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 1 << 20);
        byte[] buffer = GC.AllocateUninitializedArray<byte>(1 << 20);
        while (stream.Read(buffer) > 0)
        {
        }
    }

    private static IEnumerable<QuickCase> MethodCases()
    {
        Way[] standard = [Way.FileStream, Way.FileStreamAsync, Way.RandomAccess, Way.RandomAccessAsyncSyncHandle, Way.RandomAccessAsync, Way.MemoryMapped];
        Way[] ours = [Way.Tuned, Way.Ring, Way.ThreadPool, Way.Run];
        Way[] references = [Way.TunedSync, Way.TunedOwn, Way.TunedMin]; // the other ways to tune .NET (phase 2 of the post-mortem plan)
        Way[] deep = [Way.RandomAccessAsyncSyncHandle, Way.RandomAccessAsync, .. ours]; // several operations in flight per flow

        // A and B: random 4 KiB reads and writes, N flows that each keep Q operations in flight
        foreach (bool write in new[] { false, true })
        {
            string k = write ? "rw" : "rr";
            string what = write ? "random 4 KiB writes" : "random 4 KiB reads";
            foreach (int flows in new[] { 1, 16, 256 })
                foreach (Way way in standard.Concat(ours).Concat(references))
                    yield return new($"m.{k}.q1.f{flows}.{WayId(way)}", $"{what}, {flows} flow(s), 1 in flight · {WayName(way)}", () => RandomFlows(way, write, flows, depth: 1));
            foreach (int flows in write ? new[] { 1 } : new[] { 1, 16 })
                foreach (Way way in deep)
                    yield return new($"m.{k}.q32.f{flows}.{WayId(way)}", $"{what}, {flows} flow(s), 32 in flight each · {WayName(way)}", () => RandomFlows(way, write, flows, depth: 32));
        }

        foreach (Way way in deep)
            yield return new($"m.rr.q1.f100k.{WayId(way)}", $"random 4 KiB reads, 100,000 flows · {WayName(way)}", () => RandomFlows(way, false, 100_000, depth: 1));

        // C and D: sequential reads and writes of 1 MiB, one flow or four
        Way[] sequential = [Way.FileStream, Way.FileStreamAsync, Way.RandomAccess, Way.RandomAccessAsync, Way.MemoryMapped, .. ours];
        foreach (int flows in new[] { 1, 4 })
            foreach (Way way in sequential)
                yield return new($"m.sr.f{flows}.{WayId(way)}", $"sequential 1 MiB reads, {flows} reader(s) · {WayName(way)}", () => SequentialFlows(way, write: false, flows));
        foreach (Way way in sequential)
            yield return new($"m.sw.f1.{WayId(way)}", $"sequential 1 MiB rewrite + flush to disk · {WayName(way)}", () => SequentialFlows(way, write: true, 1));
        Way[] writers = [Way.FileStream, Way.RandomAccessAsync, .. ours];
        foreach (Way way in writers)
            yield return new($"m.sc.f1.{WayId(way)}", $"new file, 1 MiB writes + flush to disk · {WayName(way)}", () => CreateFile(way));

        // E: durable 4 KiB commits, each durable before its committer goes on
        foreach (int committers in new[] { 1, 16, 64, 256 })
            foreach (Way way in writers)
                yield return new($"m.cm.f{committers}.{WayId(way)}", $"durable 4 KiB commits, {committers} committer(s) · {CommitName(way)}", () => DurableCommits(way, committers));

        // F: small files of 64 KiB, each one opened, read whole and closed, each read once per run (cold)
        Way[] opener = [Way.WholeFile, Way.FileStreamAsync, Way.RandomAccessAsync, .. ours];
        foreach (int callers in new[] { 1, 16, 64 })
            foreach (Way way in opener)
                yield return new($"m.sf.f{callers}.{WayId(way)}", $"small files of 64 KiB, {callers} caller(s) · {WayName(way)}", () => SmallFilesOnce(way, callers));

        // Off target: random reads of data already in the system cache (a file of 1 GiB read whole just before). The ways
        // that go through the cache read memory; the tuned .NET and the library bypass it by default and still read the
        // device (their own copy, the first GiB of it); RingFile.Open(buffered: true) goes through the cache too.
        Way[] warm = [Way.FileStream, Way.RandomAccess, Way.RandomAccessAsync, Way.MemoryMapped, Way.Tuned, Way.Ring, Way.RingBuffered];
        foreach (int flows in new[] { 1, 16, 256 })
            foreach (Way way in warm)
                yield return new($"m.warm.rr.q1.f{flows}.{WayId(way)}", $"random 4 KiB reads of cached data, {flows} flow(s) · {WayName(way)}", () => RandomFlows(way, false, flows, depth: 1, warm: true));

        // Table 2: work after each read (µs of CPU, or a blocking call of about 1 ms), in three shapes
        Way[] table2 = [Way.RandomAccessAsync, Way.Tuned, Way.TunedMin, Way.Ring, Way.ThreadPool, Way.Run, Way.RunOffload];
        foreach ((string form, int flows, int rings) in new[] { ("p16", 16, 0), ("q256", 256, 0), ("r64", 64, 4) })
        {
            foreach (int work in new[] { 0, 5, 20, 50, 100, 250, 500, 1000 })
                foreach (Way way in table2)
                    yield return new($"m.work.w{work}.{form}.{WayId(way)}", $"{flows} flows, read 4 KiB then {work} µs of CPU{(rings > 0 ? $", {rings} rings" : "")} · {WayName(way)}",
                        () => RandomFlows(way, false, flows, depth: 1, workMicroseconds: work, rings: rings));
            foreach (Way way in table2)
                yield return new($"m.work.b1.{form}.{WayId(way)}", $"{flows} flows, read 4 KiB then a blocking call of 1 ms{(rings > 0 ? $", {rings} rings" : "")} · {WayName(way)}",
                    () => RandomFlows(way, false, flows, depth: 1, blocking: true, rings: rings));
        }
    }

    private static string CommitName(Way way) => way switch
    {
        Way.FileStream => "FileStream Write + Flush(true)",
        Way.RandomAccessAsync => "RandomAccess.WriteAsync, File.OpenHandle Asynchronous | WriteThrough",
        Way.Tuned => ".NET tuned (RandomAccess.Write, unbuffered + WriteThrough, a handle per thread)",
        _ => WayName(way) + ", WriteAsync(writeThrough: true)",
    };

    /// <summary>The files and the pool of one way, opened once for a case.</summary>
    private sealed class WayIo
    {
        public readonly Way Way;
        public readonly string Path;
        public readonly FileAccess Access;
        public readonly RingPool? Pool;
        public readonly RingFile? File;
        public readonly SafeFileHandle? Handle;
        public readonly MemoryMappedFile? Map;
        public readonly MemoryMappedViewAccessor? View;
        public readonly FileStream? MapStream; // a mapped file written: the file under the view, flushed after it

        public WayIo(Way way, string path, bool write, int rings = 0, FileMode mode = FileMode.Open, FileOptions hint = FileOptions.RandomAccess, bool writeThrough = false)
        {
            Way = way;
            Path = path;
            Access = write ? FileAccess.ReadWrite : FileAccess.Read;
            switch (way)
            {
                case Way.RandomAccess or Way.RandomAccessAsyncSyncHandle:
                    Handle = System.IO.File.OpenHandle(path, mode, Access);
                    break;
                case Way.RandomAccessAsync:
                    Handle = System.IO.File.OpenHandle(path, mode, Access, FileShare.Read, writeThrough ? FileOptions.Asynchronous | FileOptions.WriteThrough : FileOptions.Asynchronous);
                    break;
                case Way.MemoryMapped when write:
                    // Durable writes through a view need the view flushed (FlushViewOfFile) and then the file
                    // (FlushFileBuffers): the accessor's Flush alone leaves the pages for the system to write later
                    MapStream = new FileStream(path, mode, FileAccess.ReadWrite, FileShare.ReadWrite);
                    Map = MemoryMappedFile.CreateFromFile(MapStream, null, 0, MemoryMappedFileAccess.ReadWrite, HandleInheritability.None, leaveOpen: true);
                    View = Map.CreateViewAccessor();
                    break;
                case Way.MemoryMapped:
                    Map = MemoryMappedFile.CreateFromFile(path, mode);
                    View = Map.CreateViewAccessor();
                    break;
                case Way.Tuned or Way.TunedMin:
                    Handle = Handles.OpenUnbuffered(path, mode, Access, FileShare.ReadWrite, FileOptions.Asynchronous | hint);
                    break;
                case Way.TunedSync or Way.TunedOwn:
                    break; // a handle per flow (RandomFlows)
                case >= Way.Ring:
                    var options = new RingPoolOptions { Rings = rings, Resume = way == Way.ThreadPool ? ResumeMode.ThreadPool : ResumeMode.Ring };
                    Pool = NewPool(options);
                    File = RingFile.Open(path, mode, write ? FileAccess.ReadWrite : FileAccess.Read, buffered: way == Way.RingBuffered, pool: Pool);
                    break;
            }
        }

        /// <summary>A buffer for one operation in flight: managed for the standard ways, aligned for the others.</summary>
        public Memory<byte> NewBuffer(int length, List<IDisposable> owned)
        {
            if (UsesCache(Way))
                return new byte[length];
            if (IsLibrary(Way))
            {
                RingMemory memory = RingMemory.Allocate(length);
                owned.Add(memory);
                return memory.Memory;
            }

            var aligned = new AlignedBuffer(length);
            owned.Add(aligned);
            return aligned.Memory;
        }

        /// <summary>Starts a flow the way its mode starts code: a thread, a task of the thread pool, or code on a ring.</summary>
        public Task Start(Func<Task> flow) => Way switch
        {
            _ when IsThreaded(Way) => Threads.Start(flow),
            Way.Run or Way.RunOffload => Pool!.Run(() => new ValueTask(flow())),
            _ => Task.Run(flow),
        };

        /// <summary>What makes the writes of the case durable (in the measured time).</summary>
        public async ValueTask FlushAsync()
        {
            if (File is not null)
                await File.FlushAsync();
            else if (Handle is not null)
                RandomAccess.FlushToDisk(Handle);
            else if (View is not null)
            {
                View.Flush();                     // FlushViewOfFile: the view's pages written
                MapStream?.Flush(flushToDisk: true); // FlushFileBuffers: durable
            }
        }

        public async ValueTask DisposeAsync()
        {
            View?.Dispose();
            Map?.Dispose();
            MapStream?.Dispose();
            Handle?.Dispose();
            File?.Dispose();
            if (Pool is not null)
                await Pool.DisposeAsync();
        }
    }

    /// <summary>Flows on dedicated threads (the synchronous ways): one thread per flow, as such code is written.</summary>
    private static class Threads
    {
        public static Task Start(Func<Task> flow)
        {
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            new Thread(() =>
            {
                try
                {
                    flow().GetAwaiter().GetResult(); // completes synchronously: a synchronous flow
                    done.SetResult();
                }
                catch (Exception e)
                {
                    done.SetException(e);
                }
            }, 256 << 10) { IsBackground = true, Name = "flow" }.Start();
            return done.Task;
        }
    }

    /// <summary>
    /// How much the disk served in the window, for each block read (Linux: what the kernel counts for the process). Less than one block, and some of them came from memory; more, and the system read ahead. The ways that do not
    /// use the system's cache are at one by construction, and tell that the count is right.
    /// </summary>
    private sealed class DeviceReads(Workload load)
    {
        private long _reads, _bytes;

        public void Start() => (_reads, _bytes) = (load.Total(), Bytes());

        public void Stop() => (_reads, _bytes) = (load.Total() - _reads, Bytes() - _bytes);

        public string Say(bool again)
        {
            double blocks = _bytes / (double)Small / Math.Max(1, _reads);
            (s_counters ??= [])["DiskBlocksPerRead"] = blocks;
            s_counters["ReadAgain"] = again ? 1 : 0;
            return $" | the disk served {blocks:F3} block(s) a read{(again ? " ** every block of the file was read, and some again: take a larger one (--data-gib) **" : "")}";
        }

        private static long Bytes() =>
            long.Parse(File.ReadLines("/proc/self/io").First(l => l.StartsWith("read_bytes:", StringComparison.Ordinal)).AsSpan(11), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>Waits until every flow has completed an operation (bounded: a stuck flow must not hang the run).</summary>
    private static void SteadyState(Workload load, int flows)
    {
        long deadline = Stopwatch.GetTimestamp() + 15 * Stopwatch.Frequency;
        while (load.Total() < flows && Stopwatch.GetTimestamp() < deadline)
            Thread.Sleep(10);
    }

    private static readonly Lazy<double> s_sleepMicroseconds = new(() =>
    {
        long t0 = Stopwatch.GetTimestamp();
        for (int i = 0; i < 20; i++)
            BlockOneMillisecond();
        double us = Stopwatch.GetElapsedTime(t0).TotalMicroseconds / 20;
        Console.WriteLine($"           a blocking call of 1 ms lasts {us:F0} µs on this machine");
        return us;
    });

    [ThreadStatic]
    private static nint t_timer;

    /// <summary>
    /// A synchronous wait of about 1 ms: the thread blocks in the kernel, as in a synchronous call (Thread.Sleep(1) on
    /// Linux; on Windows a high-resolution waitable timer, since Thread.Sleep(1) lasts a timer tick, 15.6 ms by default).
    /// </summary>
    private static unsafe void BlockOneMillisecond()
    {
        if (!OperatingSystem.IsWindows())
        {
            Thread.Sleep(1);
            return;
        }

        nint timer = t_timer;
        if (timer == 0)
            t_timer = timer = BenchNative.CreateWaitableTimerExW(0, null, BenchNative.CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, BenchNative.TIMER_ALL_ACCESS);
        long due = -10_000; // 1 ms from now, in 100 ns units
        BenchNative.SetWaitableTimer(timer, &due, 0, 0, 0, 0);
        BenchNative.WaitForSingleObject(timer, uint.MaxValue);
    }

    // =============================================================================================
    // A, B and table 2: random 4 KiB operations
    // =============================================================================================

    private static Setup RandomFlows(Way way, bool write, int flows, int depth, int workMicroseconds = 0, bool blocking = false, int rings = 0, bool warm = false)
    {
        bool raw = s_rawDevice is not null;
        bool cached = UsesCache(way) || way == Way.RingBuffered;
        if (raw && (cached || warm))
            throw new InvalidOperationException("the standard ways read files through the cache: not on a raw device");
        string path = warm ? (cached ? s_warm : s_data) : raw ? s_data : write ? (UsesCache(way) ? s_writeCached : s_write) : (UsesCache(way) ? s_dataCached : s_data);
        if (warm && cached)
            ReadWhole(path);
        else if (UsesCache(way))
            TestData.PurgeCache(path);
        long[] offsets = warm ? s_warmOffsets : raw ? s_offsets : write ? s_writeOffsets : s_everyBlock;
        int passes = workMicroseconds == 0 ? 0 : Math.Max(1, (int)(workMicroseconds * s_passesPerMicrosecond.Value));
        if (blocking)
            _ = s_sleepMicroseconds.Value;

        var io = new WayIo(way, path, write, rings);
        ThreadPool.GetMinThreads(out int minWorkers, out int minIo);
        if (way == Way.TunedMin)
            ThreadPool.SetMinThreads(Math.Max(minWorkers, flows), minIo); // the pool sized for the flows from the start
        var load = new Workload(flows);
        var owned = new List<IDisposable>();
        // The flows share the offsets, a few at a time. Each one went through them alone, from a place of its own: 256 flows each came to where the next one had begun within the run, and 100,000 began 41 blocks
        // from one another. What reads through the system's cache found there what another flow had read
        int share = Math.Clamp(offsets.Length / (4 * flows), 1, 64);
        long taken = 0;
        DeviceReads? device = !write && !raw && !warm && OperatingSystem.IsLinux() ? new DeviceReads(load) : null;
        Task all = Task.WhenAll(Enumerable.Range(0, flows).Select(w => io.Start(() => Flow(w))));
        SteadyState(load, flows);

        Func<Task> cleanup = async () =>
        {
            load.Stop = true;
            await all;
            await io.DisposeAsync();
            if (way == Way.TunedMin)
                ThreadPool.SetMinThreads(minWorkers, minIo);
            lock (owned)
                owned.ForEach(o => o.Dispose());
        };
        return write
            ? Window(load, () => new ValueTask(cleanup()), afterSleep: () =>
            {
                load.Stop = true;
                Harness.WaitFor(all);
                Harness.WaitFor(io.FlushAsync().AsTask());
            })
            : Window(load, () => new ValueTask(cleanup()), beforeSleep: device is null ? null : device.Start, afterSleep: device is null ? null : device.Stop,
                note: device is null ? null : () => device.Say(again: Volatile.Read(ref taken) > offsets.Length));

        long Next(ref int i, ref int end)
        {
            if (i == end)
            {
                i = (int)((Interlocked.Add(ref taken, share) - share) % offsets.Length);
                end = Math.Min(i + share, offsets.Length);
            }

            return offsets[i++];
        }

        async Task Flow(int w)
        {
            var mine = new List<IDisposable>();
            var buffers = new Memory<byte>[depth];
            for (int s = 0; s < depth; s++)
                buffers[s] = io.NewBuffer(Small, mine);
            lock (owned)
                owned.AddRange(mine);
            FileStream? stream = way is Way.FileStream or Way.FileStreamAsync
                ? new FileStream(path, FileMode.Open, io.Access, write ? FileShare.ReadWrite : FileShare.Read, 4096, way == Way.FileStreamAsync)
                : null;
            byte[]? array = way == Way.MemoryMapped ? new byte[Small] : null;
            SafeFileHandle? own = OwnHandle(way)
                ? Handles.OpenUnbuffered(path, FileMode.Open, io.Access, FileShare.ReadWrite, (way == Way.TunedOwn ? FileOptions.Asynchronous : FileOptions.None) | FileOptions.RandomAccess)
                : null;
            SafeFileHandle? handle = own ?? io.Handle;
            Histogram? latency = load.LatencyFor(w);
            long[] counts = load.Counts;
            int i = 0, end = 0; // of its share of the offsets
            long sum = 0;
            try
            {
                if (IsThreaded(way))
                {
                    sum += Synchronous(w, stream, array, buffers[0], latency, handle);
                    if (write && own is not null)
                        RandomAccess.FlushToDisk(own); // its writes durable within the measured time, as the shared handle's
                    return;
                }

                // Asynchronous ways: depth operations in flight, the oldest awaited, then replaced. RandomAccess and
                // FileStream writes return a ValueTask without a result, the others a ValueTask<int>: two arrays, so that
                // no way pays for an adapter.
                bool voidWrite = write && way is Way.FileStreamAsync or Way.RandomAccessAsyncSyncHandle or Way.RandomAccessAsync or Way.Tuned or Way.TunedOwn or Way.TunedMin;
                var pending = new ValueTask<int>[depth];
                var pendingVoid = voidWrite ? new ValueTask[depth] : [];
                var issuedAt = new long[depth];
                var at = new long[depth];
                for (int s = 0; s < depth; s++)
                    Issue(s);
                int slot = 0;
                while (true)
                {
                    if (voidWrite)
                        await pendingVoid[slot];
                    else
                        await pending[slot];
                    if (!write)
                    {
                        Verify(buffers[slot].Span, at[slot]);
                        if (way == Way.RunOffload && (passes > 0 || blocking))
                        {
                            Memory<byte> block = buffers[slot];
                            sum += await Task.Run(() => After(block.Span));
                        }
                        else
                        {
                            sum += After(buffers[slot].Span);
                        }
                    }

                    if (latency is not null && load.Measuring)
                        latency.Record(Stopwatch.GetTimestamp() - issuedAt[slot]);
                    counts[w * 8]++;
                    if (load.Stop)
                        break;
                    Issue(slot);
                    slot = slot + 1 == depth ? 0 : slot + 1;
                }

                for (int k = 1; k < depth; k++)
                {
                    slot = slot + 1 == depth ? 0 : slot + 1;
                    if (voidWrite)
                        await pendingVoid[slot];
                    else
                        await pending[slot];
                }

                if (write && stream is not null)
                    stream.Flush(flushToDisk: true);
                if (write && own is not null)
                    RandomAccess.FlushToDisk(own);

                void Issue(int s)
                {
                    long offset = Next(ref i, ref end);
                    at[s] = offset;
                    issuedAt[s] = Stopwatch.GetTimestamp();
                    Memory<byte> buffer = buffers[s];
                    if (write)
                    {
                        TestData.Stamp(buffer.Span, offset);
                        switch (way)
                        {
                            case Way.FileStreamAsync:
                                stream!.Position = offset;
                                pendingVoid[s] = stream.WriteAsync(buffer);
                                break;
                            case Way.RandomAccessAsyncSyncHandle or Way.RandomAccessAsync or Way.Tuned or Way.TunedOwn or Way.TunedMin:
                                pendingVoid[s] = RandomAccess.WriteAsync(handle!, buffer, offset);
                                break;
                            default:
                                pending[s] = io.File!.WriteAsync(offset, buffer);
                                break;
                        }
                    }
                    else
                    {
                        switch (way)
                        {
                            case Way.FileStreamAsync:
                                stream!.Position = offset;
                                pending[s] = stream.ReadAsync(buffer);
                                break;
                            case Way.RandomAccessAsyncSyncHandle or Way.RandomAccessAsync or Way.Tuned or Way.TunedOwn or Way.TunedMin:
                                pending[s] = RandomAccess.ReadAsync(handle!, buffer, offset);
                                break;
                            default:
                                pending[s] = io.File!.ReadAsync(offset, buffer);
                                break;
                        }
                    }
                }
            }
            finally
            {
                stream?.Dispose();
                own?.Dispose();
                Interlocked.Add(ref load.Checksum, sum);
            }
        }

        // A flow of a synchronous way, on its own thread: one operation at a time
        long Synchronous(int w, FileStream? stream, byte[]? array, Memory<byte> buffer, Histogram? latency, SafeFileHandle? handle)
        {
            Span<byte> span = array ?? buffer.Span;
            long[] counts = load.Counts;
            long sum = 0;
            int i = 0, end = 0;
            while (!load.Stop)
            {
                long offset = Next(ref i, ref end);
                long t0 = Stopwatch.GetTimestamp();
                if (write)
                {
                    TestData.Stamp(span, offset);
                    if (way == Way.FileStream)
                    {
                        stream!.Position = offset;
                        stream.Write(span);
                    }
                    else if (way is Way.RandomAccess or Way.TunedSync)
                    {
                        RandomAccess.Write(handle!, span, offset);
                    }
                    else
                    {
                        io.View!.WriteArray(offset, array!, 0, Small);
                    }
                }
                else
                {
                    if (way == Way.FileStream)
                    {
                        stream!.Position = offset;
                        stream.ReadExactly(span);
                    }
                    else if (way is Way.RandomAccess or Way.TunedSync)
                    {
                        RandomAccess.Read(handle!, span, offset);
                    }
                    else
                    {
                        io.View!.ReadArray(offset, array!, 0, Small);
                    }

                    Verify(span, offset);
                    sum += After(span);
                }

                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t0);
                counts[w * 8]++;
            }

            if (write)
                stream?.Flush(flushToDisk: true);
            return sum;
        }

        // What the flow does with a block once read: nothing (table 1), CPU work, or a blocking call (table 2)
        long After(ReadOnlySpan<byte> block)
        {
            long h = passes > 0 ? Work(block, passes) : 0;
            if (blocking)
                BlockOneMillisecond();
            return h;
        }
    }

    // =============================================================================================
    // C and D: sequential 1 MiB reads and writes
    // =============================================================================================

    private static Setup SequentialFlows(Way way, bool write, int flows)
    {
        string path = write ? (UsesCache(way) ? s_writeCached : s_write) : (UsesCache(way) ? s_dataCached : s_data);
        if (UsesCache(way))
            TestData.PurgeCache(path);
        long share = new FileInfo(path).Length / flows / Large * Large;
        var io = new WayIo(way, path, write, hint: FileOptions.SequentialScan);
        var load = new Workload(flows); // counts bytes
        var owned = new List<IDisposable>();
        int finished = 0;
        Task all = Task.WhenAll(Enumerable.Range(0, flows).Select(f => io.Start(() => Flow(f))));
        SteadyState(load, flows);
        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            await io.DisposeAsync();
            lock (owned)
                owned.ForEach(o => o.Dispose());
        }, unit: Large, finished: () => Volatile.Read(ref finished) == flows, afterSleep: write ? () =>
        {
            load.Stop = true;
            Harness.WaitFor(all);
            Harness.WaitFor(io.FlushAsync().AsTask());
        } : null);

        async Task Flow(int f)
        {
            long start = f * share, end = start + share;
            long[] counts = load.Counts;
            var mine = new List<IDisposable>();
            try
            {
                switch (way)
                {
                    case Way.FileStream or Way.FileStreamAsync:
                    {
                        byte[] buffer = new byte[Large];
                        using var stream = new FileStream(path, FileMode.Open, io.Access, write ? FileShare.ReadWrite : FileShare.Read, 4096, way == Way.FileStreamAsync);
                        stream.Position = start;
                        for (long offset = start; offset < end && !load.Stop; offset += Large)
                        {
                            if (write)
                            {
                                TestData.Stamp(buffer, offset);
                                if (way == Way.FileStream)
                                    stream.Write(buffer);
                                else
                                    await stream.WriteAsync(buffer);
                            }
                            else
                            {
                                if (way == Way.FileStream)
                                    stream.ReadExactly(buffer);
                                else
                                    await stream.ReadExactlyAsync(buffer);
                                Verify(buffer, offset);
                            }

                            counts[f * 8] += Large;
                        }

                        if (write)
                            stream.Flush(flushToDisk: true);
                        break;
                    }

                    case Way.RandomAccess or Way.RandomAccessAsync or Way.MemoryMapped:
                    {
                        byte[] buffer = new byte[Large];
                        for (long offset = start; offset < end && !load.Stop; offset += Large)
                        {
                            if (write)
                                TestData.Stamp(buffer, offset);
                            switch (way, write)
                            {
                                case (Way.RandomAccess, false): RandomAccess.Read(io.Handle!, buffer, offset); break;
                                case (Way.RandomAccess, true): RandomAccess.Write(io.Handle!, buffer, offset); break;
                                case (Way.RandomAccessAsync, false): await RandomAccess.ReadAsync(io.Handle!, buffer, offset); break;
                                case (Way.RandomAccessAsync, true): await RandomAccess.WriteAsync(io.Handle!, buffer, offset); break;
                                case (_, false): io.View!.ReadArray(offset, buffer, 0, Large); break;
                                default: io.View!.WriteArray(offset, buffer, 0, Large); break;
                            }

                            if (!write)
                                Verify(buffer, offset);
                            counts[f * 8] += Large;
                        }

                        break;
                    }

                    case Way.Tuned:
                    {
                        // 8 requests of 1 MiB in flight, issued and consumed in order
                        const int InFlight = 8;
                        var buffers = new Memory<byte>[InFlight];
                        for (int s = 0; s < InFlight; s++)
                            buffers[s] = io.NewBuffer(Large, mine);
                        var reads = new ValueTask<int>[InFlight];
                        var writes = new ValueTask[InFlight];
                        var at = new long[InFlight];
                        long next = start;
                        int issued = 0, slot = 0;
                        for (; issued < InFlight && next < end; issued++, next += Large)
                            Issue(issued, next);
                        while (issued > 0)
                        {
                            if (write)
                                await writes[slot];
                            else
                                await reads[slot];
                            if (!write)
                                Verify(buffers[slot].Span, at[slot]);
                            counts[f * 8] += Large;
                            issued--;
                            if (next < end && !load.Stop)
                            {
                                Issue(slot, next);
                                next += Large;
                                issued++;
                            }

                            slot = slot + 1 == InFlight ? 0 : slot + 1;
                        }

                        void Issue(int s, long offset)
                        {
                            at[s] = offset;
                            if (write)
                            {
                                TestData.Stamp(buffers[s].Span, offset);
                                writes[s] = RandomAccess.WriteAsync(io.Handle!, buffers[s], offset);
                            }
                            else
                            {
                                reads[s] = RandomAccess.ReadAsync(io.Handle!, buffers[s], offset);
                            }
                        }

                        break;
                    }

                    default:
                    {
                        RingFile file = io.File!;
                        if (write)
                        {
                            RingWriter writer = file.CreateWriter(start);
                            for (long offset = start; offset < end && !load.Stop; offset += Large)
                            {
                                await writer.FlushAsync(); // what a producer that waits for the device does
                                TestData.Stamp(writer.GetSpan(Large)[..Large], offset);
                                writer.Advance(Large);
                                counts[f * 8] += Large;
                            }

                            await writer.CompleteAsync(flushToDisk: false); // the case flushes the file once
                            await writer.DisposeAsync();
                        }
                        else
                        {
                            long offset = start;
                            await foreach (IoBlock chunk in file.ScanAsync(start, share))
                            {
                                Verify(chunk.Span, offset);
                                offset += chunk.Length;
                                counts[f * 8] += chunk.Length;
                                if (load.Stop)
                                    break;
                            }
                        }

                        break;
                    }
                }
            }
            finally
            {
                lock (owned)
                    owned.AddRange(mine);
                Interlocked.Increment(ref finished);
            }
        }
    }

    /// <summary>A new file of 4 GiB, 1 MiB writes from offset 0, then a flush to disk (all in the measured time).</summary>
    private static Setup CreateFile(Way way)
    {
        const long Bytes = 4L << 30;
        string path = Path.Combine(Path.GetDirectoryName(s_data)!, $"m-create-{WayId(way)}.bin");
        File.Delete(path);
        var io = new WayIo(way, path, write: true, mode: FileMode.CreateNew, hint: FileOptions.SequentialScan);
        var load = new Workload(1);
        var owned = new List<IDisposable>();
        int finished = 0;
        var go = new TaskCompletionSource();
        Task all = io.Start(Flow);
        return Window(load, async () =>
        {
            load.Stop = true;
            go.TrySetResult();
            await all;
            await io.DisposeAsync();
            owned.ForEach(o => o.Dispose());
            File.Delete(path);
        }, unit: Large, beforeSleep: () => go.SetResult(), finished: () => Volatile.Read(ref finished) == 1, afterSleep: () =>
        {
            load.Stop = true;
            Harness.WaitFor(all);
            Harness.WaitFor(io.FlushAsync().AsTask());
        });

        async Task Flow()
        {
            await go.Task.ConfigureAwait(way is not (Way.Run or Way.RunOffload)); // the window opens before the first write
            long[] counts = load.Counts;
            try
            {
                switch (way)
                {
                    case Way.FileStream:
                    {
                        byte[] buffer = new byte[Large];
                        using var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write);
                        for (long offset = 0; offset < Bytes && !load.Stop; offset += Large)
                        {
                            TestData.Stamp(buffer, offset);
                            stream.Write(buffer);
                            counts[0] += Large;
                        }

                        stream.Flush(flushToDisk: true);
                        break;
                    }

                    case Way.RandomAccessAsync:
                    {
                        byte[] buffer = new byte[Large];
                        for (long offset = 0; offset < Bytes && !load.Stop; offset += Large)
                        {
                            TestData.Stamp(buffer, offset);
                            await RandomAccess.WriteAsync(io.Handle!, buffer, offset);
                            counts[0] += Large;
                        }

                        break;
                    }

                    case Way.Tuned:
                    {
                        const int InFlight = 8;
                        var buffers = new Memory<byte>[InFlight];
                        for (int s = 0; s < InFlight; s++)
                            buffers[s] = io.NewBuffer(Large, owned);
                        var writes = new ValueTask[InFlight];
                        long next = 0;
                        int issued = 0, slot = 0;
                        for (; issued < InFlight; issued++, next += Large)
                        {
                            TestData.Stamp(buffers[issued].Span, next);
                            writes[issued] = RandomAccess.WriteAsync(io.Handle!, buffers[issued], next);
                        }

                        while (issued > 0)
                        {
                            await writes[slot];
                            counts[0] += Large;
                            issued--;
                            if (next < Bytes && !load.Stop)
                            {
                                TestData.Stamp(buffers[slot].Span, next);
                                writes[slot] = RandomAccess.WriteAsync(io.Handle!, buffers[slot], next);
                                next += Large;
                                issued++;
                            }

                            slot = slot + 1 == InFlight ? 0 : slot + 1;
                        }

                        break;
                    }

                    default:
                    {
                        RingWriter writer = io.File!.CreateWriter(0);
                        for (long offset = 0; offset < Bytes && !load.Stop; offset += Large)
                        {
                            await writer.FlushAsync();
                            TestData.Stamp(writer.GetSpan(Large)[..Large], offset);
                            writer.Advance(Large);
                            counts[0] += Large;
                        }

                        await writer.CompleteAsync(flushToDisk: false);
                        await writer.DisposeAsync();
                        break;
                    }
                }
            }
            finally
            {
                Interlocked.Increment(ref finished);
            }
        }
    }

    // =============================================================================================
    // E: durable commits
    // =============================================================================================

    /// <summary>
    /// Committers that each write 4 KiB records one after the other in their own part of a 1 GiB file, each record durable
    /// before the next. FileStream: Write then Flush(true), a stream per committer on a thread. RandomAccessAsync: a shared
    /// handle opened WriteThrough. Tuned: a synchronous handle per committer, unbuffered and WriteThrough, on a thread (the
    /// fastest .NET we found). The library: WriteAsync(writeThrough: true).
    /// </summary>
    private static Setup DurableCommits(Way way, int committers)
    {
        string path = UsesCache(way) ? s_walCached : s_walUncached;
        long region = WalBytes / committers / Small * Small;
        WayIo? io = way == Way.Tuned ? null : way == Way.FileStream ? null : new WayIo(way, path, write: true, writeThrough: true);
        var load = new Workload(committers);
        var owned = new List<IDisposable>();
        bool threaded = way is Way.FileStream or Way.Tuned;
        Task all = Task.WhenAll(Enumerable.Range(0, committers).Select(c => threaded ? Threads.Start(() => Committer(c)) : io!.Start(() => Committer(c))));
        SteadyState(load, committers);
        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            if (io is not null)
                await io.DisposeAsync();
            lock (owned)
                owned.ForEach(o => o.Dispose());
        });

        async Task Committer(int c)
        {
            Histogram? latency = load.LatencyFor(c);
            long[] counts = load.Counts;
            long start = c * region, position = 0;
            switch (way)
            {
                case Way.FileStream:
                {
                    byte[] record = new byte[Small];
                    using var stream = new FileStream(path, FileMode.Open, FileAccess.Write, FileShare.ReadWrite);
                    while (!load.Stop)
                    {
                        long t0 = Stopwatch.GetTimestamp();
                        long offset = start + position;
                        TestData.Stamp(record, offset);
                        stream.Position = offset;
                        stream.Write(record);
                        stream.Flush(flushToDisk: true);
                        position = position + Small == region ? 0 : position + Small;
                        if (latency is not null && load.Measuring)
                            latency.Record(Stopwatch.GetTimestamp() - t0);
                        counts[c * 8]++;
                    }

                    break;
                }

                case Way.Tuned:
                {
                    using var record = new AlignedBuffer(Small);
                    using SafeFileHandle handle = Handles.OpenUnbuffered(path, FileMode.Open, FileAccess.Write, FileShare.ReadWrite, FileOptions.WriteThrough);
                    while (!load.Stop)
                    {
                        long t0 = Stopwatch.GetTimestamp();
                        long offset = start + position;
                        TestData.Stamp(record.GetSpan(), offset);
                        RandomAccess.Write(handle, record.GetSpan(), offset);
                        position = position + Small == region ? 0 : position + Small;
                        if (latency is not null && load.Measuring)
                            latency.Record(Stopwatch.GetTimestamp() - t0);
                        counts[c * 8]++;
                    }

                    break;
                }

                default:
                {
                    var mine = new List<IDisposable>();
                    Memory<byte> record = io!.NewBuffer(Small, mine);
                    lock (owned)
                        owned.AddRange(mine);
                    while (!load.Stop)
                    {
                        long t0 = Stopwatch.GetTimestamp();
                        long offset = start + position;
                        TestData.Stamp(record.Span, offset);
                        if (way == Way.RandomAccessAsync)
                            await RandomAccess.WriteAsync(io.Handle!, record, offset);
                        else
                            await io.File!.WriteAsync(offset, record, writeThrough: true);
                        position = position + Small == region ? 0 : position + Small;
                        if (latency is not null && load.Measuring)
                            latency.Record(Stopwatch.GetTimestamp() - t0);
                        counts[c * 8]++;
                    }

                    break;
                }
            }
        }
    }

    // =============================================================================================
    // F: small files, each read once per run
    // =============================================================================================

    private const int OnceFileCount = 32_768, OnceFileSize = 64 << 10;
    private static string[]? s_onceFiles;

    /// <summary>32,768 files of 64 KiB (2 GiB), each block stamped with its file's number: created once.</summary>
    private static string[] OnceFiles()
    {
        if (s_onceFiles is not null)
            return s_onceFiles;
        string dir = Path.Combine(Path.GetDirectoryName(s_data)!, "m-small-files");
        Directory.CreateDirectory(dir);
        var paths = new string[OnceFileCount];
        byte[] content = new byte[OnceFileSize];
        var sw = Stopwatch.StartNew();
        int created = 0;
        for (int i = 0; i < paths.Length; i++)
        {
            paths[i] = Path.Combine(dir, $"f{i:D5}.bin");
            if (!File.Exists(paths[i]) || new FileInfo(paths[i]).Length != OnceFileSize)
            {
                TestData.Stamp(content, (long)i * OnceFileSize);
                File.WriteAllBytes(paths[i], content);
                created++;
            }
        }

        if (created > 0)
            Console.WriteLine($"           created {created:N0} small files in {sw.Elapsed.TotalSeconds:F0} s");
        return s_onceFiles = paths;
    }

    /// <summary>
    /// Callers that each take the next file not read yet, open it, read its 64 KiB in one request and close it; the run ends
    /// when every file was read once (cold: the standard ways read through the cache, which was emptied first) or at the
    /// end of the window. Counts files.
    /// </summary>
    private static Setup SmallFilesOnce(Way way, int callers)
    {
        string[] paths = OnceFiles();
        if (UsesCache(way))
        {
            var sw = Stopwatch.StartNew();
            foreach (string p in paths)
                TestData.PurgeCache(p);
            Console.WriteLine($"           cache of the small files emptied in {sw.Elapsed.TotalSeconds:F1} s");
        }

        RingPool? pool = IsLibrary(way) ? NewPool(new RingPoolOptions { Resume = way == Way.ThreadPool ? ResumeMode.ThreadPool : ResumeMode.Ring }) : null;
        var load = new Workload(callers);
        var owned = new List<IDisposable>();
        int next = -1, finished = 0;
        var go = new TaskCompletionSource();
        Task all = Task.WhenAll(Enumerable.Range(0, callers).Select(w => way == Way.Run ? pool!.Run(() => new ValueTask(Caller(w))) : Task.Run(() => Caller(w))));
        return Window(load, async () =>
        {
            load.Stop = true;
            go.TrySetResult();
            await all;
            if (pool is not null)
                await pool.DisposeAsync();
            lock (owned)
                owned.ForEach(o => o.Dispose());
        }, beforeSleep: () => go.SetResult(), finished: () => Volatile.Read(ref finished) == callers);

        async Task Caller(int w)
        {
            try
            {
                await go.Task.ConfigureAwait(way != Way.Run);
                Histogram? latency = load.LatencyFor(w);
                long[] counts = load.Counts;
                byte[]? managed = way is Way.FileStreamAsync or Way.RandomAccessAsync ? new byte[OnceFileSize] : null;
                Memory<byte> memory = default;
                if (way == Way.Tuned)
                {
                    var aligned = new AlignedBuffer(OnceFileSize);
                    lock (owned)
                        owned.Add(aligned);
                    memory = aligned.Memory;
                }
                else if (pool is not null)
                {
                    RingMemory ring = RingMemory.Allocate(OnceFileSize);
                    lock (owned)
                        owned.Add(ring);
                    memory = ring.Memory;
                }

                while (!load.Stop)
                {
                    int i = Interlocked.Increment(ref next);
                    if (i >= paths.Length)
                        break;
                    string path = paths[i];
                    long t0 = Stopwatch.GetTimestamp();
                    ReadOnlyMemory<byte> data;
                    switch (way)
                    {
                        case Way.WholeFile:
                            data = await File.ReadAllBytesAsync(path);
                            break;
                        case Way.FileStreamAsync:
                        {
                            await using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 4096, useAsync: true);
                            await stream.ReadExactlyAsync(managed!);
                            data = managed;
                            break;
                        }

                        case Way.RandomAccessAsync:
                        {
                            using SafeFileHandle handle = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.Asynchronous);
                            await RandomAccess.ReadAsync(handle, managed!, 0);
                            data = managed;
                            break;
                        }

                        case Way.Tuned:
                        {
                            using SafeFileHandle handle = Handles.OpenUnbuffered(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.Asynchronous | FileOptions.SequentialScan);
                            await RandomAccess.ReadAsync(handle, memory, 0);
                            data = memory;
                            break;
                        }

                        default:
                        {
                            using RingFile file = RingFile.Open(path, pool: pool);
                            await file.ReadAsync(0, memory);
                            data = memory;
                            break;
                        }
                    }

                    Verify(data.Span, (long)i * OnceFileSize);
                    if (latency is not null && load.Measuring)
                        latency.Record(Stopwatch.GetTimestamp() - t0);
                    counts[w * 8]++;
                }
            }
            finally
            {
                Interlocked.Increment(ref finished);
            }
        }
    }
}
