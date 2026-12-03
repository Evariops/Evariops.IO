using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using DiskRing.Interop;
using Microsoft.Win32.SafeHandles;

namespace DiskRing.Bench;

/// <summary>Sizes of the test files of <c>quick</c>: 32/16/8 GiB on Windows; a RAM disk needs smaller ones (<c>--data-gib</c>...).</summary>
internal static class Sizes
{
    public static int DataGiB { get; set; } = 32;

    public static int WriteGiB { get; set; } = 16;

    public static int StreamGiB { get; set; } = 8;
}

/// <summary>What differs between Windows and Linux in the benchmark itself.</summary>
internal static class Handles
{
    public const FileOptions NoBuffering = (FileOptions)0x20000000;

    /// <summary>
    /// <see cref="File.OpenHandle"/>, except that NoBuffering means O_DIRECT on Linux: .NET ignores that flag
    /// there, so the .NET baselines would read the page cache. RandomAccess then calls pread/pwrite on such a
    /// handle (on the thread pool for the async methods, as for every Linux file in .NET).
    /// </summary>
    public static SafeFileHandle Open(string path, FileMode mode, FileAccess access, FileShare share, FileOptions options)
    {
        if (!OperatingSystem.IsLinux() || (options & NoBuffering) == 0)
            return File.OpenHandle(path, mode, access, share, options);

        int flags = Linux.O_CLOEXEC | Linux.O_DIRECT | access switch
        {
            FileAccess.Read => Linux.O_RDONLY,
            FileAccess.Write => Linux.O_WRONLY,
            _ => Linux.O_RDWR,
        } | mode switch
        {
            FileMode.CreateNew => Linux.O_CREAT | Linux.O_EXCL,
            FileMode.Create => Linux.O_CREAT | Linux.O_TRUNC,
            FileMode.OpenOrCreate => Linux.O_CREAT,
            FileMode.Truncate => Linux.O_TRUNC,
            _ => 0,
        };
        if ((options & FileOptions.WriteThrough) != 0)
            flags |= Linux.O_DSYNC;
        int fd = Linux.open(path, flags, 0x1B6);
        if (fd < 0)
            throw new IOException($"Cannot open {path}: {Linux.ErrorMessage(Marshal.GetLastPInvokeError())}");
        return new SafeFileHandle(fd, ownsHandle: true);
    }
}

/// <summary>Linux CPU accounting from /proc/stat (USER_HZ ticks: 10 ms, summed over every CPU).</summary>
internal static class ProcStat
{
    /// <summary>(busy seconds, irq + softirq seconds) of the whole machine since boot.</summary>
    public static (double Busy, double Interrupts) Read()
    {
        string? line = File.ReadLines("/proc/stat").FirstOrDefault(l => l.StartsWith("cpu ", StringComparison.Ordinal));
        if (line is null)
            return (0, 0);
        long[] v = line.Split(' ', StringSplitOptions.RemoveEmptyEntries).Skip(1).Select(s => long.Parse(s, CultureInfo.InvariantCulture)).ToArray();
        // user nice system idle iowait irq softirq steal (guest time is already in user)
        long busy = v[0] + v[1] + v[2] + v[5] + v[6] + (v.Length > 7 ? v[7] : 0);
        return (busy / 100.0, (v[5] + v[6]) / 100.0);
    }

    public static string CpuModel() =>
        File.ReadLines("/proc/cpuinfo").FirstOrDefault(l => l.StartsWith("model name", StringComparison.Ordinal))?.Split(':', 2)[1].Trim() ?? "?";

    public static string Kernel() => File.ReadAllText("/proc/sys/kernel/osrelease").Trim();

    /// <summary>File system and device of the mount that holds <paramref name="path"/> (/proc/mounts).</summary>
    public static (string FileSystem, string Device) MountOf(string path)
    {
        string full = Path.GetFullPath(path);
        (string Mount, string Fs, string Device) best = ("", "?", "?");
        foreach (string line in File.ReadLines("/proc/mounts"))
        {
            string[] f = line.Split(' ');
            if (f.Length >= 3 && full.StartsWith(f[1], StringComparison.Ordinal) && f[1].Length > best.Mount.Length)
                best = (f[1], f[2], f[0]);
        }

        return (best.Fs, best.Device);
    }
}

internal static partial class Quick
{
    /// <summary>
    /// Linux experiments (u.*): how io_uring delivers completions (IPI, COOP_TASKRUN, DEFER_TASKRUN) and
    /// registered buffers, on the same consumer scenarios as i.*.
    /// </summary>
    private static IEnumerable<QuickCase> LinuxCases()
    {
        foreach ((UringSetup setup, string id) in new[] { (UringSetup.Interrupt, "irq"), (UringSetup.Cooperative, "coop"), (UringSetup.Deferred, "defer") })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { LinuxSetup = setup };
            yield return new($"u.{id}.s8", $"{id} · dependent reads on a ring", () => AsyncLatency(One(4, 4, Small) with { LinuxSetup = setup }));
            yield return new($"u.{id}.c1", $"{id} · 1 caller", () => Callers(Api.Ring, 1, tweak: tweak));
            yield return new($"u.{id}.c16", $"{id} · 16 callers", () => Callers(Api.Ring, 16, tweak: tweak));
            yield return new($"u.{id}.c256", $"{id} · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"u.{id}.w5", $"{id} · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: tweak));
            yield return new($"u.{id}.busy", $"{id} · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
            yield return new($"u.{id}.onring", $"{id} · 256 callers on the rings", () => Callers(Api.RingOnRing, 256, tweak: tweak));
            yield return new($"u.{id}.write", $"{id} · 16 writers", () => Callers(Api.RingMem, 16, tweak: tweak, write: true));
        }

        Func<RingPoolOptions, RingPoolOptions> registered = o => o with { RegisterBuffers = true };
        yield return new("u.reg.c256", "registered buffers · 256 callers", () => Callers(Api.Ring, 256, tweak: registered));
        yield return new("u.reg.onring", "registered buffers · 256 callers on the rings", () => Callers(Api.RingOnRing, 256, tweak: registered));

        // ---- Phase 11 (audit): each new mechanism against what it replaces ---------------------------------

        // P1 / P2: adaptive rings and spin, alone and together, against the former defaults (every ring, no spin)
        var variants = new (string Id, string Name, Func<RingPoolOptions, RingPoolOptions> Tweak)[]
        {
            ("former", "every ring, no spin (former defaults)", o => o with { AdaptiveRings = false, AdaptiveSpinLimit = TimeSpan.Zero }),
            ("allrings", "every ring, adaptive spin", o => o with { AdaptiveRings = false }),
            ("nospin", "adaptive rings, no spin", o => o with { AdaptiveSpinLimit = TimeSpan.Zero }),
            ("new", "adaptive rings and spin (new defaults)", o => o),
        };
        foreach ((string id, string name, Func<RingPoolOptions, RingPoolOptions> tweak) in variants)
        {
            foreach (int callers in new[] { 1, 4, 16, 64, 256, 4096 })
                yield return new($"u.p1.{id}.c{callers}", $"{name} · {callers} callers", () => Callers(Api.RingMem, callers, tweak: tweak));
            yield return new($"u.p1.{id}.w5", $"{name} · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: tweak));
            yield return new($"u.p1.{id}.w50", $"{name} · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: tweak));
            yield return new($"u.p1.{id}.busy", $"{name} · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
            yield return new($"u.p1.{id}.starved", $"{name} · 64 callers, thread pool starved", () => Callers(Api.Ring, 64, pressure: Pressure.Starved, tweak: tweak));
            yield return new($"u.p1.{id}.tp16", $"{name} · 16 callers, pool continuations", () => Callers(Api.RingTp, 16, tweak: tweak));
            yield return new($"u.p1.{id}.wr16", $"{name} · 16 writers", () => Callers(Api.RingMem, 16, tweak: tweak, write: true));
            yield return new($"u.p1.{id}.wr256", $"{name} · 256 writers", () => Callers(Api.RingMem, 256, tweak: tweak, write: true));
        }

        // Diagnosis of the high-concurrency gap with 5705654: the former defaults, one Linux change switched off at a time
        var diagnoses = new (string Id, Func<RingPoolOptions, RingPoolOptions> Tweak)[]
        {
            ("base", o => o),
            ("submitfirst", o => o with { LinuxSleepSubmits = false }),
            ("notimeout", o => o with { LinuxWaitTimeout = false }),
            ("readwake", o => o with { LinuxMultishotWake = false }),
            ("noregister", o => o with { LinuxRegisterRing = false }),
            ("nice0", o => o with { Priority = ThreadPriority.Normal }),
            ("fdring", o => o with { LinuxDescriptorPerRing = true }),
            ("all", o => o with { LinuxSleepSubmits = false, LinuxWaitTimeout = false, LinuxMultishotWake = false, LinuxRegisterRing = false, Priority = ThreadPriority.Normal, LinuxDescriptorPerRing = true }),
        };
        foreach ((string id, Func<RingPoolOptions, RingPoolOptions> tweak) in diagnoses)
        {
            Func<RingPoolOptions, RingPoolOptions> former = o => tweak(o with { AdaptiveRings = false, AdaptiveSpinLimit = TimeSpan.Zero });
            yield return new($"u.diag.{id}.c256", $"former defaults, {id} · 256 callers", () => Callers(Api.RingMem, 256, tweak: former));
            yield return new($"u.diag.{id}.wr256", $"former defaults, {id} · 256 writers", () => Callers(Api.RingMem, 256, tweak: former, write: true));
        }

        // B4: one descriptor per ring against one shared by every ring, every ring active (most sharing)
        foreach (bool perRing in new[] { true, false })
        {
            string fd = perRing ? "ring" : "shared";
            Func<RingPoolOptions, RingPoolOptions> fdTweak = o => o with { LinuxDescriptorPerRing = perRing, AdaptiveRings = false };
            yield return new($"u.fd.{fd}.c16", $"{fd} descriptor, every ring · 16 callers", () => Callers(Api.RingMem, 16, tweak: fdTweak));
            yield return new($"u.fd.{fd}.c256", $"{fd} descriptor, every ring · 256 callers", () => Callers(Api.RingMem, 256, tweak: fdTweak));
            yield return new($"u.fd.{fd}.wr256", $"{fd} descriptor, every ring · 256 writers", () => Callers(Api.RingMem, 256, tweak: fdTweak, write: true));
        }

        // B5: ring threads at nice -5 (the AboveNormal default) against nice 0
        foreach ((ThreadPriority priority, string id) in new[] { (ThreadPriority.AboveNormal, "above"), (ThreadPriority.Normal, "normal") })
        {
            Func<RingPoolOptions, RingPoolOptions> nice = o => o with { Priority = priority };
            yield return new($"u.nice.{id}.busy", $"{id} · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: nice));
            yield return new($"u.nice.{id}.w50", $"{id} · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: nice));
            yield return new($"u.nice.{id}.c256", $"{id} · 256 callers", () => Callers(Api.RingMem, 256, tweak: nice));
        }

        // P9: min_wait batches under load (0: the default)
        foreach (int wait in new[] { 0, 10, 25, 50 })
        {
            Func<RingPoolOptions, RingPoolOptions> minWait = o => o with { MinWait = TimeSpan.FromMicroseconds(wait) };
            yield return new($"u.minwait.m{wait}.c64", $"min_wait {wait} µs · 64 callers", () => Callers(Api.RingMem, 64, tweak: minWait));
            yield return new($"u.minwait.m{wait}.c256", $"min_wait {wait} µs · 256 callers", () => Callers(Api.RingMem, 256, tweak: minWait));
            yield return new($"u.minwait.m{wait}.w5", $"min_wait {wait} µs · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: minWait));
        }

        // P10: the fallback engine (blocking calls on worker threads), as a process without io_uring gets it
        Func<RingPoolOptions, RingPoolOptions> threads = o => o with { LinuxBackend = LinuxBackend.Threads };
        foreach (int callers in new[] { 1, 16, 256 })
            yield return new($"u.threads.c{callers}", $"fallback engine · {callers} callers", () => Callers(Api.RingMem, callers, tweak: threads));
        yield return new("u.threads.wr16", "fallback engine · 16 writers", () => Callers(Api.RingMem, 16, tweak: threads, write: true));
        yield return new("u.threads.scan", "fallback engine · ScanAsync", () => Scans(ScanApi.RingScan, Pressure.None, tweak: threads));

        // P11: a cancellation token shared by every caller (registration on a single source)
        yield return new("u.cancel.none.c256", "no token · 256 callers", () => Callers(Api.RingMem, 256));
        yield return new("u.cancel.shared.c256", "one shared token · 256 callers", () => Callers(Api.RingMem, 256, token: s_sharedToken.Token));

        // P3: durable commits of 4 KiB, on one ring then 16
        foreach (int writers in new[] { 1, 16 })
        {
            yield return new($"u.commit.flush.w{writers}", $"write + FlushAsync · {writers} committer(s)", () => Commits(writers, Commit.Flush));
            yield return new($"u.commit.drain.w{writers}", $"write + FlushAsync(after preceding) · {writers} committer(s)", () => Commits(writers, Commit.Drain));
            yield return new($"u.commit.dsync.w{writers}", $"write-through on written extents · {writers} committer(s)", () => Commits(writers, Commit.WriteThrough));
            yield return new($"u.commit.unwritten.w{writers}", $"write-through on unwritten extents · {writers} committer(s)", () => Commits(writers, Commit.WriteThroughUnwritten));
        }

        // P4: a writer creating files, with and without extending them ahead
        foreach (bool extend in new[] { true, false })
            foreach (int parallelism in new[] { 1, 2 })
                yield return new($"u.newfile.{(extend ? "ext" : "noext")}.p{parallelism}", $"RingWriter, new 512 MiB files, {(extend ? "extended ahead" : "growing")} · {parallelism} ring(s)",
                    () => NewFiles(extend, parallelism));
    }

    private static readonly CancellationTokenSource s_sharedToken = new();

    private enum Commit { Flush, Drain, WriteThrough, WriteThroughUnwritten, Net, Group }

    /// <summary>
    /// Committers, each one 4 KiB durable record after the other. DiskRing kinds: each committer on a ring
    /// (RingPool.Run), in its own region of the file. <see cref="Commit.Net"/>: the best .NET code, one thread per
    /// committer writing synchronously on a NoBuffering + WriteThrough handle (O_DIRECT | O_DSYNC on Linux).
    /// <see cref="Commit.Group"/>: group commit, every committer appending to one <see cref="RingLog"/> (batches of at most
    /// <paramref name="maxBatch"/> bytes, <paramref name="batchesInFlight"/> writes in flight); a log half full is replaced by a
    /// new one over the same range.
    /// </summary>
    /// <param name="fromThreadPool">The committers are thread-pool code (the default: they are started on the rings).</param>
    /// <param name="starved">Every thread-pool worker is then blocked.</param>
    private static Setup Commits(int writers, Commit kind, Func<RingPoolOptions, RingPoolOptions>? tweak = null, int maxBatch = 64 << 10, int batchesInFlight = 16,
        bool fromThreadPool = false, bool starved = false)
    {
        const long Region = 1L << 20; // 256 records per committer, rewritten in turn: preparing 256 committers stays quick
        string path = Path.Combine(Path.GetDirectoryName(s_data)!, "commit-quick.bin");
        RingPoolOptions options = tweak is null ? new RingPoolOptions() : tweak(new RingPoolOptions());
        RingPool pool = NewPool(options);
        RingFile file = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, pool: pool);
        long size = Region * writers;
        if (kind == Commit.WriteThroughUnwritten)
        {
            file.SetLength(size);
            file.Preallocate(size); // unwritten extents under the end of file
        }
        else
        {
            MakeWritten(pool, file, size);
        }

        var load = new Workload(writers);
        RingLog? log = null;
        long logSize = Math.Max(size, 256L << 20), logRecords = 0, logWrites = 0;
        object rotation = new();
        var retired = new List<RingLog>();
        Task all;
        if (kind == Commit.Net)
        {
            var threads = new List<Task>();
            for (int w = 0; w < writers; w++)
            {
                int writer = w;
                var finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                new Thread(() =>
                {
                    NetCommitter(writer);
                    finished.SetResult();
                })
                { IsBackground = true, Name = $"committer {w}" }.Start();
                threads.Add(finished.Task);
            }

            all = Task.WhenAll(threads);
        }
        else
        {
            if (kind == Commit.Group)
            {
                if (logSize > size)
                    MakeWritten(pool, file, logSize);
                log = file.CreateLog(0, logSize, maxBatch, batchesInFlight);
            }
            all = fromThreadPool
                ? Task.WhenAll(Enumerable.Range(0, writers).Select(w => Task.Run(async () => await Committer(w))))
                : Task.WhenAll(Enumerable.Range(0, writers).Select(w => pool.Run(() => Committer(w))));
        }

        void NetCommitter(int w)
        {
            // Its own handle: Windows serializes the I/O of a synchronous handle shared between threads
            using SafeFileHandle own = Handles.Open(path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, Handles.NoBuffering | FileOptions.WriteThrough);
            using RingMemory memory = RingMemory.Allocate(Small);
            memory.GetSpan().Fill((byte)(w + 1));
            Histogram? latency = load.LatencyFor(w);
            long start = w * Region, offset = start;
            long[] counts = load.Counts;
            while (!load.Stop)
            {
                long t0 = latency is null ? 0 : Stopwatch.GetTimestamp();
                RandomAccess.Write(own, memory.Memory.Span, offset);
                offset = offset + Small == start + Region ? start : offset + Small;
                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t0);
                counts[w * 8]++;
            }
        }

        async ValueTask<bool> Committer(int w)
        {
            using RingMemory memory = RingMemory.Allocate(Small);
            memory.GetSpan().Fill((byte)(w + 1));
            Histogram? latency = load.LatencyFor(w);
            long start = w * Region, offset = start;
            long[] counts = load.Counts;
            while (!load.Stop)
            {
                long t0 = latency is null ? 0 : Stopwatch.GetTimestamp();
                switch (kind)
                {
                    case Commit.Flush:
                        await file.WriteAsync(offset, memory.Memory);
                        await file.FlushAsync(FlushMode.Data);
                        break;
                    case Commit.Drain:
                    {
                        ValueTask<int> write = file.WriteAsync(offset, memory.Memory);
                        ValueTask flush = file.FlushAsync(FlushMode.Data, afterPrecedingOperations: true);
                        await write;
                        await flush;
                        break;
                    }

                    case Commit.Group:
                    {
                        RingLog current = Volatile.Read(ref log)!;
                        if (current.Position > current.Length / 2)
                            Rotate(current);
                        await current.AppendAsync(memory.GetSpan());
                        break;
                    }
                    default:
                        await file.WriteAsync(offset, memory.Memory, writeThrough: true);
                        break;
                }

                offset = offset + Small == start + Region ? start : offset + Small;
                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t0);
                counts[w * 8]++;
            }

            return true;
        }

        Thread.Sleep(300);
        ManualResetEventSlim? gate = starved ? StarvePool() : null;
        return Window(load, async () =>
        {
            load.Stop = true;
            gate?.Set();
            await all;
            if (log is not null)
                await log.DisposeAsync();
            foreach (RingLog old in retired)
                await old.DisposeAsync();
            file.Dispose();
            await pool.DisposeAsync();
            File.Delete(path);
        }, note: log is null ? null : () => $", group commit: {(double)(logRecords + log.Records) / Math.Max(1, logWrites + log.Writes):F1} records per write");

        void Rotate(RingLog full)
        {
            lock (rotation)
            {
                if (log != full)
                    return;
                log = file.CreateLog(0, logSize, maxBatch, batchesInFlight);
                logRecords += full.Records;
                logWrites += full.Writes;
                retired.Add(full); // committers may still be appending to it: disposed with the last one
            }
        }
    }

    /// <summary>A writer creating 512 MiB files one after the other (two names, overwritten in turn).</summary>
    private static Setup NewFiles(bool extendAhead, int parallelism)
    {
        string dir = Path.GetDirectoryName(s_data)!;
        RingPool pool = NewPool(new RingPoolOptions { WriterExtendAhead = extendAhead });
        var load = new Workload(1);
        Task writer = Task.Run(async () =>
        {
            byte[] chunk = GC.AllocateUninitializedArray<byte>(Large);
            Random.Shared.NextBytes(chunk);
            long[] counts = load.Counts;
            for (int n = 0; !load.Stop; n++)
            {
                using RingFile file = RingFile.Open(Path.Combine(dir, $"newfile-quick-{n & 1}.bin"), FileMode.Create, FileAccess.ReadWrite, pool: pool);
                await using RingWriter w = file.CreateWriter(0, parallelism);
                for (int i = 0; i < 512 && !load.Stop; i++)
                {
                    await w.WriteAsync(chunk);
                    counts[0] += chunk.Length;
                }
            }
        });

        Thread.Sleep(300);
        return Window(load, async () =>
        {
            load.Stop = true;
            await writer;
            await pool.DisposeAsync();
            for (int n = 0; n < 2; n++)
                File.Delete(Path.Combine(dir, $"newfile-quick-{n}.bin"));
        }, unit: Large);
    }

    /// <summary>
    /// [0, size) of the file becomes written data: TrySetValidLength, or one pass of zeros (Windows without
    /// SeManageVolumePrivilege), so that what follows rewrites written extents. Not on a ring thread.
    /// </summary>
    private static void MakeWritten(RingPool pool, RingFile file, long size)
    {
        if (file.TrySetValidLength(size))
            return;
        if (file.Length < size)
            file.SetLength(size);
        Harness.WaitFor(pool.Run(async () =>
        {
            using RingMemory zeros = RingMemory.Allocate(Large);
            zeros.GetSpan().Clear();
            for (long position = 0; position < size; position += Large)
                await file.WriteAsync(position, zeros.Memory);
            await file.FlushAsync();
        }));
    }

    internal enum Append { Grow, Preallocated, Valid }

    /// <summary>
    /// One appender writing a log with WriteAsync at increasing offsets, each write awaited. Grow: the file
    /// is extended by every write. Preallocated: SetLength + Preallocate (unwritten extents under the end of file).
    /// Valid: TrySetValidLength (written extents). 2 GiB, then the log starts over (truncated again when it grows,
    /// preallocated again when it is preallocated).
    /// </summary>
    private static Setup Appends(Append mode, int block, bool writeThrough)
    {
        const long Size = 2L << 30;
        string path = Path.Combine(Path.GetDirectoryName(s_data)!, "append-quick.bin");
        RingPool pool = NewPool(new RingPoolOptions());
        RingFile file = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, pool: pool);
        void Prepare()
        {
            file.SetLength(0);
            if (mode == Append.Preallocated)
            {
                file.SetLength(Size);
                file.Preallocate(Size);
            }
            else if (mode == Append.Valid)
            {
                MakeWritten(pool, file, Size); // only before the run: the log then wraps around without preparing again
            }
        }

        Prepare();
        var load = new Workload(1);
        Task appender = pool.Run(async () =>
        {
            using RingMemory memory = RingMemory.Allocate(block);
            memory.GetSpan().Fill(0x5A);
            Histogram? latency = load.LatencyFor(0);
            long[] counts = load.Counts;
            long offset = 0;
            while (!load.Stop)
            {
                if (offset + block > Size)
                {
                    offset = 0;
                    if (mode != Append.Valid)
                        Prepare();
                }

                long t0 = Stopwatch.GetTimestamp();
                await file.WriteAsync(offset, memory.Memory, writeThrough);
                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t0);
                offset += block;
                counts[0]++;
            }
        });

        Thread.Sleep(300);
        return Window(load, async () =>
        {
            load.Stop = true;
            await appender;
            file.Dispose();
            await pool.DisposeAsync();
            File.Delete(path);
        });
    }

    /// <summary>Cases that exercise the Windows I/O ring itself (PoC pull API, IOCP, Windows-only knobs). F0 runs on Linux over /dev/null.</summary>
    private static bool IsWindowsOnly(string id) =>
        id.EndsWith(".pull") || id.Contains(".iocp.") || id.StartsWith("x.k11") || id.StartsWith("x.k15") || id.StartsWith("x.k6");
}
