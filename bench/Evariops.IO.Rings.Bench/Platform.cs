using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

/// <summary>Sizes of the test files of <c>quick</c>: 32/16/8 GiB on Windows; a RAM disk needs smaller ones (<c>--data-gib</c>...).</summary>
internal static class Sizes
{
    public static int DataGiB { get; set; } = 32;

    public static int WriteGiB { get; set; } = 16;

    public static int StreamGiB { get; set; } = 8;
}

/// <summary>What differs between Windows, Linux and macOS in the benchmark itself.</summary>
internal static class Handles
{
    private const int O_DSYNC = 0x1000;

    /// <summary>
    /// A file whose transfers bypass the system's cache, for the .NET baselines. .NET has no public option for
    /// it, so the system is asked: FILE_FLAG_NO_BUFFERING on Windows, O_DIRECT on Linux, F_NOCACHE on macOS.
    /// On Linux RandomAccess then calls pread/pwrite on the handle (on the thread pool for the async methods, as for
    /// every file there).
    /// </summary>
    public static SafeFileHandle OpenUnbuffered(string path, FileMode mode, FileAccess access, FileShare share, FileOptions options = FileOptions.None)
    {
        if (OperatingSystem.IsMacOS())
        {
            SafeFileHandle handle = File.OpenHandle(path, mode, access, share, options);
            if (!MacOS.BypassCache((int)handle.DangerousGetHandle()))
                throw new IOException($"{path} cannot bypass the cache: {Marshal.GetLastPInvokeErrorMessage()}");
            return handle;
        }

        if (!OperatingSystem.IsLinux())
        {
            // The values of FileMode (1 to 5), FileShare and FileOptions are those of Win32.
            uint desired = (access.HasFlag(FileAccess.Read) ? Native.GENERIC_READ : 0) | (access.HasFlag(FileAccess.Write) ? Native.GENERIC_WRITE : 0);
            SafeFileHandle handle = Native.CreateFileW(path, desired, (uint)share, 0, (uint)mode, unchecked((uint)options) | Native.FILE_FLAG_NO_BUFFERING, 0);
            if (handle.IsInvalid)
                throw new IOException($"Cannot open {path}: {Marshal.GetLastPInvokeErrorMessage()}");
            return handle;
        }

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
            flags |= O_DSYNC;
        int fd = Linux.open(path, flags, 0x1B6);
        if (fd < 0)
            throw new IOException($"Cannot open {path}: {Linux.ErrorMessage(Marshal.GetLastPInvokeError())}");
        return new SafeFileHandle(fd, ownsHandle: true);
    }
}

/// <summary>Disk space reserved ahead of the writes, to measure what it is worth against written extents.</summary>
internal static class Reserved
{
    private const int FALLOC_FL_KEEP_SIZE = 1;
    private const int FileAllocationInfo = 5;

    /// <summary>
    /// Reserves disk space for <paramref name="bytes"/> without moving the end of file, so the file system can
    /// allocate few, large extents up front.
    /// </summary>
    /// <remarks>
    /// Linux: the reserved extents are "unwritten" until written once, and a write-through write into them waits
    /// for the file system to convert them (measured: 2.7 times slower commits than on written extents). For a log
    /// or any file of durable writes, use <see cref="RingFile.TrySetValidLength"/>, which leaves written extents.
    /// </remarks>
    public static void Preallocate(this RingFile file, long bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        bool reserved = OperatingSystem.IsLinux()
            ? bytes == 0 || Linux.fallocate((int)file.Handle.DangerousGetHandle(), FALLOC_FL_KEEP_SIZE, 0, bytes) == 0
            : OperatingSystem.IsMacOS() ? bytes == 0 || MacBench.Reserve((int)file.Handle.DangerousGetHandle(), bytes)
            : SetFileInformationByHandle(file.Handle, FileAllocationInfo, in bytes, sizeof(long)) != 0;
        if (!reserved)
            throw new IOException($"Preallocate failed for '{file.Path}': {Marshal.GetLastPInvokeErrorMessage()}");
    }

    /// <summary>FILE_ALLOCATION_INFO: one 64-bit size.</summary>
    [DllImport("kernel32.dll", ExactSpelling = true, SetLastError = true)]
    private static extern int SetFileInformationByHandle(SafeFileHandle handle, int fileInformationClass, in long info, uint size);
}

/// <summary>macOS: the calls only the benchmark makes. The library's own, and why fcntl has so many parameters, are in Interop/MacOS.cs.</summary>
internal static unsafe class MacBench
{
    private const string LibSystem = "/usr/lib/libSystem.B.dylib";

    [StructLayout(LayoutKind.Sequential)]
    private struct Store // fstore_t
    {
        public uint Flags;
        public int From;
        public long Offset, Length, Allocated;
    }

    [DllImport(LibSystem, SetLastError = true)]
    private static extern int fcntl(int fd, int command, nint r2, nint r3, nint r4, nint r5, nint r6, nint r7, Store* store);

    /// <summary>Reserves disk space after what the file has, without moving its end.</summary>
    public static bool Reserve(int fd, long bytes)
    {
        const int F_PREALLOCATE = 42, F_PEOFPOSMODE = 3;
        const uint F_ALLOCATEALL = 4;
        Store store = new() { Flags = F_ALLOCATEALL, From = F_PEOFPOSMODE, Length = bytes };
        return fcntl(fd, F_PREALLOCATE, 0, 0, 0, 0, 0, 0, &store) != -1;
    }

    [DllImport(LibSystem, SetLastError = true)]
    private static extern int msync(nint address, nuint length, int flags);

    /// <summary>Drops the pages of a file from the system's cache, once they are written back: what a mapping invalidates.</summary>
    public static void PurgeCache(string path)
    {
        const int MS_INVALIDATE = 2, MS_SYNC = 0x10;
        long length = File.Exists(path) ? new FileInfo(path).Length : 0;
        if (length == 0)
            return;
        using SafeFileHandle file = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
        nint mapped = Linux.mmap(0, (nuint)length, Linux.PROT_READ, Linux.MAP_SHARED, (int)file.DangerousGetHandle(), 0); // the same call, and these flags too
        if (mapped == Linux.MAP_FAILED)
            throw new IOException($"Cannot map {path} to purge it: {Marshal.GetLastPInvokeErrorMessage()}");
        bool purged = msync(mapped, (nuint)length, MS_SYNC | MS_INVALIDATE) == 0;
        string reason = Marshal.GetLastPInvokeErrorMessage();
        _ = Linux.munmap(mapped, (nuint)length);
        if (!purged)
            throw new IOException($"Cannot purge {path}: {reason}");
    }

    [DllImport(LibSystem)]
    private static extern int sysctlbyname([MarshalAs(UnmanagedType.LPUTF8Str)] string name, byte* value, nuint* length, nint newValue, nuint newLength);

    public static string CpuModel()
    {
        byte* text = stackalloc byte[128];
        nuint length = 127;
        text[127] = 0;
        return sysctlbyname("machdep.cpu.brand_string", text, &length, 0, 0) == 0 ? Marshal.PtrToStringUTF8((nint)text) ?? "?" : "?";
    }

    [DllImport(LibSystem)]
    private static extern uint mach_host_self();

    [DllImport(LibSystem)]
    private static extern int host_statistics(uint host, int flavor, uint* info, uint* count);

    private static readonly uint s_host = mach_host_self(); // each call takes a reference

    /// <summary>Busy seconds of the whole machine since boot, summed over its processors (ticks of 10 ms).</summary>
    public static double BusySeconds()
    {
        const int HOST_CPU_LOAD_INFO = 3;
        uint* ticks = stackalloc uint[4]; // user, system, idle, nice
        uint count = 4;
        return host_statistics(s_host, HOST_CPU_LOAD_INFO, ticks, &count) == 0 ? ((double)ticks[0] + ticks[1] + ticks[3]) / 100 : 0;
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

    /// <summary>Times thread <paramref name="tid"/> of this process was preempted (its involuntary context switches), or 0.</summary>
    public static long Preemptions(int tid)
    {
        if (tid == 0)
            return 0;
        try
        {
            foreach (string line in File.ReadLines($"/proc/self/task/{tid}/status"))
            {
                if (line.StartsWith("nonvoluntary_ctxt_switches:", StringComparison.Ordinal))
                    return long.Parse(line.AsSpan(line.IndexOf(':') + 1).Trim(), CultureInfo.InvariantCulture);
            }
        }
        catch (IOException)
        {
            // a ring whose thread ended
        }

        return 0;
    }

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
    /// Linux mechanisms ("linux." cases), each against the code path it replaced: ring thread priority, the fallback
    /// engine, cancellation, durable commits and writers that extend files ahead.
    /// </summary>
    private static IEnumerable<QuickCase> LinuxCases()
    {
        // Ring threads at nice -5 (the AboveNormal default) against nice 0
        foreach ((ThreadPriority priority, string id) in new[] { (ThreadPriority.AboveNormal, "above"), (ThreadPriority.Normal, "normal") })
        {
            Func<RingPoolOptions, RingPoolOptions> nice = o => o with { Priority = priority };
            yield return new($"linux.nice.{id}.busy", $"{id} · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: nice));
            yield return new($"linux.nice.{id}.w50", $"{id} · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: nice));
            yield return new($"linux.nice.{id}.c256", $"{id} · 256 callers", () => Callers(Api.RingMem, 256, tweak: nice));
        }

        // The fallback engine (blocking calls on worker threads), as a process without io_uring gets it
        Func<RingPoolOptions, RingPoolOptions> threads = o => o with { LinuxBackend = LinuxBackend.Threads };
        foreach (int callers in new[] { 1, 16, 256 })
            yield return new($"linux.threads.c{callers}", $"fallback engine · {callers} callers", () => Callers(Api.RingMem, callers, tweak: threads));
        yield return new("linux.threads.wr16", "fallback engine · 16 writers", () => Callers(Api.RingMem, 16, tweak: threads, write: true));
        yield return new("linux.threads.scan", "fallback engine · ScanAsync", () => Scans(ScanApi.RingScan, Pressure.None, tweak: threads));

        // A cancellation token shared by every caller (one registration per ring and token)
        yield return new("linux.cancel.none.c256", "no token · 256 callers", () => Callers(Api.RingMem, 256));
        yield return new("linux.cancel.shared.c256", "one shared token · 256 callers", () => Callers(Api.RingMem, 256, token: s_sharedToken.Token));

        // Durable commits of 4 KiB, on one ring then 16
        foreach (int writers in new[] { 1, 16 })
        {
            yield return new($"linux.commit.flush.w{writers}", $"write + FlushAsync · {writers} committer(s)", () => Commits(writers, Commit.Flush));
            yield return new($"linux.commit.dsync.w{writers}", $"write-through on written extents · {writers} committer(s)", () => Commits(writers, Commit.WriteThrough));
            yield return new($"linux.commit.unwritten.w{writers}", $"write-through on unwritten extents · {writers} committer(s)", () => Commits(writers, Commit.WriteThroughUnwritten));
        }

        // A writer creating files, with and without extending them ahead
        foreach (bool extend in new[] { true, false })
            foreach (int parallelism in new[] { 1, 2 })
                yield return new($"linux.newfile.{(extend ? "ext" : "noext")}.p{parallelism}", $"RingWriter, new 512 MiB files, {(extend ? "extended ahead" : "growing")} · {parallelism} ring(s)",
                    () => NewFiles(extend, parallelism));
    }

    private static readonly CancellationTokenSource s_sharedToken = new();

    private enum Commit { Flush, WriteThrough, WriteThroughUnwritten, Net }

    /// <summary>
    /// Committers, each one 4 KiB durable record after the other. Evariops.IO.Rings kinds: each committer on a ring
    /// (RingPool.Run), in its own region of the file. <see cref="Commit.Net"/>: the best .NET code, one thread per
    /// committer writing synchronously on an unbuffered WriteThrough handle (O_DIRECT | O_DSYNC on Linux).
    /// </summary>
    /// <param name="fromThreadPool">The committers are thread-pool code (the default: they are started on the rings).</param>
    /// <param name="starved">Every thread-pool worker is then blocked.</param>
    /// <param name="flushMode">The flush of <see cref="Commit.Flush"/> (default: that of RingFile.FlushAsync()).</param>
    private static Setup Commits(int writers, Commit kind, Func<RingPoolOptions, RingPoolOptions>? tweak = null,
        bool fromThreadPool = false, bool starved = false, FlushMode? flushMode = null)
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
            all = fromThreadPool
                ? Task.WhenAll(Enumerable.Range(0, writers).Select(w => Task.Run(async () => await Committer(w))))
                : Task.WhenAll(Enumerable.Range(0, writers).Select(w => pool.Run(() => Committer(w))));
        }

        void NetCommitter(int w)
        {
            // Its own handle: Windows serializes the I/O of a synchronous handle shared between threads
            using SafeFileHandle own = Handles.OpenUnbuffered(path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, FileOptions.WriteThrough);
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
                        await file.FlushAsync(flushMode ?? RingFile.DefaultFlush);
                        break;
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
            file.Dispose();
            await pool.DisposeAsync();
            File.Delete(path);
        });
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
                await using RingWriter w = file.CreateWriter(0, parallelism, bufferCount: 8, bufferSize: 0);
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

    /// <summary>Cases built on Windows calls (the IOCP baseline). F0 runs on Linux over /dev/null.</summary>
    private static bool IsWindowsOnly(string id) => id.Contains(".iocp.");
}
