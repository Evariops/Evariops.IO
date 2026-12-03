using System.Diagnostics;
using Microsoft.Win32.SafeHandles;

namespace DiskRing.Bench;

internal static partial class Quick
{
    /// <summary>
    /// Phase 13: what the integration scenarios did not cover. A starved thread pool for the consumers that always
    /// resume through it (a scan, a stream, a log appended from thread-pool code), and a garbage collector that stops
    /// every thread many times per second.
    /// </summary>
    private static IEnumerable<QuickCase> Phase13Cases()
    {
        // The consumer of a scan or of a stream resumes on the thread pool: what is left of it when the pool is starved?
        yield return new("p13.scan.starved.fs", "sequential read, thread pool starved · FileStream.ReadAsync 1 MiB", () => Scans(ScanApi.FileStream, Pressure.Starved));
        yield return new("p13.scan.starved.stream", "sequential read, thread pool starved · RingStream.ReadAsync 1 MiB", () => Scans(ScanApi.RingStream, Pressure.Starved));
        yield return new("p13.scan.starved.scan", "sequential read, thread pool starved · ScanAsync", () => Scans(ScanApi.RingScan, Pressure.Starved));

        // Durable commits issued by thread-pool code, then the pool starved
        foreach (int writers in new[] { 16, 64 })
        {
            yield return new($"p13.commit.pool.dsync.w{writers}", $"commits from the thread pool · {writers} committers, write-through write per commit", () => Commits(writers, Commit.WriteThrough, fromThreadPool: true));
            yield return new($"p13.commit.pool.group.w{writers}", $"commits from the thread pool · {writers} committers, RingLog", () => Commits(writers, Commit.Group, fromThreadPool: true));
            yield return new($"p13.commit.starved.dsync.w{writers}", $"commits from the thread pool, starved · {writers} committers, write-through write per commit", () => Commits(writers, Commit.WriteThrough, fromThreadPool: true, starved: true));
            yield return new($"p13.commit.starved.group.w{writers}", $"commits from the thread pool, starved · {writers} committers, RingLog", () => Commits(writers, Commit.Group, fromThreadPool: true, starved: true));
        }

        // Garbage collections while callers read: each one stops the ring threads in the middle of whatever they run
        foreach (int callers in new[] { 16, 256 })
        {
            yield return new($"p13.gc.c{callers}.net", $"{callers} callers, garbage collector busy · RandomAccess.ReadAsync NoBuffering", () => Callers(Api.Net, callers, pressure: Pressure.Collecting));
            yield return new($"p13.gc.c{callers}.ring", $"{callers} callers, garbage collector busy · DiskRing leases (default)", () => Callers(Api.Ring, callers, pressure: Pressure.Collecting));
            yield return new($"p13.gc.c{callers}.ring.resume", $"{callers} callers, garbage collector busy · DiskRing ResumeCallersOnRing", () => Callers(Api.Ring, callers, pressure: Pressure.Collecting, tweak: o => o with { ResumeCallersOnRing = true }));
        }

        // Many small files: each one opened, read whole and closed (a file server, a build): what an open costs
        foreach (int callers in new[] { 1, 16, 64 })
        {
            yield return new($"p13.files.c{callers}.net", $"small files, {callers} callers · File.OpenHandle + RandomAccess.ReadAsync NoBuffering", () => SmallFiles(ring: false, callers));
            yield return new($"p13.files.c{callers}.ring", $"small files, {callers} callers · RingFile.Open + ReadAsync (default)", () => SmallFiles(ring: true, callers));
        }

        // Longer pauses: a blocking full collection of a live graph of 2 million objects, ten times per second
        yield return new("p13.pause.c256.net", "256 callers, every thread stopped 10 times per second · RandomAccess.ReadAsync NoBuffering", () => Callers(Api.Net, 256, pressure: Pressure.Pausing));
        yield return new("p13.pause.c256.ring", "256 callers, every thread stopped 10 times per second · DiskRing leases (default)", () => Callers(Api.Ring, 256, pressure: Pressure.Pausing));
        yield return new("p13.pause.c256.ring.resume", "256 callers, every thread stopped 10 times per second · DiskRing ResumeCallersOnRing", () => Callers(Api.Ring, 256, pressure: Pressure.Pausing, tweak: o => o with { ResumeCallersOnRing = true }));
    }

    private const int SmallFileCount = 512, SmallFileSize = 64 << 10;

    /// <summary>
    /// Callers on the thread pool, each opening the next of 512 files of 64 KiB, reading it in four reads of 16 KiB into
    /// its own memory and closing it. Counts files.
    /// </summary>
    private static Setup SmallFiles(bool ring, int callers)
    {
        string dir = Path.Combine(Path.GetDirectoryName(s_data)!, "small-files");
        Directory.CreateDirectory(dir);
        string[] paths = new string[SmallFileCount];
        byte[] content = new byte[SmallFileSize];
        Random.Shared.NextBytes(content);
        for (int i = 0; i < paths.Length; i++)
        {
            paths[i] = Path.Combine(dir, $"small-{i:D3}.bin");
            if (!File.Exists(paths[i]) || new FileInfo(paths[i]).Length != SmallFileSize)
                File.WriteAllBytes(paths[i], content);
        }

        RingPool? pool = ring ? NewPool(new RingPoolOptions()) : null;
        var load = new Workload(callers);
        int next = -1;
        Task all = Task.WhenAll(Enumerable.Range(0, callers).Select(w => Task.Run(async () =>
        {
            using RingMemory memory = RingMemory.Allocate(SmallFileSize / 4);
            long[] counts = load.Counts;
            Histogram? latency = load.LatencyFor(w);
            while (!load.Stop)
            {
                string path = paths[(uint)Interlocked.Increment(ref next) % SmallFileCount];
                long t0 = latency is null ? 0 : Stopwatch.GetTimestamp();
                if (pool is not null)
                {
                    using RingFile file = RingFile.Open(path, pool: pool);
                    for (long offset = 0; offset < SmallFileSize; offset += SmallFileSize / 4)
                        await file.ReadAsync(offset, memory.Memory);
                }
                else
                {
                    // Handles.Open: unbuffered on Linux too (O_DIRECT), or .NET would read these files from the page cache
                    using SafeFileHandle handle = Handles.Open(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.Asynchronous | Handles.NoBuffering);
                    for (long offset = 0; offset < SmallFileSize; offset += SmallFileSize / 4)
                        await RandomAccess.ReadAsync(handle, memory.Memory, offset);
                }

                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t0);
                counts[w * 8]++;
            }
        })));

        Thread.Sleep(300);
        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            if (pool is not null)
                await pool.DisposeAsync();
        });
    }
}
