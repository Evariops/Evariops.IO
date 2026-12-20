using System.Diagnostics;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

internal static partial class Quick
{
    /// <summary>
    /// Many files, each one opened, read whole and closed (a file server, a build): what an open costs, and what a scan
    /// costs when the file is too small for the adaptive read-ahead to reach its stride.
    /// </summary>
    private static IEnumerable<QuickCase> FileCases()
    {
        foreach (int callers in new[] { 1, 16, 64 })
        {
            yield return new($"files.open.c{callers}.net", $"small files, {callers} callers · File.OpenHandle + RandomAccess.ReadAsync NoBuffering", () => SmallFiles(ring: false, callers));
            yield return new($"files.open.c{callers}.ring", $"small files, {callers} callers · RingFile.Open + ReadAsync (default)", () => SmallFiles(ring: true, callers));
        }

        foreach (int size in new[] { 1 << 20, 4 << 20 })
        {
            string s = $"{size >> 20}m";
            foreach (int callers in new[] { 1, 16 })
            {
                yield return new($"files.scan.f{s}.c{callers}.net", $"files of {size >> 20} MiB read whole, {callers} caller{(callers == 1 ? "" : "s")} · File.OpenHandle + RandomAccess.ReadAsync 1 MiB", () => ScannedFiles(size, callers, ring: false));
                yield return new($"files.scan.f{s}.c{callers}.ring", $"files of {size >> 20} MiB read whole, {callers} caller{(callers == 1 ? "" : "s")} · RingFile.Open + ScanAsync (default)", () => ScannedFiles(size, callers, ring: true));
            }
        }
    }

    private const int ScannedFileCount = 64;

    /// <summary>
    /// Callers on the thread pool, each opening the next of 64 files of <paramref name="size"/> bytes, reading it whole
    /// and closing it: a scan on the rings, or reads of 1 MiB one after the other into the caller's memory for .NET.
    /// Counts files.
    /// </summary>
    private static Setup ScannedFiles(int size, int callers, bool ring)
    {
        string dir = Path.Combine(Path.GetDirectoryName(s_data)!, "scanned-files");
        Directory.CreateDirectory(dir);
        string[] paths = new string[ScannedFileCount];
        byte[] content = new byte[size];
        Random.Shared.NextBytes(content);
        for (int i = 0; i < paths.Length; i++)
        {
            paths[i] = Path.Combine(dir, $"scanned-{size >> 20}m-{i:D2}.bin");
            if (!File.Exists(paths[i]) || new FileInfo(paths[i]).Length != size)
                File.WriteAllBytes(paths[i], content);
        }

        RingPool? pool = ring ? NewPool(new RingPoolOptions()) : null;
        var load = new Workload(callers);
        int next = -1;
        Task all = Task.WhenAll(Enumerable.Range(0, callers).Select(w => Task.Run(async () =>
        {
            using RingMemory memory = RingMemory.Allocate(1 << 20);
            long[] counts = load.Counts;
            Histogram? latency = load.LatencyFor(w);
            long checksum = 0;
            while (!load.Stop)
            {
                string path = paths[(uint)Interlocked.Increment(ref next) % ScannedFileCount];
                long t0 = latency is null ? 0 : Stopwatch.GetTimestamp();
                long read = 0;
                if (pool is not null)
                {
                    using RingFile file = RingFile.Open(path, pool: pool);
                    await foreach (IoBlock block in file.ScanAsync(0, size))
                    {
                        checksum += block.Span[0];
                        read += block.Length;
                    }
                }
                else
                {
                    using SafeFileHandle handle = Handles.Open(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.Asynchronous | FileOptions.SequentialScan | Handles.NoBuffering);
                    for (long offset = 0; offset < size; offset += memory.Memory.Length)
                    {
                        int n = await RandomAccess.ReadAsync(handle, memory.Memory, offset);
                        checksum += memory.GetSpan()[0];
                        read += n;
                    }
                }

                if (read != size)
                    throw new InvalidOperationException($"{path}: {read} bytes read, {size} expected");
                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t0);
                counts[w * 8]++;
            }

            Interlocked.Add(ref load.Checksum, checksum);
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
