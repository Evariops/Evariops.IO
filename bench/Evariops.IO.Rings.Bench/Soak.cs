using System.Diagnostics;
using System.IO.Pipes;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings.Bench;

/// <summary>
/// Endurance with verification and fault injection (step 3.6 of the post-mortem plan). Flows in the three modes on four
/// shared files: reads into the caller's memory and leased, write-through writes, grouped reads, scans, ring code,
/// cancellations, files opened and closed, a pool created and disposed every few seconds, reads on a device that never
/// answers (cancelled). Every 4 KiB block carries its offset and its generation; every read is checked, unless a writer
/// was changing that block meanwhile (a sequence count per block says so). The library's race windows are open, with a
/// random yield at each. A watchdog prints the rings when an operation lasts more than 10 s. At the end: nothing in
/// flight or waiting, every slab freed, the process's memory stable. The seed is printed, to replay.
/// </summary>
internal static class Soak
{
    private const int Block = 4096, FileCount = 4, BlocksPerFile = 4096; // 16 MiB a file
    private const int SettledSeconds = 120; // the working set stops growing after about two minutes
    private static readonly long s_start = Stopwatch.GetTimestamp();
    private static volatile bool s_stop;
    private static string? s_failure;
    private static long s_ops, s_verified, s_skipped, s_cancelled, s_poolsCycled, s_hungCancelled;
    private static readonly long[][] s_versions = Enumerable.Range(0, FileCount).Select(_ => new long[BlocksPerFile]).ToArray();
    private static readonly long[][] s_generations = Enumerable.Range(0, FileCount).Select(_ => new long[BlocksPerFile]).ToArray();
    private static readonly List<long[]> s_busy = []; // per flow: when its current operation started (0: none)

    public static async Task<int> RunAsync(string dir, double seconds, int? seedArgument)
    {
        // Before anything of the library is touched: RaceWindow reads the switch once
        AppContext.SetSwitch("Evariops.IO.Rings.RaceWindows", true);
        int seed = seedArgument ?? Environment.TickCount;
        Console.WriteLine($"soak | {seconds:F0} s | seed {seed} (replay: soak --seed {seed}) | {RingEngine.PlatformDescription}");
        RaceWindow.Hook = _ => { if (Random.Shared.Next(32) == 0) Thread.Yield(); };
        RaceWindow.SignalHook = () => { if (Random.Shared.Next(64) == 0) Thread.Yield(); };

        string soakDir = Path.Combine(dir, "soak");
        Directory.CreateDirectory(soakDir);
        string[] paths = Enumerable.Range(0, FileCount).Select(f => Path.Combine(soakDir, $"soak-{f}.bin")).ToArray();
        for (int f = 0; f < FileCount; f++)
            WriteInitial(paths[f], f);

        var ringPool = new RingPool(new RingPoolOptions { Rings = 8 });
        var threadPoolPool = new RingPool(new RingPoolOptions { Rings = 4, Resume = ResumeMode.ThreadPool });
        RingFile[] onRing = paths.Select(p => RingFile.Open(p, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, pool: ringPool)).ToArray();
        RingFile[] onPool = paths.Select(p => RingFile.Open(p, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, pool: threadPoolPool)).ToArray();

        var flows = new List<Task>();
        int id = 0;
        Task Flow(Func<Random, long[], Task> body)
        {
            var busy = new long[1];
            lock (s_busy)
                s_busy.Add(busy);
            var random = new Random(seed + id++);
            return Task.Run(async () =>
            {
                try
                {
                    await body(random, busy);
                }
                catch (Exception e) when (!s_stop)
                {
                    Fail($"flow failed: {e}");
                }
            });
        }

        for (int i = 0; i < 12; i++)
            flows.Add(Flow((r, b) => Reads(onRing, r, b, lease: i % 3 == 0)));
        for (int i = 0; i < 6; i++)
            flows.Add(Flow((r, b) => Reads(onPool, r, b, lease: i % 2 == 0)));
        for (int w = 0; w < 4; w++)
        {
            int writer = w;
            flows.Add(Flow((r, b) => Writes(writer % 2 == 0 ? onRing : onPool, writer, 4, r, b)));
        }

        for (int i = 0; i < 2; i++)
            flows.Add(Flow((r, b) => GroupedReads(onRing, r, b)));
        flows.Add(Flow((r, b) => Scans(onRing, r, b)));
        flows.Add(Flow((r, b) => Scans(onPool, r, b)));
        for (int i = 0; i < 4; i++)
            flows.Add(Flow((r, b) => ringPool.Run(async () => { await Reads(onRing, r, b, lease: false); return true; })));
        // EVARIOPS_IO_RINGS_SOAK_SKIP=cancel,opens,pools,hung,races: flows (and the race windows) left out, to find a culprit
        string skip = Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_SOAK_SKIP") ?? "";
        if (!skip.Contains("cancel"))
            flows.Add(Flow((r, b) => Cancellations(onRing, r, b)));
        if (!skip.Contains("opens"))
            flows.Add(Flow((r, b) => OpensAndCloses(paths, ringPool, r, b)));
        if (!skip.Contains("pools"))
            flows.Add(Flow((r, b) => PoolsCreatedAndDisposed(paths, r, b)));
        Task hung = skip.Contains("hung") ? Task.CompletedTask : Task.Run(() => HungDevice(soakDir, ringPool));
        if (skip.Contains("races"))
            RaceWindow.Hook = null;

        var watchdog = new Thread(() => Watch(ringPool, threadPoolPool)) { IsBackground = true, Name = "soak watchdog" };
        watchdog.Start();
        long end = Stopwatch.GetTimestamp() + (long)(seconds * Stopwatch.Frequency);
        long firstMemory = 0, lastMemory = 0;
        while (Stopwatch.GetTimestamp() < end && s_failure is null)
        {
            await Task.Delay(10_000);
            long memory = Environment.WorkingSet;
            // Once the flows, the pools that come and go and the collector's budgets have settled: compared with its value
            // at 30 s, a sound run of more than two minutes failed
            if (Elapsed() >= SettledSeconds && firstMemory == 0)
                firstMemory = memory;
            lastMemory = memory;
            Console.WriteLine($"[{Elapsed(),5:F0} s] operations {Volatile.Read(ref s_ops):N0}, verified {Volatile.Read(ref s_verified):N0}, skipped while written {Volatile.Read(ref s_skipped):N0}, cancelled {Volatile.Read(ref s_cancelled):N0}, pools cycled {Volatile.Read(ref s_poolsCycled)}, hung reads cancelled {Volatile.Read(ref s_hungCancelled)}, working set {memory >> 20} MiB");
        }

        s_stop = true;
        Task all = Task.WhenAll(flows.Append(hung));
        if (await Task.WhenAny(all, Task.Delay(TimeSpan.FromSeconds(60))) != all)
            Fail("the flows did not end within 60 s of the stop:\n" + State(ringPool, threadPoolPool));

        // At rest: nothing in flight, nothing waiting, then every slab freed
        RingPoolStatistics a = ringPool.GetStatistics(), b2 = threadPoolPool.GetStatistics();
        if (a.InFlight + a.Waiting + b2.InFlight + b2.Waiting != 0)
            Fail($"at rest, operations still out: ring pool {a.InFlight} in flight, {a.Waiting} waiting; thread-pool pool {b2.InFlight}, {b2.Waiting}");
        foreach (RingFile file in onRing.Concat(onPool))
            file.Dispose();
        await ringPool.DisposeAsync();
        await threadPoolPool.DisposeAsync();
        for (int i = 0; i < 100 && RingEngine.LiveSlabs != 0; i++)
            await Task.Delay(50);
        if (RingEngine.LiveSlabs != 0)
            Fail($"{RingEngine.LiveSlabs} slab(s) not freed after every pool was disposed (a lease lost)");
        if (firstMemory > 0 && lastMemory > firstMemory * 3 / 2 + (64L << 20))
            Fail($"the working set grew from {firstMemory >> 20} MiB (at {SettledSeconds} s) to {lastMemory >> 20} MiB");

        Console.WriteLine(s_failure is null
            ? $"soak OK | seed {seed} | {Volatile.Read(ref s_ops):N0} operations, {Volatile.Read(ref s_verified):N0} reads verified, {Volatile.Read(ref s_cancelled):N0} cancelled, {s_poolsCycled} pools cycled, {s_hungCancelled} hung reads cancelled, working set {(firstMemory > 0 ? $"{firstMemory >> 20} → " : "")}{lastMemory >> 20} MiB{(firstMemory > 0 ? "" : $" (its growth is checked from {SettledSeconds} s on: run it longer)")}"
            : $"soak FAILED | seed {seed} | {s_failure}");
        return s_failure is null ? 0 : 1;
    }

    private static double Elapsed() => Stopwatch.GetElapsedTime(s_start).TotalSeconds;

    private static void Fail(string message)
    {
        if (Interlocked.CompareExchange(ref s_failure, message, null) is null)
            Console.WriteLine($"FAILURE at {Elapsed():F1} s: {message}");
        s_stop = true;
    }

    // ---- The blocks: offset and generation in the first 16 bytes, a pattern of both in the rest ----

    private static void Stamp(Span<byte> block, long offset, long generation)
    {
        BitConverter.TryWriteBytes(block, offset);
        BitConverter.TryWriteBytes(block[8..], generation);
        byte seed = (byte)((offset / Block * 31) + (generation * 17));
        for (int i = 16; i < block.Length; i++)
            block[i] = (byte)(seed + i);
    }

    /// <summary>Whether the block is whole, at its offset; its generation may be any the block has had.</summary>
    private static bool Whole(ReadOnlySpan<byte> block, long offset)
    {
        if (BitConverter.ToInt64(block) != offset)
            return false;
        long generation = BitConverter.ToInt64(block[8..]);
        byte seed = (byte)((offset / Block * 31) + (generation * 17));
        for (int i = 16; i < block.Length; i++)
        {
            if (block[i] != (byte)(seed + i))
                return false;
        }

        return true;
    }

    private static void WriteInitial(string path, int file)
    {
        byte[] all = new byte[BlocksPerFile * Block];
        for (int b = 0; b < BlocksPerFile; b++)
            Stamp(all.AsSpan(b * Block, Block), (long)b * Block, 0);
        using var stream = new FileStream(path, FileMode.Create);
        stream.Write(all);
        stream.Flush(flushToDisk: true);
    }

    /// <summary>A block's sequence count before a read: odd while a writer changes it.</summary>
    private static long Before(int file, int block) => Volatile.Read(ref s_versions[file][block]);

    /// <summary>Checks a block read, unless a writer changed it meanwhile.</summary>
    private static void Check(ReadOnlySpan<byte> data, int file, int block, long before, string how)
    {
        if ((before & 1) != 0 || Volatile.Read(ref s_versions[file][block]) != before)
        {
            Interlocked.Increment(ref s_skipped);
            return;
        }

        if (!Whole(data, (long)block * Block))
            Fail($"{how}: file {file}, block {block} read wrong (header offset {BitConverter.ToInt64(data)}, generation {BitConverter.ToInt64(data[8..])}; last written generation {Volatile.Read(ref s_generations[file][block])})");
        Interlocked.Increment(ref s_verified);
    }

    private static void Busy(long[] busy) => Volatile.Write(ref busy[0], Stopwatch.GetTimestamp());

    private static void Idle(long[] busy) => Volatile.Write(ref busy[0], 0);

    // ---- The flows ----

    private static async Task Reads(RingFile[] files, Random random, long[] busy, bool lease)
    {
        using var memory = RingMemory.Allocate(Block);
        while (!s_stop)
        {
            int f = random.Next(FileCount), b = random.Next(BlocksPerFile);
            long before = Before(f, b);
            Busy(busy);
            if (lease)
            {
                using IoLease read = await files[f].ReadAsync((long)b * Block, Block);
                Idle(busy);
                Check(read.Span, f, b, before, "leased read");
            }
            else
            {
                int n = await files[f].ReadAsync((long)b * Block, memory.Memory);
                Idle(busy);
                if (n != Block)
                    Fail($"read of {n} bytes instead of {Block}");
                Check(memory.GetSpan(), f, b, before, "read");
            }

            Interlocked.Increment(ref s_ops);
        }
    }

    private static async Task Writes(RingFile[] files, int writer, int writers, Random random, long[] busy)
    {
        using var memory = RingMemory.Allocate(Block);
        while (!s_stop)
        {
            int f = random.Next(FileCount);
            int b = random.Next(BlocksPerFile / writers) * writers + writer; // the blocks of this writer only
            long generation = s_generations[f][b] + 1;
            Stamp(memory.GetSpan(), (long)b * Block, generation);
            Interlocked.Increment(ref s_versions[f][b]); // odd: being written
            Busy(busy);
            await files[f].WriteAsync((long)b * Block, memory.Memory, writeThrough: true);
            Idle(busy);
            Volatile.Write(ref s_generations[f][b], generation);
            Interlocked.Increment(ref s_versions[f][b]); // even: written
            Interlocked.Increment(ref s_ops);
        }
    }

    private static async Task GroupedReads(RingFile[] files, Random random, long[] busy)
    {
        long[] offsets = new long[16];
        long[] before = new long[16];
        while (!s_stop)
        {
            int f = random.Next(FileCount);
            for (int i = 0; i < offsets.Length; i++)
            {
                int b = random.Next(BlocksPerFile);
                offsets[i] = (long)b * Block;
                before[i] = Before(f, b);
            }

            Busy(busy);
            await foreach (IoBlock block in files[f].ReadManyAsync(offsets, Block))
                Check(block.Span, f, (int)(block.Offset / Block), before[block.Index], "grouped read");
            Idle(busy);
            Interlocked.Add(ref s_ops, offsets.Length);
        }
    }

    private static async Task Scans(RingFile[] files, Random random, long[] busy)
    {
        while (!s_stop)
        {
            int f = random.Next(FileCount);
            long[] before = (long[])s_versions[f].Clone();
            Busy(busy);
            await foreach (IoBlock chunk in files[f].ScanAsync())
            {
                Busy(busy);
                for (int at = 0; at + Block <= chunk.Length; at += Block)
                {
                    int b = (int)((chunk.Offset + at) / Block);
                    Check(chunk.Span.Slice(at, Block), f, b, before[b], "scan");
                }

                if (s_stop)
                    break;
            }

            Idle(busy);
            Interlocked.Increment(ref s_ops);
        }
    }

    private static async Task Cancellations(RingFile[] files, Random random, long[] busy)
    {
        using var memory = RingMemory.Allocate(Block);
        while (!s_stop)
        {
            int f = random.Next(FileCount), b = random.Next(BlocksPerFile);
            long before = Before(f, b);
            using var cts = new CancellationTokenSource();
            ValueTask<int> read = files[f].ReadAsync((long)b * Block, memory.Memory, cts.Token);
            if (random.Next(2) == 0)
                cts.Cancel();
            Busy(busy);
            try
            {
                int n = await read;
                Idle(busy);
                if (n == Block)
                    Check(memory.GetSpan(), f, b, before, "cancellable read");
            }
            catch (OperationCanceledException)
            {
                Idle(busy);
                Interlocked.Increment(ref s_cancelled);
            }

            Interlocked.Increment(ref s_ops);
        }
    }

    private static async Task OpensAndCloses(string[] paths, RingPool pool, Random random, long[] busy)
    {
        using var memory = RingMemory.Allocate(Block);
        while (!s_stop)
        {
            int f = random.Next(FileCount);
            using RingFile file = RingFile.Open(paths[f], FileMode.Open, FileAccess.Read, FileShare.ReadWrite, pool: pool);
            for (int i = 0; i < 20 && !s_stop; i++)
            {
                int b = random.Next(BlocksPerFile);
                long before = Before(f, b);
                Busy(busy);
                await file.ReadAsync((long)b * Block, memory.Memory);
                Idle(busy);
                Check(memory.GetSpan(), f, b, before, "read of a file opened for it");
                Interlocked.Increment(ref s_ops);
            }
        }
    }

    private static async Task PoolsCreatedAndDisposed(string[] paths, Random random, long[] busy)
    {
        using var memory = RingMemory.Allocate(Block);
        while (!s_stop)
        {
            await using (var pool = new RingPool(new RingPoolOptions { Rings = 2, Resume = random.Next(2) == 0 ? ResumeMode.Ring : ResumeMode.ThreadPool }))
            {
                int f = random.Next(FileCount);
                using RingFile file = RingFile.Open(paths[f], FileMode.Open, FileAccess.Read, FileShare.ReadWrite, pool: pool);
                for (int i = 0; i < 200 && !s_stop; i++)
                {
                    int b = random.Next(BlocksPerFile);
                    long before = Before(f, b);
                    Busy(busy);
                    await file.ReadAsync((long)b * Block, memory.Memory);
                    Idle(busy);
                    Check(memory.GetSpan(), f, b, before, "read of a short-lived pool");
                    Interlocked.Increment(ref s_ops);
                }
            }

            Interlocked.Increment(ref s_poolsCycled);
            await Task.Delay(random.Next(500, 2000));
        }
    }

    /// <summary>A device that never answers (a pipe nobody writes to): its reads, cancelled, must end within 5 s.</summary>
    private static async Task HungDevice(string dir, RingPool pool)
    {
        if (OperatingSystem.IsLinux() && !pool.Backend.StartsWith("io_uring", StringComparison.Ordinal))
            return; // the worker-thread engine's pread fails on a pipe
        try
        {
            using var memory = RingMemory.Allocate(Block);
            while (!s_stop)
            {
                (RingFile file, IDisposable keep) = OpenHung(dir, pool);
                using (keep)
                using (file)
                {
                    using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(20));
                    Task<int> read = file.ReadAsync(0, memory.Memory, cts.Token).AsTask();
                    if (await Task.WhenAny(read, Task.Delay(5000)) != read)
                        Fail("a read on a device that never answers did not end within 5 s of its cancellation");
                    else if (read.IsCanceled)
                        Interlocked.Increment(ref s_hungCancelled);
                }

                await Task.Delay(1000);
            }
        }
        catch (Exception e) when (!s_stop)
        {
            Fail($"hung device: {e}");
        }
    }

    private static (RingFile File, IDisposable Keep) OpenHung(string dir, RingPool pool)
    {
        if (OperatingSystem.IsWindows())
        {
            string name = "evariops-io-soak-" + Guid.NewGuid().ToString("N");
            var server = new NamedPipeServerStream(name, PipeDirection.Out, 1, PipeTransmissionMode.Byte, PipeOptions.None);
            Task connected = server.WaitForConnectionAsync();
            RingFile file = RingFile.Open(@"\\.\pipe\" + name, FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
            connected.Wait();
            return (file, server);
        }

        string fifo = Path.Combine(dir, "hung-" + Guid.NewGuid().ToString("N"));
        if (mkfifo(fifo, 0x180) != 0)
            throw new IOException($"mkfifo failed: {Marshal.GetLastPInvokeError()}");
        int writer = open(fifo, 2 | 0x80000); // O_RDWR (never blocks on a FIFO) | O_CLOEXEC
        RingFile ring = RingFile.Open(fifo, FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        return (ring, new Fifo(fifo, writer));
    }

    private sealed class Fifo(string path, int writer) : IDisposable
    {
        public void Dispose()
        {
            close(writer);
            File.Delete(path);
        }
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int mkfifo([MarshalAs(UnmanagedType.LPUTF8Str)] string path, uint mode);

    [DllImport("libc", SetLastError = true)]
    private static extern int open([MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags);

    [DllImport("libc")]
    private static extern int close(int fd);

    // ---- The watchdog ----

    private static void Watch(RingPool a, RingPool b)
    {
        while (!s_stop)
        {
            Thread.Sleep(1000);
            long now = Stopwatch.GetTimestamp();
            long[][] all;
            lock (s_busy)
                all = s_busy.ToArray();
            foreach (long[] busy in all)
            {
                long since = Volatile.Read(ref busy[0]);
                if (since != 0 && now - since > 10 * Stopwatch.Frequency)
                {
                    Fail($"an operation in flight for more than 10 s:\n{State(a, b)}");
                    return;
                }
            }
        }
    }

    private static string State(RingPool a, RingPool b) =>
        string.Join("\n", a.AllRings.Concat(b.AllRings).Select(r => "  " + r.DebugState));
}
