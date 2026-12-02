using System.Diagnostics;
using DiskRing;
using DiskRing.Interop;

namespace DiskRing.Bench;

/// <summary>Validates the platform assumptions the design relies on, with numbers.</summary>
internal static class Probe
{
    public static void Run(string dir)
    {
        Console.WriteLine($"IoRing supported: {RingPool.IsSupported}  {RingPool.Capabilities}");
        Directory.CreateDirectory(dir);
        string path = Path.Combine(dir, "probe.bin");
        long size = 4L << 30;
        TestData.Ensure(path, size);

        ScanCheck(path);
        long[] offsets = TestData.RandomBlockOffsets(size, 1 << 20, seed: 42);

        Console.WriteLine("\nRandom 4K reads, 1 thread (IOPS | CPU µs/op):");
        (string Name, int Divisor, int Spin)[] policies =
        [
            ("wake on 1st, no spin", int.MaxValue, 0),
            ("wake on 1/4, no spin", 4, 0),
            ("wake on 1/8, no spin", 8, 0),
            ("wake on 1st, spin 2000", int.MaxValue, 2000),
            ("wake on 1/4, spin 2000", 4, 2000),
        ];
        foreach (int depth in new[] { 32, 128, 256 })
        {
            foreach (var p in policies)
                Report($"QD{depth} {p.Name}", RandomReads(path, depth, registered: true, overlapped: true, offsets, p.Divisor, p.Spin));
            Report($"QD{depth} wake on 1/4, raw buffers", RandomReads(path, depth, registered: false, overlapped: true, offsets, 4, 0));
        }

        SpinVisibility(path, offsets);
        PurgeCheck(path, offsets);
    }

    private static void ScanCheck(string path)
    {
        using var file = RingFile.Open(path);
        using var ring = new PullRing(8, 1 << 20);
        TestData.PurgeCache(path);
        var sw = Stopwatch.StartNew();
        long bytes = 0;
        foreach (PullBlock chunk in ring.Scan(file))
        {
            for (int b = 0; b < chunk.Data.Length; b += TestData.Block)
            {
                if (!TestData.Check(chunk.Data[b..], chunk.Offset + b))
                    throw new InvalidDataException($"bad data at {chunk.Offset + b}");
            }

            bytes += chunk.Data.Length;
        }

        Console.WriteLine($"Scan check: {bytes >> 20} MiB verified, {bytes / sw.Elapsed.TotalSeconds / 1e9:F2} GB/s (1 MiB x QD8)");
    }

    private static (long Ops, double Seconds, double Cpu) RandomReads(string path, int depth, bool registered, bool overlapped, long[] offsets,
        int waitDivisor, int spinPolls)
    {
        uint flags = Native.FILE_FLAG_NO_BUFFERING | (overlapped ? Native.FILE_FLAG_OVERLAPPED : 0);
        var handle = Native.CreateFileW(path, Native.GENERIC_READ, 1, 0, 3, flags, 0);
        using var file = new RingFile(handle, path, unbuffered: true, pool: null);
        using var ring = new PullRing(depth, 4096, registered) { WaitDivisor = waitDivisor, SpinPolls = spinPolls };
        TimeSpan cpu0 = Process.GetCurrentProcess().TotalProcessorTime;
        long start = Stopwatch.GetTimestamp();
        long deadline = start + Stopwatch.Frequency * 2;
        long ops = 0;
        foreach (PullBlock block in ring.Read(file, offsets))
        {
            if (!TestData.Check(block.Data, block.Offset))
                throw new InvalidDataException($"bad data at {block.Offset}");
            if ((++ops & 255) == 0 && Stopwatch.GetTimestamp() > deadline)
                break;
        }

        double seconds = Stopwatch.GetElapsedTime(start).TotalSeconds;
        double cpu = (Process.GetCurrentProcess().TotalProcessorTime - cpu0).TotalSeconds;
        return (ops, seconds, cpu);
    }

    private static void Report(string name, (long Ops, double Seconds, double Cpu) r) =>
        Console.WriteLine($"  {name,-34} {r.Ops / r.Seconds,12:N0} IOPS   {r.Cpu * 1e6 / r.Ops,6:F2} µs/op");

    // Are completions visible in user mode without entering the kernel? If yes, spinning beats a wait at low QD.
    private static void SpinVisibility(string path, long[] offsets)
    {
        using var file = RingFile.Open(path);
        using var ring = new PullRing(1, 4096);
        const int n = 2000;

        ring.BeginReader(PullRing.ReaderMode.Ordered);
        long spinTicks = 0, spinCount = 0, visible = 0;
        for (int i = 0; i < n; i++)
        {
            ring.TryRent(out int slot);
            ring.PrepareRead(file, offsets[i], slot, 4096, i);
            long t0 = Stopwatch.GetTimestamp();
            ring.Submit();
            long limit = t0 + Stopwatch.Frequency / 10;
            while (ring.SlotRef(slot).State != PullRing.SlotState.ReadDone && Stopwatch.GetTimestamp() < limit)
            {
                ring.Reap();
                spinCount++;
            }

            if (ring.SlotRef(slot).State == PullRing.SlotState.ReadDone)
            {
                visible++;
                spinTicks += Stopwatch.GetTimestamp() - t0;
            }
            else
            {
                ring.WaitForRead(slot);
            }

            ring.Release(slot);
        }

        long waitTicks = 0;
        for (int i = n; i < 2 * n; i++)
        {
            ring.TryRent(out int slot);
            ring.PrepareRead(file, offsets[i], slot, 4096, i);
            long t0 = Stopwatch.GetTimestamp();
            ring.WaitForRead(slot);
            waitTicks += Stopwatch.GetTimestamp() - t0;
            ring.Release(slot);
        }

        ring.EndReader();
        Console.WriteLine($"\nQD1 latency: spin-poll {spinTicks * 1e6 / Stopwatch.Frequency / Math.Max(1, visible):F1} µs " +
                          $"(completions visible from user mode: {visible}/{n}, {spinCount / n} polls/op) | submit+wait {waitTicks * 1e6 / Stopwatch.Frequency / n:F1} µs");
    }

    private static void PurgeCheck(string path, long[] offsets)
    {
        var sample = new ArraySegment<long>(offsets, 0, 20_000);
        var buffer = new byte[4096];
        double Pass(Microsoft.Win32.SafeHandles.SafeFileHandle h)
        {
            long t0 = Stopwatch.GetTimestamp();
            foreach (long o in sample)
                RandomAccess.Read(h, buffer, o);
            return Stopwatch.GetElapsedTime(t0).TotalMicroseconds / sample.Count;
        }

        TestData.PurgeCache(path);
        double cold, warm, purged;
        using (var h = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.RandomAccess))
        {
            cold = Pass(h);
            warm = Pass(h);
        }

        TestData.PurgeCache(path);
        using (var h = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.RandomAccess))
            purged = Pass(h);

        Console.WriteLine($"Cache purge check (buffered RandomAccess.Read, µs/read): cold {cold:F1} | warm {warm:F1} | after purge {purged:F1} " +
                          $"=> purge {(purged > warm * 5 ? "WORKS" : "DOES NOT WORK")}");
    }
}
