using System.Diagnostics;

namespace Evariops.IO.Rings.Bench;

internal static partial class Quick
{
    /// <summary>
    /// What a pool costs while it does nothing (plan, test T6): a default pool, one read, then <paramref name="seconds"/>
    /// of nothing. Prints the process's CPU time over that window (a share of one core), and the ring sleeps and kernel
    /// calls per second (each sleep is a wake-up of a ring thread); on Linux, the process's context switches too.
    /// </summary>
    public static int Idle(string dir, double seconds)
    {
        Directory.CreateDirectory(dir);
        string path = Path.Combine(dir, "idle.bin");
        if (!File.Exists(path) || new FileInfo(path).Length != 1 << 20)
            TestData.Ensure(path, 1 << 20);
        var pool = new RingPool();
        using (RingFile file = RingFile.Open(path, pool: pool))
        {
            Harness.WaitFor(Task.Run(async () =>
            {
                using IoLease page = await file.ReadAsync(0, 4096);
                Verify(page.Span, 0);
            }));
        }

        Thread.Sleep(2000); // the rings settle: active rings, regulation
        using Process self = Process.GetCurrentProcess();
        RingPoolStatistics s0 = pool.GetStatistics();
        TimeSpan cpu0 = self.TotalProcessorTime;
        (long voluntary0, long involuntary0) = ContextSwitches();
        long t0 = Stopwatch.GetTimestamp();
        Thread.Sleep(TimeSpan.FromSeconds(seconds));
        double elapsed = Stopwatch.GetElapsedTime(t0).TotalSeconds;
        self.Refresh();
        TimeSpan cpu = self.TotalProcessorTime - cpu0;
        RingPoolStatistics s1 = pool.GetStatistics();
        (long voluntary1, long involuntary1) = ContextSwitches();
        Console.WriteLine($"idle pool, {pool.RingCount} rings, {elapsed:F0} s: process CPU {cpu.TotalMilliseconds:F1} ms = {cpu.TotalSeconds / elapsed * 100:F4} % of one core; " +
            $"ring sleeps {(s1.Sleeps - s0.Sleeps) / elapsed:F1}/s, kernel calls {(s1.KernelCalls - s0.KernelCalls) / elapsed:F1}/s" +
            (voluntary0 >= 0 ? $", context switches of the process {(voluntary1 - voluntary0 + involuntary1 - involuntary0) / elapsed:F1}/s" : ""));
        Harness.WaitFor(pool.DisposeAsync().AsTask());
        return 0;
    }

    /// <summary>Linux: the voluntary and involuntary context switches of every thread of the process (-1 elsewhere).</summary>
    private static (long Voluntary, long Involuntary) ContextSwitches()
    {
        if (!OperatingSystem.IsLinux())
            return (-1, -1);
        long voluntary = 0, involuntary = 0;
        foreach (string task in Directory.GetDirectories("/proc/self/task"))
        {
            try
            {
                foreach (string line in File.ReadLines(Path.Combine(task, "status")))
                {
                    if (line.StartsWith("voluntary_ctxt_switches:", StringComparison.Ordinal))
                        voluntary += long.Parse(line.AsSpan(line.IndexOf(':') + 1).Trim());
                    else if (line.StartsWith("nonvoluntary_ctxt_switches:", StringComparison.Ordinal))
                        involuntary += long.Parse(line.AsSpan(line.IndexOf(':') + 1).Trim());
                }
            }
            catch (IOException)
            {
                // a thread that ended meanwhile
            }
        }

        return (voluntary, involuntary);
    }
}
