using System.Diagnostics;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings.Bench;

/// <summary>
/// CPU accounting without admin rights:
/// <list type="bullet">
/// <item>process cycles (QueryProcessCycleTime): exact, kernel time on behalf of our threads included;</item>
/// <item>DPC + interrupt time summed over every core (NtQuerySystemInformation): the completion work that
/// runs outside any thread (NVMe ISR/DPC, I/O completion, BitLocker decryption in DPC...);</item>
/// <item>whole-machine busy time (GetSystemTimes), minus an idle baseline.</item>
/// </list>
/// </summary>
internal static unsafe class Cpu
{
    private static double s_cyclesPerSecond;

    /// <summary>Rate of the cycle counter behind QueryThreadCycleTime (constant on modern CPUs).</summary>
    public static double CyclesPerSecond
    {
        get
        {
            if (!OperatingSystem.IsWindows())
                return 1e9; // Linux and macOS count process CPU time in nanoseconds
            if (s_cyclesPerSecond == 0)
                s_cyclesPerSecond = MeasureCycleRate();
            return s_cyclesPerSecond;
        }
    }

    // Windows calls in their own methods: the JIT binds [SuppressGCTransition] imports when it compiles the caller.
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static double MeasureCycleRate()
    {
        nint thread = Native.GetCurrentThread();
        Native.QueryThreadCycleTime(thread, out ulong c0);
        long t0 = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(t0).TotalMilliseconds < 150)
        {
        }

        Native.QueryThreadCycleTime(thread, out ulong c1);
        return (c1 - c0) / Stopwatch.GetElapsedTime(t0).TotalSeconds;
    }

    private static int ProcessCpuClock => OperatingSystem.IsMacOS() ? 12 : 2; // CLOCK_PROCESS_CPUTIME_ID

    public static ulong ProcessCycles() =>
        !OperatingSystem.IsWindows()
            ? (ulong)Linux.ClockNanoseconds(ProcessCpuClock) // every thread, io_uring workers included
            : WindowsProcessCycles();

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static ulong WindowsProcessCycles()
    {
        ulong cycles;
        BenchNative.QueryProcessCycleTime(Native.GetCurrentProcess(), &cycles);
        return cycles;
    }

    /// <summary>Total DPC + interrupt time of all cores, in seconds (Linux: irq + softirq).</summary>
    public static double DpcAndInterruptSeconds()
    {
        if (OperatingSystem.IsLinux())
            return ProcStat.Read().Interrupts;
        if (OperatingSystem.IsMacOS())
            return 0; // not told apart
        int n = Environment.ProcessorCount;
        var info = stackalloc SYSTEM_PROCESSOR_PERFORMANCE_INFORMATION[n];
        uint returned;
        if (BenchNative.NtQuerySystemInformation(8, info, (uint)(n * sizeof(SYSTEM_PROCESSOR_PERFORMANCE_INFORMATION)), &returned) != 0)
            return 0;
        long total = 0;
        for (int i = 0; i < n; i++)
            total += info[i].DpcTime + info[i].InterruptTime;
        return total / 1e7;
    }

    public static double SystemBusySeconds()
    {
        if (OperatingSystem.IsLinux())
            return ProcStat.Read().Busy;
        if (OperatingSystem.IsMacOS())
            return MacBench.BusySeconds();
        long idle, kernel, user;
        return BenchNative.GetSystemTimes(&idle, &kernel, &user) != 0 ? (kernel + user - idle) / 1e7 : 0;
    }

    public static double IdleCores(TimeSpan window)
    {
        double s0 = SystemBusySeconds();
        long t0 = Stopwatch.GetTimestamp();
        Thread.Sleep(window);
        return (SystemBusySeconds() - s0) / Stopwatch.GetElapsedTime(t0).TotalSeconds;
    }

    /// <summary>Processes burning CPU right now (the noise gate's culprits).</summary>
    public static List<(string Name, double Cores)> BusyProcesses(TimeSpan window, double threshold = 0.2)
    {
        static Dictionary<int, (string, TimeSpan)> Snapshot()
        {
            var map = new Dictionary<int, (string, TimeSpan)>();
            foreach (Process p in Process.GetProcesses())
            {
                try
                {
                    map[p.Id] = (p.ProcessName, p.TotalProcessorTime);
                }
                catch
                {
                    // not ours to inspect
                }
                finally
                {
                    p.Dispose();
                }
            }

            return map;
        }

        var before = Snapshot();
        Thread.Sleep(window);
        var after = Snapshot();
        var busy = new List<(string, double)>();
        foreach ((int pid, (string name, TimeSpan cpu)) in after)
        {
            if (before.TryGetValue(pid, out var b))
            {
                double cores = (cpu - b.Item2).TotalSeconds / window.TotalSeconds;
                if (cores >= threshold)
                    busy.Add(($"{name}#{pid}", cores));
            }
        }

        busy.Sort((x, y) => y.Item2.CompareTo(x.Item2));
        return busy;
    }
}

/// <summary>What one run cost.</summary>
internal readonly record struct Sample(long Ops, long Bytes, double Seconds, double ProcessSeconds, double DpcSeconds, double SystemCores)
{
    public double Iops => Ops / Seconds;

    public double GBps => Bytes / Seconds / 1e9;

    /// <summary>CPU of our process per operation, µs (exact, from cycles).</summary>
    public double ProcessUsPerOp => ProcessSeconds * 1e6 / Ops;

    /// <summary>DPC + interrupt time per operation, µs (machine-wide, mostly our completions).</summary>
    public double DpcUsPerOp => DpcSeconds * 1e6 / Ops;

    public double TotalUsPerOp => ProcessUsPerOp + DpcUsPerOp;

    public double ProcessCores => ProcessSeconds / Seconds;

    /// <summary>The processors that the throughput takes: our process, and the interrupts.</summary>
    public double TotalCores => (ProcessSeconds + DpcSeconds) / Seconds;
}

/// <summary>
/// The one place where the benchmark waits for its measured code. The harness runs on the main thread and
/// waits there for a run, a flush or a dispose to end: what the entry point of an <c>async Main</c> does for it.
/// It does not await: its continuation would then run on a ring or a thread-pool thread, and the scenarios
/// starve and saturate the thread pool on purpose. The measured code itself never blocks on an operation.
/// </summary>
internal static class Harness
{
    public static T WaitFor<T>(Task<T> run) => run.GetAwaiter().GetResult();

    public static void WaitFor(Task run) => run.GetAwaiter().GetResult();
}

internal static class Meter
{
    /// <summary>
    /// Runs <paramref name="body"/>, which counts the operations of its window, and measures the time and the CPU of that
    /// window. The measuring thread runs at the highest priority meanwhile: with 256 threads of a synchronous way busy,
    /// at normal priority it waited for a processor between reading the CPU counter and reading the operation counter,
    /// and the CPU of that wait was charged to operations not counted (256 FileStream readers showed 42 cores busy on a
    /// machine of 32 threads, 256 readers of a mapped file 77). The CPU counter is read right next to the clock.
    /// </summary>
    public static Sample Measure(Func<(long Ops, long Bytes)> body, double idleCores = 0)
    {
        Thread thread = Thread.CurrentThread;
        ThreadPriority priority = thread.Priority;
        TrySetPriority(thread, ThreadPriority.Highest);
        try
        {
            double dpc0 = Cpu.DpcAndInterruptSeconds();
            double sys0 = Cpu.SystemBusySeconds();
            ulong cycles0 = Cpu.ProcessCycles();
            long t0 = Stopwatch.GetTimestamp();
            (long ops, long bytes) = body();
            double seconds = Stopwatch.GetElapsedTime(t0).TotalSeconds;
            double process = (Cpu.ProcessCycles() - cycles0) / Cpu.CyclesPerSecond;
            double dpc = Cpu.DpcAndInterruptSeconds() - dpc0;
            double sys = Math.Max(0, (Cpu.SystemBusySeconds() - sys0) / seconds - idleCores);
            return new Sample(ops, bytes, seconds, process, dpc, sys);
        }
        finally
        {
            TrySetPriority(thread, priority);
        }
    }

    private static void TrySetPriority(Thread thread, ThreadPriority priority)
    {
        try
        {
            thread.Priority = priority;
        }
        catch (Exception e) when (e is ThreadStateException or PlatformNotSupportedException or UnauthorizedAccessException)
        {
            // Linux without the right to raise a thread's priority: measured at normal priority
        }
    }
}

/// <summary>Log-linear latency histogram (Stopwatch ticks): no allocation per record, ~3% precision.</summary>
internal sealed class Histogram
{
    private const int SubBuckets = 32;
    private readonly long[] _counts = new long[64 * SubBuckets];
    private long _total;

    public void Record(long ticks)
    {
        if (ticks < 1)
            ticks = 1;
        int log = 63 - System.Numerics.BitOperations.LeadingZeroCount((ulong)ticks);
        int sub = log < 5 ? (int)ticks : (int)((ticks >> (log - 5)) & (SubBuckets - 1));
        _counts[log * SubBuckets + sub]++;
        _total++;
    }

    public void Merge(Histogram other)
    {
        for (int i = 0; i < _counts.Length; i++)
            _counts[i] += other._counts[i];
        _total += other._total;
    }

    public long Count => _total;

    public double PercentileMicroseconds(double p)
    {
        if (_total == 0)
            return 0;
        long rank = (long)Math.Ceiling(p / 100 * _total);
        long seen = 0;
        for (int i = 0; i < _counts.Length; i++)
        {
            seen += _counts[i];
            if (seen >= rank)
            {
                int log = i / SubBuckets, sub = i % SubBuckets;
                double ticks = log < 5 ? sub : (1L << log) + (sub + 0.5) * (1L << (log - 5)); // bucket midpoint
                return ticks * 1e6 / Stopwatch.Frequency;
            }
        }

        return 0;
    }
}

/// <summary>Environment fingerprint attached to every report: results only mean something with it.</summary>
internal static unsafe class Fingerprint
{
#if RUNTIME_ASYNC
    private const bool RuntimeAsync = true;
#else
    private const bool RuntimeAsync = false;
#endif

    /// <summary>Short runtime tag for file names and comparisons: net10, net11, net11-rtasync.</summary>
    public static string RuntimeLabel => $"net{Environment.Version.Major}{(RuntimeAsync ? "-rtasync" : "")}{(OperatingSystem.IsLinux() ? "-linux" : OperatingSystem.IsMacOS() ? "-macos" : "")}";

    public static string RuntimeDescription => $".NET {Environment.Version}{(RuntimeAsync ? " with runtime async (library and benchmark compiled with runtime-async=on)" : "")}";

    public static Dictionary<string, string> Collect(string? path) =>
        OperatingSystem.IsWindows() ? CollectWindows(path) : OperatingSystem.IsMacOS() ? CollectMacOS(path) : CollectLinux(path);

    [System.Runtime.Versioning.SupportedOSPlatform("windows")]
    private static Dictionary<string, string> CollectWindows(string? path)
    {
        var info = new Dictionary<string, string>
        {
            ["cpu"] = Try(() => (Microsoft.Win32.Registry.GetValue(@"HKEY_LOCAL_MACHINE\HARDWARE\DESCRIPTION\System\CentralProcessor\0", "ProcessorNameString", null) as string)?.Trim() ?? "?"),
            ["logicalCpus"] = Environment.ProcessorCount.ToString(),
            ["physicalCores"] = CpuTopology.PhysicalCores.Length.ToString(),
            ["os"] = Environment.OSVersion.Version.ToString(),
            ["dotnet"] = Environment.Version.ToString(),
            ["runtime"] = RuntimeLabel,
            ["ioring"] = RingEngine.PlatformDescription,
            ["hvci"] = Try(() => Microsoft.Win32.Registry.GetValue(@"HKEY_LOCAL_MACHINE\SYSTEM\CurrentControlSet\Control\DeviceGuard\Scenarios\HypervisorEnforcedCodeIntegrity", "Enabled", "?")?.ToString() ?? "?"),
            ["powerScheme"] = Try(PowerScheme),
        };

        if (path is not null && File.Exists(path))
        {
            info["file"] = path;
            info["bitlocker"] = Try(() => BitLocker(Path.GetPathRoot(path)!));
            info["bypassIo"] = Try(() => BypassIo(path));
            info["extents"] = Try(() => Extents(path).ToString());
            info["fileSystem"] = Try(() => new DriveInfo(Path.GetPathRoot(path)!).DriveFormat);
        }

        return info;
    }

    private static Dictionary<string, string> CollectMacOS(string? path)
    {
        var info = new Dictionary<string, string>
        {
            ["cpu"] = Try(MacBench.CpuModel),
            ["logicalCpus"] = Environment.ProcessorCount.ToString(),
            ["physicalCores"] = CpuTopology.PhysicalCores.Length.ToString(),
            ["os"] = $"macOS {Environment.OSVersion.Version}",
            ["dotnet"] = Environment.Version.ToString(),
            ["runtime"] = RuntimeLabel,
            ["ioring"] = RingEngine.PlatformDescription,
        };

        if (path is not null && File.Exists(path))
        {
            info["file"] = path;
            info["fileSystem"] = Try(() => DriveInfo.GetDrives().Where(d => Path.GetFullPath(path).StartsWith(d.Name, StringComparison.Ordinal)).MaxBy(d => d.Name.Length)?.DriveFormat ?? "?");
            info["bitlocker"] = "n/a";
            info["bypassIo"] = "n/a";
        }

        return info;
    }

    private static Dictionary<string, string> CollectLinux(string? path)
    {
        var info = new Dictionary<string, string>
        {
            ["cpu"] = Try(ProcStat.CpuModel),
            ["logicalCpus"] = Environment.ProcessorCount.ToString(),
            ["physicalCores"] = CpuTopology.PhysicalCores.Length.ToString(),
            ["os"] = $"Linux {Try(ProcStat.Kernel)}",
            ["dotnet"] = Environment.Version.ToString(),
            ["runtime"] = RuntimeLabel,
            ["ioring"] = "io_uring",
        };

        if (path is not null && File.Exists(path))
        {
            info["file"] = path;
            info["fileSystem"] = Try(() => ProcStat.MountOf(path).FileSystem);
            info["device"] = Try(() => ProcStat.MountOf(path).Device);
            info["bitlocker"] = "n/a";
            info["bypassIo"] = "n/a";
        }

        return info;
    }

    private static string Try(Func<string> f)
    {
        try
        {
            return f();
        }
        catch (Exception e)
        {
            return $"? ({e.GetType().Name})";
        }
    }

    [DllImport("powrprof.dll")]
    private static extern uint PowerGetActiveScheme(nint root, Guid** scheme);

    [DllImport("kernel32.dll")]
    private static extern nint LocalFree(nint mem);

    private static string PowerScheme()
    {
        Guid* scheme;
        if (PowerGetActiveScheme(0, &scheme) != 0)
            return "?";
        Guid g = *scheme;
        LocalFree((nint)scheme);
        return g.ToString() switch
        {
            "8c5e7fda-e8bf-4a96-9a85-a6e23a8c635c" => "High performance",
            "381b4222-f694-41f0-9685-ff5bb260df2e" => "Balanced",
            "e9a42b02-d5df-448d-aa00-03f14749eb61" => "Ultimate performance",
            "a1841308-3541-4fab-bc81-f71556f20b4a" => "Power saver",
            var other => other,
        };
    }

    [System.Runtime.Versioning.SupportedOSPlatform("windows")]
    private static string BitLocker(string root)
    {
        Type? shell = Type.GetTypeFromProgID("Shell.Application");
        if (shell is null)
            return "?";
        object app = Activator.CreateInstance(shell)!;
        object? ns = shell.InvokeMember("NameSpace", System.Reflection.BindingFlags.InvokeMethod, null, app, [root]);
        object? self = ns?.GetType().InvokeMember("Self", System.Reflection.BindingFlags.GetProperty, null, ns, null);
        object? value = self?.GetType().InvokeMember("ExtendedProperty", System.Reflection.BindingFlags.InvokeMethod, null, self, ["System.Volume.BitLockerProtection"]);
        return value?.ToString() switch { "1" => "on", "2" => "off", "3" => "encrypting", "4" => "decrypting", "5" => "suspended", "6" => "on (locked)", var v => v ?? "?" };
    }

    /// <summary>FSCTL_MANAGE_BYPASS_IO query: "active", or "blocked by &lt;driver&gt;: &lt;reason&gt;".</summary>
    public static string BypassIo(string path)
    {
        using var handle = Native.CreateFileW(path, Native.GENERIC_READ, 7, 0, 3, Native.FILE_FLAG_NO_BUFFERING, 0);
        if (handle.IsInvalid)
            return "?";
        byte* input = stackalloc byte[24];
        new Span<byte>(input, 24).Clear();
        *(int*)input = 3; // FS_BPIO_OP_QUERY
        byte* output = stackalloc byte[352];
        new Span<byte>(output, 352).Clear();
        uint returned;
        if (BenchNative.DeviceIoControl(handle, BenchNative.FSCTL_MANAGE_BYPASS_IO, input, 24, output, 352, &returned, 0) == 0)
            return $"query failed ({Marshal.GetLastPInvokeError()})";
        int status = *(int*)(output + 24);
        if (status == 0)
            return "active";
        string driver = new((char*)(output + 30), 0, Math.Min(*(ushort*)(output + 28) / 2, 32));
        string reason = new((char*)(output + 96), 0, Math.Min(*(ushort*)(output + 94) / 2, 128));
        return $"blocked by {driver}: {reason}";
    }

    /// <summary>Number of extents (fragments) of the file.</summary>
    public static int Extents(string path)
    {
        using var handle = Native.CreateFileW(path, 0x80 /* FILE_READ_ATTRIBUTES */, 7, 0, 3, 0, 0);
        if (handle.IsInvalid)
            return -1;
        long startVcn = 0;
        int total = 0;
        byte* output = stackalloc byte[64 * 1024];
        while (true)
        {
            uint returned;
            int ok = BenchNative.DeviceIoControl(handle, BenchNative.FSCTL_GET_RETRIEVAL_POINTERS, &startVcn, 8, output, 64 * 1024, &returned, 0);
            int error = ok != 0 ? 0 : Marshal.GetLastPInvokeError();
            if (ok == 0 && error != BenchNative.ERROR_MORE_DATA)
                return total;
            int count = *(int*)output;
            total += count;
            if (ok != 0 || count == 0)
                return total;
            startVcn = *(long*)(output + 16 + (count - 1) * 16); // NextVcn of the last extent
        }
    }
}
