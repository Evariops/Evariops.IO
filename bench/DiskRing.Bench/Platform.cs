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
    }

    /// <summary>Cases that exercise the Windows I/O ring itself (NUL device, PoC pull API, IOCP, Windows-only knobs).</summary>
    private static bool IsWindowsOnly(string id) =>
        id.StartsWith("f0.") || id.EndsWith(".pull") || id.Contains(".iocp.") || id.Contains(".f0") || id.StartsWith("x.k11") || id.StartsWith("x.k15") || id.StartsWith("x.k6");
}
