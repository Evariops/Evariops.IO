using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

/// <summary>What the kernel I/O ring of this machine supports.</summary>
/// <param name="MaxVersion">
/// Windows: 300 adds writes and flush (Windows 11 22H2), 400 adds scatter/gather (24H2), the version Evariops.IO.Rings needs.
/// Linux: always 400, every operation is available (with io_uring or without it).
/// </param>
/// <param name="MaxSubmissionQueueSize">Largest submission queue a ring can have.</param>
/// <param name="MaxCompletionQueueSize">Largest completion queue a ring can have.</param>
/// <param name="Features">Windows: IORING_FEATURE_FLAGS. Linux: IsEmulated when io_uring is not available to this process.</param>
internal readonly record struct IoRingCapabilities(int MaxVersion, uint MaxSubmissionQueueSize, uint MaxCompletionQueueSize, int Features)
{
    /// <summary>
    /// The ring is emulated (no kernel ring for this process): it works, without the performance. On Linux the
    /// operations then run as blocking system calls on worker threads; <see cref="RingPool.Backend"/> says why.
    /// </summary>
    public bool IsEmulated => (Features & IORING_FEATURE_UM_EMULATION) != 0;

    /// <summary>Scatter/gather, and every other operation Evariops.IO.Rings issues (I/O ring version 4, Windows 11 24H2; always on Linux).</summary>
    public bool SupportsScatterGather => MaxVersion >= 400;
}

internal static class IoRingPlatform
{
    /// <summary>Windows 11 24H2 and Windows Server 2025: the first builds with I/O ring version 4 (scatter/gather).</summary>
    private const int MinWindowsBuild = 26100;

    private const string Requirement = "Evariops.IO.Rings requires Windows 11 24H2, Windows Server 2025 or later, or Linux.";

    private static IoRingCapabilities? s_capabilities;
    private static string? s_linuxRefusal;

    public static IoRingCapabilities Capabilities => s_capabilities ??= Query();

    public static bool IsSupported
    {
        get
        {
            if (!Environment.Is64BitProcess)
                return false;
            if (OperatingSystem.IsLinux())
                return true; // without io_uring, the operations run on worker threads
            try
            {
                return OperatingSystem.IsWindowsVersionAtLeast(10, 0, MinWindowsBuild) && Capabilities.SupportsScatterGather;
            }
            catch (Exception e) when (e is DllNotFoundException or EntryPointNotFoundException or IOException)
            {
                return false;
            }
        }
    }

    public static void ThrowIfUnsupported()
    {
        if (!Environment.Is64BitProcess)
            throw new PlatformNotSupportedException("Evariops.IO.Rings requires a 64-bit process.");
        if (OperatingSystem.IsLinux())
            return;
        if (!OperatingSystem.IsWindowsVersionAtLeast(10, 0, MinWindowsBuild))
            throw new PlatformNotSupportedException(Requirement);
        if (!Capabilities.SupportsScatterGather)
            throw new PlatformNotSupportedException($"{Requirement} The I/O ring of this system is version {Capabilities.MaxVersion}; Evariops.IO.Rings needs 400.");
    }

    private static IoRingCapabilities Query()
    {
        if (OperatingSystem.IsLinux())
            return new IoRingCapabilities(400, 32768, 65536, LinuxRefusal() is null ? 0 : IORING_FEATURE_UM_EMULATION);

        int hr = QueryIoRingCapabilities(out IORING_CAPABILITIES caps);
        if (hr < 0)
            throw new IoRingException(hr, -1);
        return new IoRingCapabilities(caps.MaxVersion, caps.MaxSubmissionQueueSize, caps.MaxCompletionQueueSize, caps.FeatureFlags);
    }

    /// <summary>
    /// Null when this process can create an io_uring, otherwise why not (probed once). Switched off by the
    /// environment variable EVARIOPS_IO_RINGS_DISABLEIOURING=1 or the AppContext switch Evariops.IO.Rings.DisableIoUring.
    /// </summary>
    public static string? LinuxRefusal()
    {
        if (s_linuxRefusal is { } known)
            return known.Length == 0 ? null : known;

        string reason = "";
        // The variable follows .NET's naming of a switch (DOTNET_SYSTEM_NET_DISABLEIPV6 for System.Net.DisableIPv6)
        if (Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_DISABLEIOURING") is { } variable
                && (variable == "1" || variable.Equals("true", StringComparison.OrdinalIgnoreCase))
            ||(AppContext.TryGetSwitch("Evariops.IO.Rings.DisableIoUring", out bool disabled) && disabled))
        {
            reason = "switched off by EVARIOPS_IO_RINGS_DISABLEIOURING=1 or the Evariops.IO.Rings.DisableIoUring switch";
        }
        else
        {
            io_uring_params p = default;
            int fd = Linux.io_uring_setup(1, ref p);
            if (fd >= 0)
            {
                Linux.close(fd);
            }
            else
            {
                int errno = Marshal.GetLastPInvokeError();
                reason = errno switch
                {
                    Linux.ENOSYS => "the kernel has no io_uring, or a seccomp profile hides it (Podman, CRI-O, gVisor)",
                    Linux.EPERM or Linux.EACCES => $"io_uring is disabled for this process ({DisabledBy()})",
                    _ => $"io_uring_setup failed: {Linux.ErrorMessage(errno)}",
                };
            }
        }

        s_linuxRefusal = reason;
        return reason.Length == 0 ? null : reason;
    }

    /// <summary>Which of the usual suspects disables io_uring: the sysctl, or (when it allows it) a seccomp profile.</summary>
    public static string DisabledBy()
    {
        try
        {
            string value = File.ReadAllText("/proc/sys/kernel/io_uring_disabled").Trim();
            return value switch
            {
                "2" => "sysctl kernel.io_uring_disabled = 2, the RHEL default",
                "1" => "sysctl kernel.io_uring_disabled = 1: only members of kernel.io_uring_group may use it",
                _ => "a seccomp profile: Docker and containerd block io_uring by default",
            };
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return "sysctl kernel.io_uring_disabled or a seccomp profile";
        }
    }
}
