using System.Runtime.InteropServices;
using DiskRing.Interop;
using static DiskRing.Interop.Native;

namespace DiskRing;

/// <summary>What the kernel I/O ring of this machine supports.</summary>
/// <param name="MaxVersion">
/// Windows: 300 adds writes and flush (Windows 11 22H2), 400 adds scatter/gather (24H2).
/// Linux: always 400, every operation is available (with io_uring or without it).
/// </param>
/// <param name="MaxSubmissionQueueSize">Largest submission queue a ring can have.</param>
/// <param name="MaxCompletionQueueSize">Largest completion queue a ring can have.</param>
/// <param name="Features">Windows: IORING_FEATURE_FLAGS. Linux: IsEmulated when io_uring is not available to this process.</param>
public readonly record struct IoRingCapabilities(int MaxVersion, uint MaxSubmissionQueueSize, uint MaxCompletionQueueSize, int Features)
{
    /// <summary>
    /// The ring is emulated (no kernel ring for this process): it works, without the performance. On Linux the
    /// operations then run as blocking system calls on worker threads; <see cref="RingPool.Backend"/> says why.
    /// </summary>
    public bool IsEmulated => (Features & IORING_FEATURE_UM_EMULATION) != 0;

    /// <summary>Writes and flushes are available (I/O ring version 3, Windows 11 22H2; always on Linux).</summary>
    public bool SupportsWrites => MaxVersion >= 300;

    /// <summary>Scatter/gather operations are available (I/O ring version 4, Windows 11 24H2; always on Linux).</summary>
    public bool SupportsScatterGather => MaxVersion >= 400;
}

internal static class IoRingPlatform
{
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
                return OperatingSystem.IsWindowsVersionAtLeast(10, 0, 22000) && Capabilities.MaxVersion > 0;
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
            throw new PlatformNotSupportedException("DiskRing requires a 64-bit process.");
        if (OperatingSystem.IsLinux())
            return;
        if (!OperatingSystem.IsWindowsVersionAtLeast(10, 0, 22000))
            throw new PlatformNotSupportedException("DiskRing requires Windows 11 or later, or Linux.");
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
    /// environment variable DISKRING_IO_URING=0 or the AppContext switch DiskRing.DisableIoUring.
    /// </summary>
    public static string? LinuxRefusal()
    {
        if (s_linuxRefusal is { } known)
            return known.Length == 0 ? null : known;

        string reason = "";
        if (Environment.GetEnvironmentVariable("DISKRING_IO_URING") is "0" or "false"
            || (AppContext.TryGetSwitch("DiskRing.DisableIoUring", out bool disabled) && disabled))
        {
            reason = "switched off by DISKRING_IO_URING=0 or the DiskRing.DisableIoUring switch";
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
