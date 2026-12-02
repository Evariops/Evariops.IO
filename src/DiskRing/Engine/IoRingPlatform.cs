using System.Runtime.InteropServices;
using DiskRing.Interop;
using static DiskRing.Interop.Native;

namespace DiskRing;

/// <summary>What the kernel I/O ring of this machine supports.</summary>
/// <param name="MaxVersion">
/// Windows: 300 adds writes and flush (Windows 11 22H2), 400 adds scatter/gather (24H2).
/// Linux (io_uring): always 400, every operation is available.
/// </param>
/// <param name="MaxSubmissionQueueSize">Largest submission queue a ring can have.</param>
/// <param name="MaxCompletionQueueSize">Largest completion queue a ring can have.</param>
/// <param name="Features">Windows: IORING_FEATURE_FLAGS. Linux: 0.</param>
public readonly record struct IoRingCapabilities(int MaxVersion, uint MaxSubmissionQueueSize, uint MaxCompletionQueueSize, int Features)
{
    /// <summary>The ring is emulated in user mode (no kernel support): it works, without the performance.</summary>
    public bool IsEmulated => (Features & IORING_FEATURE_UM_EMULATION) != 0;

    public bool SupportsWrites => MaxVersion >= 300;

    public bool SupportsScatterGather => MaxVersion >= 400;
}

internal static unsafe class IoRingPlatform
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
                return LinuxRefusal() is null;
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
        {
            if (LinuxRefusal() is { } reason)
                throw new PlatformNotSupportedException($"DiskRing cannot use io_uring: {reason}");
            return;
        }

        if (!OperatingSystem.IsWindowsVersionAtLeast(10, 0, 22000))
            throw new PlatformNotSupportedException("DiskRing requires Windows 11 or later, or Linux with io_uring.");
    }

    private static IoRingCapabilities Query()
    {
        if (OperatingSystem.IsLinux())
            return new IoRingCapabilities(400, 32768, 65536, 0);

        IORING_CAPABILITIES caps;
        int hr = QueryIoRingCapabilities(&caps);
        if (hr < 0)
            throw new IoRingException(hr, -1);
        return new IoRingCapabilities(caps.MaxVersion, caps.MaxSubmissionQueueSize, caps.MaxCompletionQueueSize, caps.FeatureFlags);
    }

    /// <summary>Null when a ring can be created, otherwise why not (probed once).</summary>
    private static string? LinuxRefusal()
    {
        if (s_linuxRefusal is { } known)
            return known.Length == 0 ? null : known;

        io_uring_params p = default;
        int fd = Linux.io_uring_setup(1, &p);
        string reason = "";
        if (fd >= 0)
        {
            Linux.close(fd);
        }
        else
        {
            int errno = Marshal.GetLastPInvokeError();
            reason = errno switch
            {
                Linux.ENOSYS => "the kernel has no io_uring (Linux 5.4 or later is needed).",
                Linux.EPERM or Linux.EACCES => "io_uring is disabled for this process (sysctl kernel.io_uring_disabled, or a seccomp profile: containers block it by default).",
                _ => $"io_uring_setup failed: {Linux.ErrorMessage(errno)}.",
            };
        }

        s_linuxRefusal = reason;
        return reason.Length == 0 ? null : reason;
    }
}
