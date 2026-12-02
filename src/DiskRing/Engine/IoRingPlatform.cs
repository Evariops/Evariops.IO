using DiskRing.Interop;
using static DiskRing.Interop.Native;

namespace DiskRing;

/// <summary>What the Windows I/O ring of this machine supports.</summary>
/// <param name="MaxVersion">300 adds writes and flush (Windows 11 22H2), 400 adds scatter/gather (24H2).</param>
/// <param name="MaxSubmissionQueueSize">Largest submission queue a ring can have.</param>
/// <param name="MaxCompletionQueueSize">Largest completion queue a ring can have.</param>
/// <param name="Features">IORING_FEATURE_FLAGS.</param>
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

    public static IoRingCapabilities Capabilities => s_capabilities ??= Query();

    public static bool IsSupported
    {
        get
        {
            try
            {
                return Environment.Is64BitProcess && OperatingSystem.IsWindowsVersionAtLeast(10, 0, 22000) && Capabilities.MaxVersion > 0;
            }
            catch (Exception e) when (e is DllNotFoundException or EntryPointNotFoundException or IOException)
            {
                return false;
            }
        }
    }

    public static void ThrowIfUnsupported()
    {
        if (!Environment.Is64BitProcess || !OperatingSystem.IsWindowsVersionAtLeast(10, 0, 22000))
            throw new PlatformNotSupportedException("DiskRing requires a 64-bit process on Windows 11 or later.");
    }

    private static IoRingCapabilities Query()
    {
        IORING_CAPABILITIES caps;
        int hr = QueryIoRingCapabilities(&caps);
        if (hr < 0)
            throw new IoRingException(hr, -1);
        return new IoRingCapabilities(caps.MaxVersion, caps.MaxSubmissionQueueSize, caps.MaxCompletionQueueSize, caps.FeatureFlags);
    }
}
