namespace DiskRing.Tests;

/// <summary>A test of the Windows I/O ring itself (the PoC pull API): skipped elsewhere.</summary>
public sealed class WindowsFactAttribute : FactAttribute
{
    public WindowsFactAttribute()
    {
        if (!OperatingSystem.IsWindows())
            Skip = "Windows I/O ring only";
    }
}
