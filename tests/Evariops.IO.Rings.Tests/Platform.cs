namespace Evariops.IO.Rings.Tests;

/// <summary>A test of a Windows-only behavior: skipped elsewhere.</summary>
public sealed class WindowsFactAttribute : FactAttribute
{
    public WindowsFactAttribute()
    {
        if (!OperatingSystem.IsWindows())
            Skip = "Windows I/O ring only";
    }
}
