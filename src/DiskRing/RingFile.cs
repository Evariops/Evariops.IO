using System.ComponentModel;
using System.Runtime.InteropServices;
using DiskRing.Interop;
using Microsoft.Win32.SafeHandles;
using static DiskRing.Interop.Native;

namespace DiskRing;

[Flags]
public enum RingFileOptions
{
    None = 0,

    /// <summary>Bypass the OS file cache (FILE_FLAG_NO_BUFFERING). Offsets and lengths must be sector-aligned.</summary>
    Unbuffered = 1,

    /// <summary>Writes go through the device cache (FILE_FLAG_WRITE_THROUGH / FUA).</summary>
    WriteThrough = 2,

    /// <summary>Cache-manager hint for buffered sequential access.</summary>
    SequentialScan = 4,

    /// <summary>Cache-manager hint for buffered random access.</summary>
    RandomAccess = 8,
}

/// <summary>
/// A file opened for I/O ring access: always overlapped, unbuffered by default, never bound to the
/// thread pool's completion port (completions only ever land in the ring).
/// </summary>
public sealed class RingFile : IDisposable
{
    internal readonly IORING_HANDLE_REF Ref;
    internal readonly long AlignmentMask;

    internal RingFile(SafeFileHandle handle, string path, bool unbuffered)
    {
        Handle = handle;
        Path = path;
        Unbuffered = unbuffered;
        Alignment = unbuffered ? QuerySectorSize(handle) : 1;
        AlignmentMask = Alignment - 1;
        Ref = new IORING_HANDLE_REF { Kind = IORING_REF_RAW, Handle = handle.DangerousGetHandle() };
    }

    public SafeFileHandle Handle { get; }

    public string Path { get; }

    public bool Unbuffered { get; }

    /// <summary>Required alignment, in bytes, of offsets and lengths (1 when the file is buffered).</summary>
    public int Alignment { get; }

    public long Length
    {
        get => RandomAccess.GetLength(Handle);
        set => RandomAccess.SetLength(Handle, value);
    }

    public static RingFile Open(string path, FileMode mode = FileMode.Open, FileAccess access = FileAccess.Read,
        FileShare share = FileShare.Read, RingFileOptions options = RingFileOptions.Unbuffered)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);
        if (mode is < FileMode.CreateNew or > FileMode.Truncate)
            throw new ArgumentOutOfRangeException(nameof(mode), mode, "Append is not supported: ring I/O is positional.");

        string fullPath = System.IO.Path.GetFullPath(path);
        uint desired = (access.HasFlag(FileAccess.Read) ? GENERIC_READ : 0) | (access.HasFlag(FileAccess.Write) ? GENERIC_WRITE : 0);
        uint flags = FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OVERLAPPED;
        if (options.HasFlag(RingFileOptions.Unbuffered)) flags |= FILE_FLAG_NO_BUFFERING;
        if (options.HasFlag(RingFileOptions.WriteThrough)) flags |= FILE_FLAG_WRITE_THROUGH;
        if (options.HasFlag(RingFileOptions.SequentialScan)) flags |= FILE_FLAG_SEQUENTIAL_SCAN;
        if (options.HasFlag(RingFileOptions.RandomAccess)) flags |= FILE_FLAG_RANDOM_ACCESS;

        // FileMode values 1..5 are exactly the Win32 creation dispositions.
        SafeFileHandle handle = CreateFileW(fullPath, desired, (uint)share, 0, (uint)mode, flags, 0);
        if (handle.IsInvalid)
        {
            int error = Marshal.GetLastPInvokeError();
            handle.Dispose();
            throw new IOException($"Cannot open '{fullPath}': {Marshal.GetPInvokeErrorMessage(error)}", new Win32Exception(error));
        }

        return new RingFile(handle, fullPath, options.HasFlag(RingFileOptions.Unbuffered));
    }

    public void Dispose() => Handle.Dispose();

    private static unsafe int QuerySectorSize(SafeFileHandle handle)
    {
        FILE_STORAGE_INFO info;
        if (GetFileInformationByHandleEx(handle, FileStorageInfo, &info, (uint)sizeof(FILE_STORAGE_INFO)) != 0
            && info.LogicalBytesPerSector is > 0 and <= 4096
            && System.Numerics.BitOperations.IsPow2(info.LogicalBytesPerSector))
        {
            return (int)info.LogicalBytesPerSector;
        }

        return 4096;
    }
}
