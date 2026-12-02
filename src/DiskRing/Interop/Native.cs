using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace DiskRing.Interop;

// Bindings for the Windows I/O ring API (ioringapi.h, Windows 11 21H2+; writes/flush need 22H2+).
// Layouts assume a 64-bit process.
//
// Cost model: Build* and PopIoRingCompletion only touch the user-mode rings shared with the kernel,
// so they are bound with [SuppressGCTransition] (a plain call, no GC mode switch). SubmitIoRing is
// the only entry that goes to the kernel: it keeps the regular transition because it can block.

[StructLayout(LayoutKind.Sequential)]
internal struct IORING_CAPABILITIES
{
    public int MaxVersion;
    public uint MaxSubmissionQueueSize;
    public uint MaxCompletionQueueSize;
    public int FeatureFlags;
}

[StructLayout(LayoutKind.Sequential)]
internal struct IORING_CREATE_FLAGS
{
    public int Required;
    public int Advisory;
}

[StructLayout(LayoutKind.Explicit, Size = 16)]
internal struct IORING_HANDLE_REF
{
    [FieldOffset(0)] public int Kind;
    [FieldOffset(8)] public nint Handle;
    [FieldOffset(8)] public uint Index;
}

[StructLayout(LayoutKind.Explicit, Size = 16)]
internal unsafe struct IORING_BUFFER_REF
{
    [FieldOffset(0)] public int Kind;
    [FieldOffset(8)] public void* Address;
    [FieldOffset(8)] public uint BufferIndex;
    [FieldOffset(12)] public uint Offset;
}

[StructLayout(LayoutKind.Sequential)]
internal unsafe struct IORING_BUFFER_INFO
{
    public void* Address;
    public uint Length;
}

[StructLayout(LayoutKind.Sequential)]
internal struct IORING_CQE
{
    public nuint UserData;
    public int ResultCode;
    public nuint Information;
}

[StructLayout(LayoutKind.Sequential)]
internal struct FILE_STORAGE_INFO
{
    public uint LogicalBytesPerSector;
    public uint PhysicalBytesPerSectorForAtomicity;
    public uint PhysicalBytesPerSectorForPerformance;
    public uint FileSystemEffectivePhysicalBytesPerSectorForAtomicity;
    public uint Flags;
    public uint ByteOffsetForSectorAlignment;
    public uint ByteOffsetForPartitionAlignment;
}

internal static unsafe class Native
{
    private const string IoRingApi = "api-ms-win-core-ioring-l1-1-0.dll";
    private const string Kernel32 = "kernel32.dll";

    public const int S_OK = 0;
    public const uint INFINITE = 0xFFFFFFFF;

    public const int IORING_REF_RAW = 0;
    public const int IORING_REF_REGISTERED = 1;

    public const int IORING_OP_READ = 1;
    public const int IORING_OP_WRITE = 5;
    public const int IORING_OP_FLUSH = 6;

    public const int IORING_FEATURE_UM_EMULATION = 1;
    public const int IORING_FEATURE_SET_COMPLETION_EVENT = 2;

    public const uint GENERIC_READ = 0x80000000;
    public const uint GENERIC_WRITE = 0x40000000;
    public const uint FILE_FLAG_WRITE_THROUGH = 0x80000000;
    public const uint FILE_FLAG_OVERLAPPED = 0x40000000;
    public const uint FILE_FLAG_NO_BUFFERING = 0x20000000;
    public const uint FILE_FLAG_RANDOM_ACCESS = 0x10000000;
    public const uint FILE_FLAG_SEQUENTIAL_SCAN = 0x08000000;
    public const uint FILE_ATTRIBUTE_NORMAL = 0x80;
    public const int FileStorageInfo = 16;

    // ---- I/O ring -------------------------------------------------------------------------------

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int QueryIoRingCapabilities(IORING_CAPABILITIES* capabilities);

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int CreateIoRing(int ioringVersion, IORING_CREATE_FLAGS flags, uint submissionQueueSize, uint completionQueueSize, nint* handle);

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int CloseIoRing(nint ioRing);

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int IsIoRingOpSupported(nint ioRing, int op);

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int SubmitIoRing(nint ioRing, uint waitOperations, uint milliseconds, uint* submittedEntries);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int PopIoRingCompletion(nint ioRing, IORING_CQE* cqe);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingReadFile(nint ioRing, IORING_HANDLE_REF fileRef, IORING_BUFFER_REF dataRef,
        uint numberOfBytesToRead, ulong fileOffset, nuint userData, int sqeFlags);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingWriteFile(nint ioRing, IORING_HANDLE_REF fileRef, IORING_BUFFER_REF bufferRef,
        uint numberOfBytesToWrite, ulong fileOffset, int writeFlags, nuint userData, int sqeFlags);

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int BuildIoRingRegisterBuffers(nint ioRing, uint count, IORING_BUFFER_INFO* buffers, nuint userData);

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int BuildIoRingRegisterFileHandles(nint ioRing, uint count, nint* handles, nuint userData);

    public const byte FILE_SKIP_SET_EVENT_ON_HANDLE = 2;

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int SetFileCompletionNotificationModes(SafeFileHandle handle, byte flags);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int GetSystemTimes(long* idleTime, long* kernelTime, long* userTime);

    // ---- Files ----------------------------------------------------------------------------------

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true, CharSet = CharSet.Unicode)]
    public static extern SafeFileHandle CreateFileW(string fileName, uint desiredAccess, uint shareMode, nint securityAttributes,
        uint creationDisposition, uint flagsAndAttributes, nint templateFile);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int FlushFileBuffers(SafeFileHandle handle);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int GetFileInformationByHandleEx(SafeFileHandle handle, int fileInformationClass, void* info, uint size);
}
