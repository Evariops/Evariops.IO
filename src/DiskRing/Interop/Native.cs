using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace DiskRing.Interop;

// Bindings for the Windows I/O ring API (ioringapi.h, Windows 11 21H2+; writes/flush need 22H2+,
// scatter/gather 24H2+) and the few Win32 calls the executor needs. Layouts assume a 64-bit process.
//
// Cost model: Build* and PopIoRingCompletion only touch the user-mode rings shared with the kernel,
// so they are bound with [SuppressGCTransition] (a plain call, no GC mode switch). SubmitIoRing and the
// waits are the only entries that can block: they keep the regular transition.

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

[StructLayout(LayoutKind.Sequential)]
internal unsafe struct SYSTEM_PROCESSOR_PERFORMANCE_INFORMATION
{
    public long IdleTime;
    public long KernelTime;
    public long UserTime;
    public long DpcTime;
    public long InterruptTime;
    public uint InterruptCount;
}

internal static unsafe class Native
{
    private const string IoRingApi = "api-ms-win-core-ioring-l1-1-0.dll";
    private const string Kernel32 = "kernel32.dll";
    private const string NtDll = "ntdll.dll";

    public const int S_OK = 0;
    public const uint INFINITE = 0xFFFFFFFF;
    public const uint WAIT_OBJECT_0 = 0;
    public const uint IORING_SUBMIT_WAIT_ALL = uint.MaxValue;

    public const int IORING_REF_RAW = 0;
    public const int IORING_REF_REGISTERED = 1;

    public const int IORING_OP_READ = 1;
    public const int IORING_OP_CANCEL = 4;
    public const int IORING_OP_WRITE = 5;
    public const int IORING_OP_FLUSH = 6;
    public const int IORING_OP_READ_SCATTER = 7;

    public const int IORING_FEATURE_UM_EMULATION = 1;
    public const int IORING_FEATURE_SET_COMPLETION_EVENT = 2;
    public const int IORING_CREATE_SKIP_BUILDER_PARAM_CHECKS = 1;
    public const int IOSQE_FLAGS_DRAIN_PRECEDING_OPS = 1;
    public const int FILE_WRITE_FLAGS_WRITE_THROUGH = 1;

    public const int HRESULT_OPERATION_ABORTED = unchecked((int)0x800703E3);
    public const int HRESULT_HANDLE_EOF = unchecked((int)0x80070026);

    public const uint GENERIC_READ = 0x80000000;
    public const uint GENERIC_WRITE = 0x40000000;
    public const uint FILE_FLAG_WRITE_THROUGH = 0x80000000;
    public const uint FILE_FLAG_OVERLAPPED = 0x40000000;
    public const uint FILE_FLAG_NO_BUFFERING = 0x20000000;
    public const uint FILE_FLAG_RANDOM_ACCESS = 0x10000000;
    public const uint FILE_FLAG_SEQUENTIAL_SCAN = 0x08000000;
    public const uint FILE_ATTRIBUTE_NORMAL = 0x80;
    public const int FileStorageInfo = 16;
    public const int FileAllocationInfo = 5;

    public const uint FSCTL_MANAGE_BYPASS_IO = 0x00090448;
    public const uint FSCTL_GET_RETRIEVAL_POINTERS = 0x00090073;
    public const int ERROR_MORE_DATA = 234;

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

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int SetIoRingCompletionEvent(nint ioRing, nint hEvent);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int PopIoRingCompletion(nint ioRing, IORING_CQE* cqe);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingReadFile(nint ioRing, IORING_HANDLE_REF fileRef, IORING_BUFFER_REF dataRef,
        uint numberOfBytesToRead, ulong fileOffset, nuint userData, int sqeFlags);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingWriteFile(nint ioRing, IORING_HANDLE_REF fileRef, IORING_BUFFER_REF bufferRef,
        uint numberOfBytesToWrite, ulong fileOffset, int writeFlags, nuint userData, int sqeFlags);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingFlushFile(nint ioRing, IORING_HANDLE_REF fileRef, int flushMode, nuint userData, int sqeFlags);

    /// <summary>Reads contiguous file bytes into page-sized buffers (one FILE_SEGMENT_ELEMENT = one 4 KiB page). IoRing v4.</summary>
    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingReadFileScatter(nint ioRing, IORING_HANDLE_REF fileRef, uint segmentCount, ulong* segments,
        uint numberOfBytesToRead, ulong fileOffset, nuint userData, int sqeFlags);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingWriteFileGather(nint ioRing, IORING_HANDLE_REF fileRef, uint segmentCount, ulong* segments,
        uint numberOfBytesToWrite, ulong fileOffset, int writeFlags, nuint userData, int sqeFlags);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingCancelRequest(nint ioRing, IORING_HANDLE_REF file, nuint opToCancel, nuint userData);

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int BuildIoRingRegisterBuffers(nint ioRing, uint count, IORING_BUFFER_INFO* buffers, nuint userData);

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int BuildIoRingRegisterFileHandles(nint ioRing, uint count, nint* handles, nuint userData);

    // ---- Files ----------------------------------------------------------------------------------

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true, CharSet = CharSet.Unicode)]
    public static extern SafeFileHandle CreateFileW(string fileName, uint desiredAccess, uint shareMode, nint securityAttributes,
        uint creationDisposition, uint flagsAndAttributes, nint templateFile);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern SafeFileHandle ReOpenFile(SafeFileHandle original, uint desiredAccess, uint shareMode, uint flagsAndAttributes);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int FlushFileBuffers(SafeFileHandle handle);

    // Synchronous positional I/O on a handle opened without FILE_FLAG_OVERLAPPED (the offset travels in the OVERLAPPED).
    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int ReadFile(nint handle, byte* buffer, uint length, uint* read, NativeOverlapped* overlapped);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int WriteFile(nint handle, byte* buffer, uint length, uint* written, NativeOverlapped* overlapped);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int GetFileInformationByHandleEx(SafeFileHandle handle, int fileInformationClass, void* info, uint size);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int SetFileInformationByHandle(SafeFileHandle handle, int fileInformationClass, void* info, uint size);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int SetFileValidData(SafeFileHandle handle, long validDataLength);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int DeviceIoControl(SafeFileHandle handle, uint code, void* input, uint inputSize, void* output, uint outputSize,
        uint* bytesReturned, nint overlapped);

    public const byte FILE_SKIP_SET_EVENT_ON_HANDLE = 2;

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int SetFileCompletionNotificationModes(SafeFileHandle handle, byte flags);

    // ---- Events, waits, threads -----------------------------------------------------------------

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern nint CreateEventW(nint securityAttributes, int manualReset, int initialState, nint name);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int SetEvent(nint handle);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int ResetEvent(nint handle);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int CloseHandle(nint handle);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern uint WaitForSingleObject(nint handle, uint milliseconds);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern uint WaitForMultipleObjects(uint count, nint* handles, int waitAll, uint milliseconds);

    [DllImport(Kernel32, ExactSpelling = true), SuppressGCTransition]
    public static extern nint GetCurrentThread();

    [DllImport(Kernel32, ExactSpelling = true), SuppressGCTransition]
    public static extern nint GetCurrentProcess();

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int QueryThreadCycleTime(nint thread, ulong* cycles);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int QueryProcessCycleTime(nint process, ulong* cycles);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern nuint SetThreadAffinityMask(nint thread, nuint mask);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int GetLogicalProcessorInformationEx(int relationship, void* buffer, uint* length);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int GetSystemTimes(long* idleTime, long* kernelTime, long* userTime);

    [DllImport(NtDll, ExactSpelling = true)]
    public static extern int NtQuerySystemInformation(int systemInformationClass, void* info, uint length, uint* returnLength);

    // ---- Privileges (SetFileValidData needs SeManageVolumePrivilege enabled in the token) ---------

    public const uint TOKEN_ADJUST_PRIVILEGES = 0x20;
    public const uint TOKEN_QUERY = 0x8;
    public const uint SE_PRIVILEGE_ENABLED = 2;
    public const int ERROR_NOT_ALL_ASSIGNED = 1300;

    [StructLayout(LayoutKind.Sequential)]
    public struct TOKEN_PRIVILEGES
    {
        public uint PrivilegeCount;
        public long Luid;
        public uint Attributes;
    }

    [DllImport("advapi32.dll", ExactSpelling = true, SetLastError = true)]
    public static extern int OpenProcessToken(nint process, uint desiredAccess, nint* token);

    [DllImport("advapi32.dll", ExactSpelling = true, SetLastError = true, CharSet = CharSet.Unicode)]
    public static extern int LookupPrivilegeValueW(string? systemName, string name, long* luid);

    [DllImport("advapi32.dll", ExactSpelling = true, SetLastError = true)]
    public static extern int AdjustTokenPrivileges(nint token, int disableAll, TOKEN_PRIVILEGES* newState, uint bufferLength, nint previousState, nint returnLength);
}
