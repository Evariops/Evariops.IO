using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace DiskRing.Interop;

// Bindings for the Windows I/O ring API (ioringapi.h, Windows 11 21H2+; writes/flush need 22H2+,
// scatter/gather 24H2+) and the few Win32 calls the executor needs. Layouts assume a 64-bit process.
//
// Cost model: Build* and PopIoRingCompletion only touch the user-mode rings shared with the kernel,
// so they are bound with [SuppressGCTransition] (a plain call, no GC mode switch). SubmitIoRing and the
// waits are the only entries that can block: they keep the regular transition.
//
// Memory is passed as an address (nint, the same machine word as a pointer): the kernel reads or writes it, nothing
// here does. Calls made once per ring, file or process take their structures by ref, in or out: the runtime's stub
// pins them, which costs about a nanosecond. The calls of the I/O path cannot pay that (measured: +0.8 to 1.5 ns per
// completion popped, 5 to 10 %): each one is a pointer import behind an inlined wrapper that pins its arguments with
// `fixed`, which the JIT drops for locals: the code generated is the same as with pointers in the caller.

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
internal struct IORING_BUFFER_REF
{
    [FieldOffset(0)] public int Kind;
    [FieldOffset(8)] public nint Address;
    [FieldOffset(8)] public uint BufferIndex;
    [FieldOffset(12)] public uint Offset;
}

[StructLayout(LayoutKind.Sequential)]
internal struct IORING_BUFFER_INFO
{
    public nint Address;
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

internal static class Native
{
    private const string IoRingApi = "api-ms-win-core-ioring-l1-1-0.dll";
    private const string Kernel32 = "kernel32.dll";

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

    // ---- I/O ring -------------------------------------------------------------------------------

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int QueryIoRingCapabilities(out IORING_CAPABILITIES capabilities);

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int CreateIoRing(int ioringVersion, IORING_CREATE_FLAGS flags, uint submissionQueueSize, uint completionQueueSize, out nint handle);

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int CloseIoRing(nint ioRing);

    [DllImport(IoRingApi, ExactSpelling = true, EntryPoint = "SubmitIoRing")]
    private static extern unsafe int SubmitIoRingRaw(nint ioRing, uint waitOperations, uint milliseconds, uint* submittedEntries);

    /// <summary>The call writes <paramref name="submitted"/>, but may not when it fails: the caller sets it first.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int SubmitIoRing(nint ioRing, uint waitOperations, uint milliseconds, ref uint submitted)
    {
        unsafe
        {
            fixed (uint* entries = &submitted)
                return SubmitIoRingRaw(ioRing, waitOperations, milliseconds, entries);
        }
    }

    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int SetIoRingCompletionEvent(nint ioRing, nint hEvent);

    [DllImport(IoRingApi, ExactSpelling = true, EntryPoint = "PopIoRingCompletion"), SuppressGCTransition]
    private static extern unsafe int PopIoRingCompletionRaw(nint ioRing, IORING_CQE* cqe);

    /// <summary><paramref name="cqe"/> is written only when the call returns <see cref="S_OK"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int PopIoRingCompletion(nint ioRing, out IORING_CQE cqe)
    {
        Unsafe.SkipInit(out cqe);
        unsafe
        {
            fixed (IORING_CQE* entry = &cqe)
                return PopIoRingCompletionRaw(ioRing, entry);
        }
    }

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingReadFile(nint ioRing, IORING_HANDLE_REF fileRef, IORING_BUFFER_REF dataRef,
        uint numberOfBytesToRead, ulong fileOffset, nuint userData, int sqeFlags);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingWriteFile(nint ioRing, IORING_HANDLE_REF fileRef, IORING_BUFFER_REF bufferRef,
        uint numberOfBytesToWrite, ulong fileOffset, int writeFlags, nuint userData, int sqeFlags);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingFlushFile(nint ioRing, IORING_HANDLE_REF fileRef, int flushMode, nuint userData, int sqeFlags);

    /// <summary>
    /// Reads contiguous file bytes into page-sized buffers (one FILE_SEGMENT_ELEMENT = one 4 KiB page). IoRing v4.
    /// <paramref name="segments"/>: the address of the list, which must stay in place until the operation completes.
    /// </summary>
    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingReadFileScatter(nint ioRing, IORING_HANDLE_REF fileRef, uint segmentCount, nint segments,
        uint numberOfBytesToRead, ulong fileOffset, nuint userData, int sqeFlags);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingWriteFileGather(nint ioRing, IORING_HANDLE_REF fileRef, uint segmentCount, nint segments,
        uint numberOfBytesToWrite, ulong fileOffset, int writeFlags, nuint userData, int sqeFlags);

    [DllImport(IoRingApi, ExactSpelling = true), SuppressGCTransition]
    public static extern int BuildIoRingCancelRequest(nint ioRing, IORING_HANDLE_REF file, nuint opToCancel, nuint userData);

    /// <summary><paramref name="buffers"/>: the address of an array of <see cref="IORING_BUFFER_INFO"/> that stays in place until the operation completes.</summary>
    [DllImport(IoRingApi, ExactSpelling = true)]
    public static extern int BuildIoRingRegisterBuffers(nint ioRing, uint count, nint buffers, nuint userData);

    // ---- Files ----------------------------------------------------------------------------------

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true, CharSet = CharSet.Unicode)]
    public static extern SafeFileHandle CreateFileW(string fileName, uint desiredAccess, uint shareMode, nint securityAttributes,
        uint creationDisposition, uint flagsAndAttributes, nint templateFile);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern SafeFileHandle ReOpenFile(SafeFileHandle original, uint desiredAccess, uint shareMode, uint flagsAndAttributes);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int FlushFileBuffers(SafeFileHandle handle);

    // Synchronous positional I/O on a handle opened without FILE_FLAG_OVERLAPPED (the offset travels in the OVERLAPPED).
    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true, EntryPoint = "ReadFile")]
    private static extern unsafe int ReadFileRaw(nint handle, nint buffer, uint length, uint* read, NativeOverlapped* overlapped);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true, EntryPoint = "WriteFile")]
    private static extern unsafe int WriteFileRaw(nint handle, nint buffer, uint length, uint* written, NativeOverlapped* overlapped);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int ReadFile(nint handle, nint buffer, uint length, ref uint read, ref NativeOverlapped overlapped)
    {
        unsafe
        {
            fixed (uint* transferred = &read)
            fixed (NativeOverlapped* position = &overlapped)
                return ReadFileRaw(handle, buffer, length, transferred, position);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int WriteFile(nint handle, nint buffer, uint length, ref uint written, ref NativeOverlapped overlapped)
    {
        unsafe
        {
            fixed (uint* transferred = &written)
            fixed (NativeOverlapped* position = &overlapped)
                return WriteFileRaw(handle, buffer, length, transferred, position);
        }
    }

    /// <summary>FILE_STORAGE_INFO (the only information class the library asks for).</summary>
    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int GetFileInformationByHandleEx(SafeFileHandle handle, int fileInformationClass, out FILE_STORAGE_INFO info, uint size);

    /// <summary>FILE_ALLOCATION_INFO: one 64-bit size.</summary>
    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int SetFileInformationByHandle(SafeFileHandle handle, int fileInformationClass, in long info, uint size);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int SetFileValidData(SafeFileHandle handle, long validDataLength);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int DeviceIoControl(SafeFileHandle handle, uint code, ref byte input, uint inputSize, ref byte output, uint outputSize,
        out uint bytesReturned, nint overlapped);

    // ---- Events, waits, threads -----------------------------------------------------------------

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern nint CreateEventW(nint securityAttributes, int manualReset, int initialState, nint name);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int SetEvent(nint handle);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int ResetEvent(nint handle);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int CloseHandle(nint handle);

    [DllImport(Kernel32, ExactSpelling = true, EntryPoint = "WaitForMultipleObjects")]
    private static extern unsafe uint WaitForMultipleObjectsRaw(uint count, nint* handles, int waitAll, uint milliseconds);

    /// <summary>Waits until either handle is signaled, or the timeout.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static uint WaitForEither(nint first, nint second, uint milliseconds)
    {
        HandlePair handles = new() { First = first, Second = second };
        unsafe { return WaitForMultipleObjectsRaw(2, &handles.First, 0, milliseconds); }
    }

    /// <summary>Two handles one after the other, as WaitForMultipleObjects reads them.</summary>
    [StructLayout(LayoutKind.Sequential)]
    private struct HandlePair
    {
        public nint First;
        public nint Second;
    }

    [DllImport(Kernel32, ExactSpelling = true), SuppressGCTransition]
    public static extern nint GetCurrentThread();

    [DllImport(Kernel32, ExactSpelling = true), SuppressGCTransition]
    public static extern nint GetCurrentProcess();

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int DuplicateHandle(nint sourceProcess, nint source, nint targetProcess, out nint target, uint access, int inherit, uint options);

    /// <summary>The access QueryThreadCycleTime needs at least.</summary>
    public const uint THREAD_QUERY_LIMITED_INFORMATION = 0x0800;

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int QueryThreadCycleTime(nint thread, out ulong cycles);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern nuint SetThreadAffinityMask(nint thread, nuint mask);

    /// <summary>With a null <paramref name="buffer"/>, only writes the length needed.</summary>
    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int GetLogicalProcessorInformationEx(int relationship, [Out] byte[]? buffer, ref uint length);

    // ---- Privileges (SetFileValidData needs SeManageVolumePrivilege enabled in the token) ---------

    public const uint TOKEN_ADJUST_PRIVILEGES = 0x20;
    public const uint TOKEN_QUERY = 0x8;
    public const uint SE_PRIVILEGE_ENABLED = 2;
    public const int ERROR_NOT_ALL_ASSIGNED = 1300;

    /// <summary>
    /// One privilege. A LUID is two 32-bit halves, aligned on 4 bytes: it sits at offset 4, not 8 (Pack = 4). With the
    /// natural alignment of a long, AdjustTokenPrivileges read a wrong LUID and enabled nothing.
    /// </summary>
    [StructLayout(LayoutKind.Sequential, Pack = 4)]
    public struct TOKEN_PRIVILEGES
    {
        public uint PrivilegeCount;
        public long Luid;
        public uint Attributes;
    }

    [DllImport("advapi32.dll", ExactSpelling = true, SetLastError = true)]
    public static extern int OpenProcessToken(nint process, uint desiredAccess, out nint token);

    [DllImport("advapi32.dll", ExactSpelling = true, SetLastError = true, CharSet = CharSet.Unicode)]
    public static extern int LookupPrivilegeValueW(string? systemName, string name, out long luid);

    [DllImport("advapi32.dll", ExactSpelling = true, SetLastError = true)]
    public static extern int AdjustTokenPrivileges(nint token, int disableAll, in TOKEN_PRIVILEGES newState, uint bufferLength, nint previousState, nint returnLength);
}
