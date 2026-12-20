using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

[StructLayout(LayoutKind.Sequential)]
internal struct SYSTEM_PROCESSOR_PERFORMANCE_INFORMATION
{
    public long IdleTime;
    public long KernelTime;
    public long UserTime;
    public long DpcTime;
    public long InterruptTime;
    public uint InterruptCount;
}

/// <summary>Windows calls only the benchmark makes (measurements, file layout, the IOCP baseline): the library's own are in Evariops.IO.Rings.Interop.Native.</summary>
internal static unsafe class BenchNative
{
    private const string Kernel32 = "kernel32.dll";

    public const byte FILE_SKIP_SET_EVENT_ON_HANDLE = 2;
    public const uint FSCTL_MANAGE_BYPASS_IO = 0x00090448;
    public const uint FSCTL_GET_RETRIEVAL_POINTERS = 0x00090073;
    public const int ERROR_MORE_DATA = 234;

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int SetFileCompletionNotificationModes(SafeFileHandle handle, byte flags);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int FlushFileBuffers(SafeFileHandle handle);

    /// <summary>With a null <paramref name="buffer"/>, only writes the length needed.</summary>
    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int GetLogicalProcessorInformationEx(int relationship, [Out] byte[]? buffer, ref uint length);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int DeviceIoControl(SafeFileHandle handle, uint code, void* input, uint inputSize, void* output, uint outputSize,
        uint* bytesReturned, nint overlapped);

    [DllImport(Kernel32, ExactSpelling = true)]
    public static extern int QueryProcessCycleTime(nint process, ulong* cycles);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int GetSystemTimes(long* idleTime, long* kernelTime, long* userTime);

    [DllImport("ntdll.dll", ExactSpelling = true)]
    public static extern int NtQuerySystemInformation(int systemInformationClass, void* info, uint length, uint* returnLength);

    public const uint CREATE_WAITABLE_TIMER_HIGH_RESOLUTION = 2;
    public const uint TIMER_ALL_ACCESS = 0x1F0003;

    /// <summary>A high-resolution timer waits about the time asked (Thread.Sleep(1) lasts a timer tick: 15.6 ms by default).</summary>
    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true, CharSet = CharSet.Unicode)]
    public static extern nint CreateWaitableTimerExW(nint attributes, string? name, uint flags, uint access);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern int SetWaitableTimer(nint timer, long* dueTime, int period, nint completion, nint argument, int resume);

    [DllImport(Kernel32, ExactSpelling = true, SetLastError = true)]
    public static extern uint WaitForSingleObject(nint handle, uint milliseconds);
}
