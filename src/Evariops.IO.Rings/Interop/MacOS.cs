using System.Runtime.InteropServices;

namespace Evariops.IO.Rings.Interop;

// Bindings for macOS on Apple silicon, for its compatibility mode. It has no I/O ring: the rings run on the worker threads of
// ThreadEngine there, and these are the calls that differ from Linux's. Those that are the same (pread, preadv, fsync, lseek,
// close) are Linux's bindings, reached through Posix.
//
// open and fcntl are variadic. On Apple silicon the variadic arguments of a call go on the stack, where Linux and x64 pass
// them in registers: bound with three parameters, both read whatever the stack held there (a file created with arbitrary
// permissions, a cache turned off or not by chance). The parameters named r2 to r7 fill the registers left, so that the last
// one lands where the callee looks for it.
internal static class MacOS
{
    private const string LibSystem = "/usr/lib/libSystem.B.dylib";

    /// <summary>
    /// Whether the library's bindings hold here: Apple silicon only (the calling convention above), from macOS 14.4, the first
    /// one with a public counterpart of the futex.
    /// </summary>
    public static bool IsAvailable => OperatingSystem.IsMacOSVersionAtLeast(14, 4) && RuntimeInformation.ProcessArchitecture == Architecture.Arm64;

    // ---- errno: those whose number is not Linux's ---------------------------------------------------

    public const int EAGAIN = 35;
    public const int EALREADY = 37;
    public const int ENOTSUP = 45;
    public const int ENAMETOOLONG = 63;
    public const int EDQUOT = 69;
    public const int ECANCELED = 89;
    private const int ENOTTY = 25;

    // ---- files --------------------------------------------------------------------------------------

    public const int O_CREAT = 0x200;
    public const int O_TRUNC = 0x400;
    public const int O_EXCL = 0x800;
    public const int O_CLOEXEC = 0x1000000;

    private const int F_NOCACHE = 48;
    private const int F_FULLFSYNC = 51;

    [DllImport(LibSystem, SetLastError = true)]
    private static extern int open([MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags, nint r2, nint r3, nint r4, nint r5, nint r6, nint r7, nint mode);

    [DllImport(LibSystem, SetLastError = true)]
    private static extern int fcntl(int fd, int command, nint r2, nint r3, nint r4, nint r5, nint r6, nint r7, nint argument);

    public static int Open(string path, int flags, int mode) => open(path, flags, 0, 0, 0, 0, 0, 0, mode);

    /// <summary>
    /// The transfers of this descriptor leave the system's cache alone: the counterpart of O_DIRECT, which asks for no
    /// alignment (what is not aligned on a page goes through the cache). False when the file has no such thing.
    /// </summary>
    public static bool BypassCache(int fd) => fcntl(fd, F_NOCACHE, 0, 0, 0, 0, 0, 0, 1) != -1;

    /// <summary>
    /// Makes what was written to the file durable. fsync does not on macOS: it leaves the data in the drive's own cache, and says
    /// so in its manual. Where the file system has no such request (a network share), fsync is all there is. Any other failure is
    /// one: an fsync that succeeds after it would hide a lost write.
    /// </summary>
    public static int FullSync(int fd)
    {
        int result = fcntl(fd, F_FULLFSYNC, 0, 0, 0, 0, 0, 0, 0);
        if (result != -1)
            return 0;
        return Marshal.GetLastPInvokeError() is ENOTSUP or ENOTTY or Linux.EINVAL ? Linux.fsync(fd) : -1;
    }

    /// <summary><paramref name="iov"/>: the address of <paramref name="count"/> <see cref="IoVec"/>.</summary>
    [DllImport(LibSystem, SetLastError = true)]
    public static extern nint pwritev(int fd, nint iov, int count, long offset);

    // ---- waiting on an address ------------------------------------------------------------------------

    private const uint OS_CLOCK_MACH_ABSOLUTE_TIME = 32;

    [DllImport(LibSystem)]
    private static extern int os_sync_wait_on_address(nint address, ulong value, nuint size, uint flags);

    [DllImport(LibSystem)]
    private static extern int os_sync_wait_on_address_with_timeout(nint address, ulong value, nuint size, uint flags, uint clock, ulong nanoseconds);

    [DllImport(LibSystem)]
    private static extern int os_sync_wake_by_address_any(nint address, nuint size, uint flags);

    [DllImport(LibSystem)]
    private static extern int os_sync_wake_by_address_all(nint address, nuint size, uint flags);

    /// <summary>Sleeps while the int at <paramref name="address"/> equals <paramref name="expected"/> (or until the timeout, in nanoseconds; negative = none).</summary>
    public static void Wait(nint address, int expected, long timeoutNanoseconds)
    {
        if (timeoutNanoseconds < 0)
            _ = os_sync_wait_on_address(address, (uint)expected, sizeof(int), 0);
        else if (timeoutNanoseconds > 0) // 0 is refused, and there is nothing to wait for
            _ = os_sync_wait_on_address_with_timeout(address, (uint)expected, sizeof(int), 0, OS_CLOCK_MACH_ABSOLUTE_TIME, (ulong)timeoutNanoseconds);
    }

    private const int WakesOneByOne = 8;

    /// <summary>Wakes up to <paramref name="count"/> threads: one call for each, or one for all of them when that is many (those too many sleep again).</summary>
    public static void Wake(nint address, int count)
    {
        if (count > WakesOneByOne)
        {
            _ = os_sync_wake_by_address_all(address, sizeof(int), 0);
            return;
        }

        while (count-- > 0 && os_sync_wake_by_address_any(address, sizeof(int), 0) >= 0)
        {
            // it fails once nobody waits
        }
    }

    // ---- threads --------------------------------------------------------------------------------------

    [DllImport(LibSystem)]
    private static extern nint pthread_self();

    [DllImport(LibSystem)]
    private static extern uint pthread_mach_thread_np(nint thread);

    /// <summary>What names the calling thread to <see cref="CpuNanoseconds"/>, for as long as it lives.</summary>
    public static int CurrentThread() => (int)pthread_mach_thread_np(pthread_self());

    [StructLayout(LayoutKind.Sequential)]
    private struct ThreadBasicInfo
    {
        public int UserSeconds, UserMicroseconds, SystemSeconds, SystemMicroseconds;
        public int CpuUsage, Policy, RunState, Flags, SuspendCount, SleepTime;
    }

    private const int THREAD_BASIC_INFO = 3;

    [DllImport(LibSystem)]
    private static extern int thread_info(uint thread, int flavor, ref ThreadBasicInfo info, ref uint count);

    /// <summary>The CPU time of a thread of this process so far, the system's on its behalf included (to the microsecond); 0 when it is gone.</summary>
    public static long CpuNanoseconds(int thread)
    {
        ThreadBasicInfo info = default;
        uint count = 10; // the ints of the structure
        if (thread_info((uint)thread, THREAD_BASIC_INFO, ref info, ref count) != 0)
            return 0;
        return (info.UserSeconds + (long)info.SystemSeconds) * 1_000_000_000 + (info.UserMicroseconds + (long)info.SystemMicroseconds) * 1000;
    }
}
