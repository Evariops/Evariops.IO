using System.Runtime.InteropServices;

namespace DiskRing.Interop;

// Bindings for Linux io_uring (raw syscalls, no liburing) and the few libc calls the executor needs.
// Layouts follow include/uapi/linux/io_uring.h for 64-bit processes (x86-64 and arm64 share them).

[StructLayout(LayoutKind.Sequential)]
internal struct io_sqring_offsets
{
    public uint head, tail, ring_mask, ring_entries, flags, dropped, array, resv1;
    public ulong user_addr;
}

[StructLayout(LayoutKind.Sequential)]
internal struct io_cqring_offsets
{
    public uint head, tail, ring_mask, ring_entries, overflow, cqes, flags, resv1;
    public ulong user_addr;
}

[StructLayout(LayoutKind.Sequential)]
internal unsafe struct io_uring_params
{
    public uint sq_entries, cq_entries, flags, sq_thread_cpu, sq_thread_idle, features, wq_fd;
    public fixed uint resv[3];
    public io_sqring_offsets sq_off;
    public io_cqring_offsets cq_off;
}

[StructLayout(LayoutKind.Explicit, Size = 64)]
internal struct io_uring_sqe
{
    [FieldOffset(0)] public byte opcode;
    [FieldOffset(1)] public byte flags;
    [FieldOffset(2)] public ushort ioprio;
    [FieldOffset(4)] public int fd;
    [FieldOffset(8)] public ulong off;
    [FieldOffset(16)] public ulong addr;
    [FieldOffset(24)] public uint len;
    [FieldOffset(28)] public uint op_flags; // rw_flags, fsync_flags, sync_range_flags, cancel_flags...
    [FieldOffset(32)] public ulong user_data;
    [FieldOffset(40)] public ushort buf_index;
}

[StructLayout(LayoutKind.Sequential)]
internal struct io_uring_cqe
{
    public ulong user_data;
    public int res;
    public uint flags;
}

[StructLayout(LayoutKind.Sequential)]
internal struct io_uring_getevents_arg
{
    public ulong sigmask;
    public uint sigmask_sz;
    public uint min_wait_usec;
    public ulong ts;
}

[StructLayout(LayoutKind.Sequential)]
internal struct kernel_timespec
{
    public long tv_sec;
    public long tv_nsec;
}

[StructLayout(LayoutKind.Sequential)]
internal unsafe struct IoVec
{
    public void* iov_base;
    public nuint iov_len;
}

/// <summary>struct io_uring_rsrc_update (IORING_REGISTER_RING_FDS).</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct io_uring_rsrc_update
{
    public uint offset;
    public uint resv;
    public ulong data;
}

[StructLayout(LayoutKind.Sequential)]
internal struct RLimit
{
    public ulong rlim_cur;
    public ulong rlim_max;
}

internal static unsafe class Linux
{
    private const string Libc = "libc";

    // ---- io_uring -------------------------------------------------------------------------------

    public const long SYS_io_uring_setup = 425; // same number on x86-64 and arm64
    public const long SYS_io_uring_enter = 426;
    public const long SYS_io_uring_register = 427;

    public const uint IORING_SETUP_CQSIZE = 1u << 3;
    public const uint IORING_SETUP_CLAMP = 1u << 4;
    public const uint IORING_SETUP_R_DISABLED = 1u << 6;
    public const uint IORING_SETUP_SUBMIT_ALL = 1u << 7;
    public const uint IORING_SETUP_COOP_TASKRUN = 1u << 8;
    public const uint IORING_SETUP_TASKRUN_FLAG = 1u << 9;
    public const uint IORING_SETUP_SINGLE_ISSUER = 1u << 12;
    public const uint IORING_SETUP_DEFER_TASKRUN = 1u << 13;
    public const uint IORING_SETUP_NO_SQARRAY = 1u << 16;

    public const uint IORING_FEAT_SINGLE_MMAP = 1u << 0;
    public const uint IORING_FEAT_EXT_ARG = 1u << 8;
    public const uint IORING_FEAT_MIN_TIMEOUT = 1u << 15;

    public const long IORING_OFF_SQ_RING = 0;
    public const long IORING_OFF_SQES = 0x10000000;

    public const uint IORING_ENTER_GETEVENTS = 1u << 0;
    public const uint IORING_ENTER_EXT_ARG = 1u << 3;
    public const uint IORING_ENTER_REGISTERED_RING = 1u << 4;

    public const uint IORING_SQ_TASKRUN = 1u << 2;

    public const uint IORING_CQE_F_MORE = 1u << 1;

    public const byte IORING_OP_READV = 1;
    public const byte IORING_OP_WRITEV = 2;
    public const byte IORING_OP_FSYNC = 3;
    public const byte IORING_OP_READ_FIXED = 4;
    public const byte IORING_OP_WRITE_FIXED = 5;
    public const byte IORING_OP_POLL_ADD = 6;
    public const byte IORING_OP_SYNC_FILE_RANGE = 8;
    public const byte IORING_OP_ASYNC_CANCEL = 14;
    public const byte IORING_OP_READ = 22;
    public const byte IORING_OP_WRITE = 23;

    public const uint IORING_POLL_ADD_MULTI = 1;
    public const uint POLLIN = 1;

    public const uint IORING_FSYNC_DATASYNC = 1;
    public const uint SYNC_FILE_RANGE_WRITE = 2;
    public const uint RWF_DSYNC = 2;

    public const uint IORING_REGISTER_BUFFERS = 0;
    public const uint IORING_REGISTER_ENABLE_RINGS = 12;
    public const uint IORING_REGISTER_IOWQ_MAX_WORKERS = 19;
    public const uint IORING_REGISTER_RING_FDS = 20;
    public const uint IORING_UNREGISTER_RING_FDS = 21;

    public static int io_uring_setup(uint entries, io_uring_params* p) => (int)syscall(SYS_io_uring_setup, entries, (long)p, 0, 0, 0, 0);

    public static int io_uring_enter(int fd, uint toSubmit, uint minComplete, uint flags, void* arg, nuint argSize) =>
        (int)syscall(SYS_io_uring_enter, fd, toSubmit, minComplete, flags, (long)arg, (long)argSize);

    public static int io_uring_register(int fd, uint opcode, void* arg, uint count) =>
        (int)syscall(SYS_io_uring_register, fd, opcode, (long)arg, count, 0, 0);

    // syscall(2) is variadic; on x86-64 and arm64 Linux, integer arguments travel in the same registers either way.
    [DllImport(Libc, SetLastError = true)]
    private static extern long syscall(long number, long a1, long a2, long a3, long a4, long a5, long a6);

    // The same entry points for the calls whose errno nobody reads (futex, a wake-up written to an eventfd): without
    // SetLastError the stub does not clear errno before the call nor save it after.
    [DllImport(Libc, EntryPoint = "syscall")]
    private static extern long SyscallIgnoringErrno(long number, long a1, long a2, long a3, long a4, long a5, long a6);

    [DllImport(Libc, EntryPoint = "write")]
    public static extern nint WriteIgnoringErrno(int fd, void* buffer, nuint count);

    // ---- errno ----------------------------------------------------------------------------------

    public const int EPERM = 1;
    public const int ENOENT = 2;
    public const int EINTR = 4;
    public const int EAGAIN = 11;
    public const int ENOMEM = 12;
    public const int EACCES = 13;
    public const int EBUSY = 16;
    public const int EEXIST = 17;
    public const int EINVAL = 22;
    public const int EMFILE = 24;
    public const int ENOSYS = 38;
    public const int ETIME = 62;
    public const int EOPNOTSUPP = 95;
    public const int ETIMEDOUT = 110;
    public const int EALREADY = 114;
    public const int ECANCELED = 125;

    /// <summary>
    /// The library reports errors as HRESULTs on every platform. Cancellation and end of file keep their
    /// Windows codes (callers test them); any other errno travels in a customer-defined HRESULT (0xA000xxxx).
    /// </summary>
    public static int StatusFromErrno(int errno) => errno switch
    {
        ECANCELED => Native.HRESULT_OPERATION_ABORTED,
        _ => unchecked((int)0xA0000000u | (errno & 0xFFFF)),
    };

    public static bool IsErrnoStatus(int status) => ((uint)status & 0xFFFF0000u) == 0xA0000000u;

    // ---- files ----------------------------------------------------------------------------------

    public const int O_RDONLY = 0;
    public const int O_WRONLY = 1;
    public const int O_RDWR = 2;
    public const int O_CREAT = 0x40;
    public const int O_EXCL = 0x80;
    public const int O_TRUNC = 0x200;
    public const int O_DSYNC = 0x1000;
    public const int O_CLOEXEC = 0x80000;

    public static int O_DIRECT => RuntimeInformation.ProcessArchitecture is Architecture.Arm64 or Architecture.Arm ? 0x10000 : 0x4000;

    public const int POSIX_FADV_RANDOM = 1;
    public const int POSIX_FADV_SEQUENTIAL = 2;
    public const int POSIX_FADV_DONTNEED = 4;
    public const int FALLOC_FL_KEEP_SIZE = 1;
    public const int FALLOC_FL_WRITE_ZEROES = 0x80; // Linux 6.17 (ext4), 7.3 (XFS): written, zeroed extents

    [DllImport(Libc, SetLastError = true)]
    public static extern int open([MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags, int mode);

    [DllImport(Libc, SetLastError = true)]
    public static extern int close(int fd);

    [DllImport(Libc, SetLastError = true)]
    public static extern nint read(int fd, void* buffer, nuint count);

    [DllImport(Libc, SetLastError = true)]
    public static extern nint write(int fd, void* buffer, nuint count);

    [DllImport(Libc, SetLastError = true)]
    public static extern nint pread(int fd, void* buffer, nuint count, long offset);

    [DllImport(Libc, SetLastError = true)]
    public static extern nint pwritev2(int fd, IoVec* iov, int count, long offset, int flags);

    [DllImport(Libc, SetLastError = true)]
    public static extern int fallocate(int fd, int mode, long offset, long length);

    [DllImport(Libc, SetLastError = true)]
    public static extern int fdatasync(int fd);

    [DllImport(Libc, SetLastError = true)]
    public static extern int fsync(int fd);

    [DllImport(Libc, SetLastError = true)]
    public static extern int sync_file_range(int fd, long offset, long nbytes, uint flags);

    [DllImport(Libc, SetLastError = true)]
    public static extern nint preadv(int fd, IoVec* iov, int count, long offset);

    [DllImport(Libc, SetLastError = true)]
    public static extern int ftruncate(int fd, long length);

    [DllImport(Libc)]
    public static extern int posix_fadvise(int fd, long offset, long length, int advice); // returns the error, no errno

    public const int AT_EMPTY_PATH = 0x1000;
    public const uint STATX_DIOALIGN = 0x2000;

    /// <summary>struct statx is 256 bytes; stx_mask at 0, stx_dio_mem_align at 152, stx_dio_offset_align at 156.</summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern int statx(int dirfd, [MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags, uint mask, byte* buffer);

    // ---- eventfd, mmap ----------------------------------------------------------------------------

    public const int EFD_CLOEXEC = 0x80000;

    [DllImport(Libc, SetLastError = true)]
    public static extern int eventfd(uint initval, int flags);

    public const int PROT_READ = 1;
    public const int PROT_WRITE = 2;
    public const int MAP_SHARED = 1;
    public const int MAP_POPULATE = 0x8000;

    [DllImport(Libc, SetLastError = true)]
    public static extern void* mmap(void* address, nuint length, int prot, int flags, int fd, long offset);

    [DllImport(Libc, SetLastError = true)]
    public static extern int munmap(void* address, nuint length);

    public const int MADV_HUGEPAGE = 14;

    [DllImport(Libc, SetLastError = true)]
    public static extern int madvise(void* address, nuint length, int advice);

    public const int RLIMIT_MEMLOCK = 8;

    [DllImport(Libc, SetLastError = true)]
    public static extern int getrlimit(int resource, RLimit* limit);

    // ---- threads ----------------------------------------------------------------------------------

    [DllImport(Libc)]
    public static extern int gettid();

    [DllImport(Libc, SetLastError = true)]
    public static extern int sched_setaffinity(int pid, nuint size, ulong* mask);

    public const int RUSAGE_THREAD = 1;

    /// <summary>struct rusage is 144 bytes on 64-bit Linux; ru_nivcsw (involuntary context switches) is at 136.</summary>
    [DllImport(Libc)]
    public static extern int getrusage(int who, byte* usage);

    /// <summary>Times the calling thread was preempted (involuntary context switches), or -1.</summary>
    public static long InvoluntarySwitches()
    {
        byte* usage = stackalloc byte[144];
        return getrusage(RUSAGE_THREAD, usage) == 0 ? *(long*)(usage + 136) : -1;
    }

    public const int PRIO_PROCESS = 0;

    /// <summary>On Linux a "process" priority given a thread id applies to that thread only (nice is per task).</summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern int setpriority(int which, uint who, int prio);

    // ---- futex ------------------------------------------------------------------------------------

    private static long SYS_futex => RuntimeInformation.ProcessArchitecture is Architecture.Arm64 ? 98 : 202;
    private const int FUTEX_WAIT_PRIVATE = 128 | 0;
    private const int FUTEX_WAKE_PRIVATE = 128 | 1;

    /// <summary>Sleeps while <c>*address == expected</c> (or until the timeout, in nanoseconds; negative = none).</summary>
    public static void FutexWait(int* address, int expected, long timeoutNanoseconds = -1)
    {
        kernel_timespec timeout = new() { tv_sec = timeoutNanoseconds / 1_000_000_000, tv_nsec = timeoutNanoseconds % 1_000_000_000 };
        SyscallIgnoringErrno(SYS_futex, (long)address, FUTEX_WAIT_PRIVATE, expected, timeoutNanoseconds < 0 ? 0 : (long)&timeout, 0, 0);
    }

    public static void FutexWake(int* address, int count) => SyscallIgnoringErrno(SYS_futex, (long)address, FUTEX_WAKE_PRIVATE, count, 0, 0, 0);

    [DllImport(Libc)]
    public static extern int clock_gettime(int clock, kernel_timespec* time);

    public const int CLOCK_PROCESS_CPUTIME_ID = 2;

    /// <summary>The CPU-time clock of any thread of this process (MAKE_THREAD_CPUCLOCK(tid, CPUCLOCK_SCHED)).</summary>
    public static int ThreadCpuClock(int tid) => (~tid << 3) | 4 | 2;

    public static long ClockNanoseconds(int clock)
    {
        kernel_timespec t;
        return clock_gettime(clock, &t) == 0 ? t.tv_sec * 1_000_000_000 + t.tv_nsec : 0;
    }

    public static string ErrorMessage(int errno) => $"{Marshal.GetPInvokeErrorMessage(errno)} (errno {errno})";
}
