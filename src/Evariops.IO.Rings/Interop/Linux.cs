using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings.Interop;

// Bindings for Linux io_uring (raw syscalls, no liburing) and the few libc calls the executor needs.
// Layouts follow include/uapi/linux/io_uring.h for 64-bit processes (x86-64 and arm64 share them).
// As in Native: memory travels as an address (nint); structures go by ref, in or out on the calls made once per ring
// or file, and the calls of the I/O path take their locals' addresses in inlined wrappers (no marshalling stub).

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
internal struct io_uring_params
{
    public uint sq_entries, cq_entries, flags, sq_thread_cpu, sq_thread_idle, features, wq_fd;
    public uint resv0, resv1, resv2;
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
internal struct IoVec
{
    public nint iov_base;
    public nuint iov_len;
}

/// <summary>struct statx, 256 bytes: only the fields the library reads.</summary>
[StructLayout(LayoutKind.Explicit, Size = 256)]
internal struct statx_t
{
    [FieldOffset(0)] public uint stx_mask;
    [FieldOffset(28)] public ushort stx_mode;
    [FieldOffset(32)] public ulong stx_ino;
    [FieldOffset(40)] public ulong stx_size;
    [FieldOffset(136)] public uint stx_dev_major;
    [FieldOffset(140)] public uint stx_dev_minor;
    [FieldOffset(152)] public uint stx_dio_mem_align;
    [FieldOffset(156)] public uint stx_dio_offset_align;
}

/// <summary>struct io_uring_rsrc_update2 (IORING_REGISTER_BUFFERS_UPDATE), 32 bytes.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct io_uring_rsrc_update2
{
    public uint offset;
    public uint resv;
    public ulong data;
    public ulong tags;
    public uint nr;
    public uint resv2;
}

/// <summary>struct io_uring_rsrc_update (IORING_REGISTER_RING_FDS).</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct io_uring_rsrc_update
{
    public uint offset;
    public uint resv;
    public ulong data;
}

/// <summary>struct io_uring_buf_reg (IORING_REGISTER_PBUF_RING), 40 bytes.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct io_uring_buf_reg
{
    public ulong ring_addr;
    public uint ring_entries;
    public ushort bgid, flags;
    public ulong resv0, resv1, resv2;
}

/// <summary>struct io_uring_recvmsg_out, 16 bytes: what a receive of messages that stays armed puts before the name, the control and the bytes, in the buffer it took.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct io_uring_recvmsg_out
{
    public uint namelen, controllen, payloadlen, flags;
}

/// <summary>struct cmsghdr, 16 bytes; its data lies behind it.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct CMsgHdr
{
    public nuint cmsg_len;
    public int cmsg_level, cmsg_type;
}

/// <summary>struct io_uring_buf, one buffer lent to the kernel, 16 bytes; the tail of their ring is the last field of its first entry.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct io_uring_buf
{
    public ulong addr;
    public uint len;
    public ushort bid;
    public ushort tail;
}

[StructLayout(LayoutKind.Sequential)]
internal struct PollFd
{
    public int fd;
    public short events, revents;
}

/// <summary>struct msghdr, 56 bytes.</summary>
[StructLayout(LayoutKind.Sequential)]
internal struct MsgHdr
{
    public nint msg_name;
    public uint msg_namelen;
    public nint msg_iov;
    public nuint msg_iovlen;
    public nint msg_control;
    public nuint msg_controllen;
    public int msg_flags;
}

[StructLayout(LayoutKind.Sequential)]
internal struct RLimit
{
    public ulong rlim_cur;
    public ulong rlim_max;
}

internal static class Linux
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
    public const uint IORING_SETUP_TASKRUN_FLAG = 1u << 9;
    public const uint IORING_SETUP_SINGLE_ISSUER = 1u << 12;
    public const uint IORING_SETUP_DEFER_TASKRUN = 1u << 13;
    public const uint IORING_SETUP_NO_SQARRAY = 1u << 16;


    public const long IORING_OFF_SQ_RING = 0;
    public const long IORING_OFF_SQES = 0x10000000;

    public const uint IORING_ENTER_GETEVENTS = 1u << 0;
    public const uint IORING_ENTER_EXT_ARG = 1u << 3;
    public const uint IORING_ENTER_REGISTERED_RING = 1u << 4;

    public const uint IORING_SQ_TASKRUN = 1u << 2;

    public const uint IORING_CQE_F_BUFFER = 1u << 0;
    public const uint IORING_CQE_F_MORE = 1u << 1;
    public const uint IORING_CQE_F_SOCK_NONEMPTY = 1u << 2;
    public const uint IORING_CQE_F_BUF_MORE = 1u << 4; // the kernel goes on filling the buffer (IOU_PBUF_RING_INC)
    public const int IORING_CQE_BUFFER_SHIFT = 16;

    public const byte IORING_OP_READV = 1;
    public const byte IORING_OP_WRITEV = 2;
    public const byte IORING_OP_FSYNC = 3;
    public const byte IORING_OP_READ_FIXED = 4;
    public const byte IORING_OP_WRITE_FIXED = 5;
    public const byte IORING_OP_POLL_ADD = 6;
    public const byte IORING_OP_SENDMSG = 9;
    public const byte IORING_OP_RECVMSG = 10;
    public const byte IORING_OP_ACCEPT = 13;
    public const byte IORING_OP_ASYNC_CANCEL = 14;
    public const byte IORING_OP_CONNECT = 16;
    public const byte IORING_OP_FALLOCATE = 17;
    public const byte IORING_OP_READ = 22;
    public const byte IORING_OP_WRITE = 23;
    public const byte IORING_OP_SEND = 26;
    public const byte IORING_OP_RECV = 27;
    public const byte IORING_OP_FTRUNCATE = 55;

    // In the entry's ioprio
    public const ushort IORING_RECVSEND_POLL_FIRST = 1 << 0;
    public const ushort IORING_RECV_MULTISHOT = 1 << 1;
    public const ushort IORING_SEND_VECTORIZED = 1 << 5;
    public const ushort IORING_ACCEPT_MULTISHOT = 1 << 0;

    public const uint IORING_POLL_ADD_MULTI = 1;
    public const uint POLLIN = 1;
    public const uint POLLOUT = 4;

    public const uint IORING_FSYNC_DATASYNC = 1;
    public const uint RWF_DSYNC = 2;
    public const int RWF_NOWAIT = 8;

    public const uint IORING_REGISTER_BUFFERS = 0;
    public const uint IORING_REGISTER_FILES = 2;
    public const uint IORING_REGISTER_ENABLE_RINGS = 12;
    public const uint IORING_REGISTER_FILES_UPDATE2 = 14;
    public const uint IORING_REGISTER_BUFFERS_UPDATE = 16;
    public const byte IOSQE_FIXED_FILE = 1 << 0;
    public const byte IOSQE_BUFFER_SELECT = 1 << 5;
    public const uint IORING_REGISTER_IOWQ_MAX_WORKERS = 19;
    public const uint IORING_REGISTER_RING_FDS = 20;
    public const uint IORING_UNREGISTER_RING_FDS = 21;
    public const uint IORING_REGISTER_PBUF_RING = 22;
    public const uint IORING_UNREGISTER_PBUF_RING = 23;
    public const ushort IOU_PBUF_RING_INC = 2; // a buffer is filled by several receives, one after the other

    public static int io_uring_setup(uint entries, ref io_uring_params p)
    {
        unsafe
        {
            fixed (io_uring_params* parameters = &p)
                return (int)syscall(SYS_io_uring_setup, entries, (long)parameters, 0, 0, 0, 0);
        }
    }

    /// <summary>
    /// What it took, or -errno. <paramref name="arg"/>: the address of an io_uring_getevents_arg (IORING_ENTER_EXT_ARG), or 0. The error is read only
    /// when there is one, right after the call: with SetLastError, clearing it before and saving it after took a seventh of the time of a ring
    /// that wakes for one request.
    /// </summary>
    public static int io_uring_enter(int fd, uint toSubmit, uint minComplete, uint flags, nint arg, nuint argSize) =>
        (int)SyscallIgnoringErrno(SYS_io_uring_enter, fd, toSubmit, minComplete, flags, arg, (long)argSize) is var result and >= 0 ? result : -Marshal.GetLastSystemError();

    /// <summary>An io_uring_register call whose argument is an array of <paramref name="args"/>.Length entries (none: a null argument).</summary>
    public static int io_uring_register<T>(int fd, uint opcode, Span<T> args) where T : unmanaged
    {
        unsafe
        {
            fixed (T* arg = args)
                return (int)syscall(SYS_io_uring_register, fd, opcode, (long)arg, args.Length, 0, 0);
        }
    }

    /// <summary>An io_uring_register call whose argument is one structure, its size as the count (the *_UPDATE opcodes).</summary>
    public static int io_uring_register_struct<T>(int fd, uint opcode, ref T arg) where T : unmanaged
    {
        unsafe
        {
            fixed (T* pointer = &arg)
                return (int)syscall(SYS_io_uring_register, fd, opcode, (long)pointer, sizeof(T), 0, 0);
        }
    }

    // syscall(2) is variadic; on x86-64 and arm64 Linux, integer arguments travel in the same registers either way.
    [DllImport(Libc, SetLastError = true)]
    private static extern long syscall(long number, long a1, long a2, long a3, long a4, long a5, long a6);

    // The same entry points for the calls whose errno nobody reads (futex, a wake-up written to an eventfd), or only when they fail: without
    // SetLastError the stub does not clear errno before the call nor save it after.
    [DllImport(Libc, EntryPoint = "syscall")]
    private static extern long SyscallIgnoringErrno(long number, long a1, long a2, long a3, long a4, long a5, long a6);

    [DllImport(Libc, EntryPoint = "write")]
    private static extern nint WriteIgnoringErrno(int fd, nint buffer, nuint count);

    /// <summary>Adds 1 to an eventfd's counter (a wake-up); errno is not read.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void SignalEventFd(int fd)
    {
        ulong one = 1;
        unsafe { WriteIgnoringErrno(fd, (nint)(&one), sizeof(ulong)); }
    }

    [DllImport(Libc, SetLastError = true)]
    private static extern nint read(int fd, nint buffer, nuint count);

    /// <summary>Waits in the kernel until an eventfd's counter is not 0, and puts it back to 0; false when it can no longer be read.</summary>
    public static bool AwaitEventFd(int fd)
    {
        ulong count;
        while (true)
        {
            nint got;
            unsafe { got = read(fd, (nint)(&count), sizeof(ulong)); }
            if (got == sizeof(ulong))
                return true;
            if (got >= 0 || Marshal.GetLastPInvokeError() != EINTR)
                return false;
        }
    }

    // ---- errno ----------------------------------------------------------------------------------

    public const int EPERM = 1;
    public const int ENOENT = 2;
    public const int EINTR = 4;
    public const int EIO = 5;
    public const int EBADF = 9;
    public const int EAGAIN = 11;
    public const int ENOMEM = 12;
    public const int EACCES = 13;
    public const int EBUSY = 16;
    public const int ENOTDIR = 20;
    public const int EISDIR = 21;
    public const int EINVAL = 22;
    public const int ENFILE = 23;
    public const int EMFILE = 24;
    public const int ENOSPC = 28;
    public const int EPIPE = 32;
    public const int ENAMETOOLONG = 36;
    public const int ENOSYS = 38;
    public const int ENODATA = 61;
    public const int ETIME = 62;
    public const int EOPNOTSUPP = 95;
    public const int EADDRNOTAVAIL = 99;
    public const int ENONET = 64;
    public const int ENETUNREACH = 101;
    public const int ECONNABORTED = 103;
    public const int ECONNRESET = 104;
    public const int EMSGSIZE = 90;
    public const int ENOTCONN = 107;
    public const int ENOBUFS = 105;
    public const int ETIMEDOUT = 110;
    public const int ECONNREFUSED = 111;
    public const int EHOSTDOWN = 112;
    public const int EHOSTUNREACH = 113;
    public const int EALREADY = 114;
    public const int EDQUOT = 122;
    public const int ECANCELED = 125;

    /// <summary>
    /// The library reports errors as HRESULTs on every platform. Cancellation and end of file keep their
    /// Windows codes (callers test them); any other errno travels in a customer-defined HRESULT (0xA000xxxx).
    /// </summary>
    public static int StatusFromErrno(int errno) => errno switch
    {
        ECANCELED or EINTR => Native.HRESULT_OPERATION_ABORTED, // EINTR: cancelled in a worker of the kernel, which was waiting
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
    public const int O_CLOEXEC = 0x80000;
    public const int O_NONBLOCK = 0x800;
    public const int O_NOATIME = 0x40000; // the same on x64 and arm64

    public static int O_DIRECT => RuntimeInformation.ProcessArchitecture is Architecture.Arm64 ? 0x10000 : 0x4000; // x64 or arm64 (RingEngine.SupportsLinuxArchitecture)

    public const int POSIX_FADV_WILLNEED = 3;
    public const int POSIX_FADV_DONTNEED = 4;
    public const int FALLOC_FL_WRITE_ZEROES = 0x80; // Linux 6.17 (ext4), 7.3 (XFS): written, zeroed extents

    [DllImport(Libc, SetLastError = true)]
    public static extern int open([MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags, int mode);

    [DllImport(Libc, SetLastError = true)]
    public static extern int close(int fd);

    [DllImport(Libc, SetLastError = true)]
    public static extern nint pread(int fd, nint buffer, nuint count, long offset);

    /// <summary><paramref name="iov"/>: the address of <paramref name="count"/> <see cref="IoVec"/>.</summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern nint pwritev2(int fd, nint iov, int count, long offset, int flags);

    [DllImport(Libc, SetLastError = true)]
    private static extern nint pwrite(int fd, nint buffer, nuint count, long offset);

    /// <summary>A write of one buffer: pwrite, or pwritev2 with RWF_DSYNC in <paramref name="flags"/> (the Linux FUA write), whose vector the kernel copies in first.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint PWriteOne(int fd, nint buffer, nuint length, long offset, int flags)
    {
        if (flags == 0)
            return pwrite(fd, buffer, length, offset);
        IoVec vector = new() { iov_base = buffer, iov_len = length };
        unsafe { return pwritev2(fd, (nint)(&vector), 1, offset, flags); }
    }

    [DllImport(Libc, SetLastError = true)]
    public static extern int fallocate(int fd, int mode, long offset, long length);

    [DllImport(Libc, SetLastError = true)]
    public static extern int ftruncate(int fd, long length);

    [DllImport(Libc, SetLastError = true)]
    public static extern int fdatasync(int fd);

    /// <summary>lseek(fd, 0, SEEK_CUR): fails with ESPIPE on a pipe, a FIFO or a socket, where pread has no meaning.</summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern long lseek(int fd, long offset, int whence);

    public const int SEEK_CUR = 1;

    [DllImport(Libc, SetLastError = true)]
    public static extern int fsync(int fd);

    /// <summary><paramref name="iov"/>: the address of <paramref name="count"/> <see cref="IoVec"/>.</summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern nint preadv(int fd, nint iov, int count, long offset);

    [DllImport(Libc)]
    public static extern int posix_fadvise(int fd, long offset, long length, int advice); // returns the error, no errno

    public const int AT_EMPTY_PATH = 0x1000;
    public const uint STATX_DIOALIGN = 0x2000;
    public const uint STATX_TYPE = 0x1;
    public const uint STATX_INO = 0x100;
    public const uint STATX_SIZE = 0x200;

    /// <summary>The length of an open file, or -1 for what is not one (a directory, a pipe, a device).</summary>
    public static long FileLength(int fd)
    {
        const int S_IFMT = 0xF000, S_IFREG = 0x8000;
        statx_t stat = default;
        return statx(fd, "", AT_EMPTY_PATH, STATX_TYPE | STATX_SIZE, ref stat) == 0 && (stat.stx_mode & S_IFMT) == S_IFREG ? (long)stat.stx_size : -1;
    }

    /// <summary>Whether an open descriptor is that of a folder.</summary>
    public static bool IsFolder(int fd)
    {
        const int S_IFMT = 0xF000, S_IFDIR = 0x4000;
        statx_t stat = default;
        return statx(fd, "", AT_EMPTY_PATH, STATX_TYPE, ref stat) == 0 && (stat.stx_mode & S_IFMT) == S_IFDIR;
    }

    [DllImport(Libc, SetLastError = true)]
    public static extern int statx(int dirfd, [MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags, uint mask, ref statx_t buffer);

    public const long OVERLAYFS_SUPER_MAGIC = 0x794c7630;
    public const long TMPFS_MAGIC = 0x01021994;

    [DllImport(Libc)]
    private static extern unsafe int fstatfs(int fd, long* buffer);

    /// <summary>The kind of file system the file is on (the *_MAGIC above), or -1.</summary>
    public static unsafe long FileSystemOf(int fd)
    {
        long* buffer = stackalloc long[32]; // struct statfs: 120 bytes, of which the first word tells
        return fstatfs(fd, buffer) == 0 ? buffer[0] : -1;
    }

    private const int F_GETFL = 3;
    private const int F_SETFL = 4;
    private const int F_DUPFD_CLOEXEC = 1030;

    [DllImport(Libc)]
    private static extern int fcntl(int fd, int command, nint argument);

    /// <summary>Another descriptor of the same open file, or -1: one that a program started meanwhile does not inherit, as it does that of dup, and keeps the file open with.</summary>
    public static int Duplicate(int fd) => FcntlOrError(fd, F_DUPFD_CLOEXEC, 0);

    [DllImport(Libc, EntryPoint = "fcntl", SetLastError = true)]
    private static extern int FcntlOrError(int fd, int command, nint argument);

    /// <summary>The flags of the open file (O_NONBLOCK), or -1.</summary>
    public static int GetFlags(int fd) => fcntl(fd, F_GETFL, 0);

    /// <summary>Changes them; the last error is left alone.</summary>
    public static void SetFlags(int fd, int flags) => _ = fcntl(fd, F_SETFL, flags);

    [DllImport(Libc, SetLastError = true)]
    private static extern unsafe nint preadv2(int fd, IoVec* vectors, int count, long offset, int flags);

    /// <summary>
    /// Reads what the system's cache holds from there on, and waits for no disk: the bytes read (0 at the end of the file),
    /// or -1 when nothing of it is there, or when the file system cannot say.
    /// </summary>
    public static unsafe nint ReadCached(int fd, nint address, nint length, long offset)
    {
        IoVec vector = new() { iov_base = address, iov_len = (nuint)length };
        return preadv2(fd, &vector, 1, offset, RWF_NOWAIT);
    }

    // ---- sockets --------------------------------------------------------------------------------

    public const int SOCK_STREAM = 1;
    public const int SOCK_CLOEXEC = 0x80000;
    public const int SOL_SOCKET = 1;
    public const int SO_LINGER = 13;
    public const int IPPROTO_IP = 0;
    public const int IP_PKTINFO = 8, IP_TOS = 1;
    public const int IPPROTO_IPV6 = 41;
    public const int IPV6_PKTINFO = 50, IPV6_TCLASS = 67;
    public const int SOL_UDP = 17;
    public const int UDP_SEGMENT = 103;
    public const int IPPROTO_TCP = 6;
    public const int TCP_NODELAY = 1;
    public const int TCP_INFO = 11;
    public const int MSG_TRUNC = 0x20;
    public const int MSG_DONTWAIT = 0x40;
    public const nuint SIOCOUTQ = 0x5411;
    public const int MSG_MORE = 0x8000;
    public const int MSG_NOSIGNAL = 0x4000;
    public const int SHUT_WR = 1;
    public const int SHUT_RDWR = 2;

    [DllImport(Libc, SetLastError = true)]
    public static extern int socket(int family, int type, int protocol);

    [DllImport(Libc, SetLastError = true)]
    public static extern nint send(int fd, nint buffer, nuint length, int flags);

    /// <summary><paramref name="message"/>: the address of a <see cref="MsgHdr"/>.</summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern nint sendmsg(int fd, nint message, int flags);

    [DllImport(Libc, SetLastError = true)]
    public static extern int accept4(int fd, nint address, nint length, int flags);

    /// <summary>
    /// The pages of a file to a socket, without a copy. <paramref name="offset"/>: the address of the position, moved on. It
    /// waits for room when the socket blocks: no flag of its own says otherwise.
    /// </summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern nint sendfile(int socket, int file, nint offset, nuint count);

    [DllImport(Libc, SetLastError = true)]
    public static extern int shutdown(int fd, int how);

    public const short POLLNVAL = 0x20;
    public const short POLLRDHUP = 0x2000;

    /// <summary>How many of the descriptors have something to say, in <see cref="PollFd.revents"/>. Waits for none with a <paramref name="timeout"/> of 0.</summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern unsafe int poll(PollFd* descriptors, nuint count, int timeout);

    [DllImport(Libc, SetLastError = true)]
    public static extern int getsockopt(int fd, int level, int name, nint value, nint length);

    [DllImport(Libc, SetLastError = true)]
    public static extern int setsockopt(int fd, int level, int name, nint value, int length);

    [DllImport(Libc, SetLastError = true)]
    public static extern int getsockname(int fd, nint address, nint length);

    [DllImport(Libc, SetLastError = true)]
    public static extern nint recv(int fd, nint buffer, nuint length, int flags);

    [DllImport(Libc, SetLastError = true)]
    public static extern int ioctl(int fd, nuint request, nint argument);

    [DllImport(Libc, SetLastError = true)]
    public static extern int getpeername(int fd, nint address, nint length);

    // ---- eventfd, mmap ----------------------------------------------------------------------------

    public const int EFD_CLOEXEC = 0x80000;

    [DllImport(Libc, SetLastError = true)]
    public static extern int eventfd(uint initval, int flags);

    public const int PROT_READ = 1;
    public const int PROT_WRITE = 2;
    public const int MAP_SHARED = 1;
    public const int MAP_PRIVATE = 2;
    public const int MAP_ANONYMOUS = 0x20;
    public const int MAP_POPULATE = 0x8000;

    /// <summary>The mapped address, or <see cref="MAP_FAILED"/>.</summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern nint mmap(nint address, nuint length, int prot, int flags, int fd, long offset);

    public const nint MAP_FAILED = -1;

    [DllImport(Libc, SetLastError = true)]
    public static extern int munmap(nint address, nuint length);

    public const int MADV_HUGEPAGE = 14;

    [DllImport(Libc, SetLastError = true)]
    public static extern int madvise(nint address, nuint length, int advice);

    public const int RLIMIT_FSIZE = 1;
    public const int RLIMIT_NOFILE = 7;
    public const int RLIMIT_MEMLOCK = 8;

    [DllImport(Libc, SetLastError = true)]
    public static extern int getrlimit(int resource, out RLimit limit);

    // ---- threads ----------------------------------------------------------------------------------

    /// <summary>The calling thread's id. The system call itself: the C library has a function for it since glibc 2.30 only (RHEL 8 has 2.28).</summary>
    public static int gettid() =>
        (int)syscall(RuntimeInformation.ProcessArchitecture == Architecture.Arm64 ? 178 : 186, 0, 0, 0, 0, 0, 0);

    [DllImport(Libc, SetLastError = true, EntryPoint = "open")]
    private static extern unsafe int OpenUtf8(byte* path, int flags, int mode);

    [DllImport(Libc, SetLastError = true, EntryPoint = "read")]
    private static extern unsafe nint ReadInto(int fd, byte* buffer, nuint count);

    /// <summary>
    /// The time thread <paramref name="tid"/> of this process has spent runnable but not running, in nanoseconds (the
    /// second field of /proc/self/task/tid/schedstat: waiting for a processor, the cgroup's CPU quota included), or -1.
    /// A wait is counted once it has ended (<see cref="IsRunnable"/>). Any thread; three system calls, no allocation.
    /// </summary>
    public static long RunDelayNanoseconds(int tid) => RunDelayNanoseconds(tid, out _, out _);

    /// <summary>
    /// <see cref="RunDelayNanoseconds(int)"/>, with <paramref name="ran"/>, the time the thread has run (the first field, in
    /// nanoseconds), and <paramref name="slices"/>, the times it got a processor (the third: each ends one of those
    /// waits). -1 when unknown.
    /// </summary>
    public static long RunDelayNanoseconds(int tid, out long ran, out long slices)
    {
        Span<byte> text = stackalloc byte[96];
        return ParseRunDelay(text[..ReadOfThread(tid, "/schedstat\0"u8, text)], out ran, out slices);
    }

    /// <summary>The same, of the thread that opened <paramref name="schedstat"/> (<see cref="OpenSchedstat"/>): one system call, and not three.</summary>
    public static unsafe long RunDelayNanosecondsOf(int schedstat, out long ran, out long slices)
    {
        byte* text = stackalloc byte[96];
        return ParseRunDelay(new ReadOnlySpan<byte>(text, (int)Math.Max(0, pread(schedstat, (nint)text, 96, 0))), out ran, out slices);
    }

    /// <summary>The counters of the calling thread, to be read again and again; negative when there are none.</summary>
    public static int OpenSchedstat() => open("/proc/thread-self/schedstat", O_RDONLY | O_CLOEXEC, 0);

    private static long ParseRunDelay(ReadOnlySpan<byte> fields, out long ran, out long slices)
    {
        ran = slices = -1;
        if (!System.Buffers.Text.Utf8Parser.TryParse(fields, out long run, out int parsed) || fields.Length <= parsed + 1)
            return -1;
        fields = fields[(parsed + 1)..];
        if (!System.Buffers.Text.Utf8Parser.TryParse(fields, out long waited, out parsed))
            return -1;
        ran = run;
        if (fields.Length > parsed + 1 && System.Buffers.Text.Utf8Parser.TryParse(fields[(parsed + 1)..], out long count, out _))
            slices = count;
        return waited;
    }

    /// <summary>
    /// Whether thread <paramref name="tid"/> of this process runs or waits for a processor now, rather than for something
    /// else (the state of /proc/self/task/tid/stat). Any thread; three system calls, no allocation.
    /// </summary>
    public static bool IsRunnable(int tid)
    {
        Span<byte> text = stackalloc byte[64]; // "tid (name) S": a name has 15 characters at most
        ReadOnlySpan<byte> fields = text[..ReadOfThread(tid, "/stat\0"u8, text)];
        int name = fields.LastIndexOf((byte)')');
        return name >= 0 && fields.Length > name + 2 && fields[name + 2] == (byte)'R';
    }

    /// <summary>Reads the start of /proc/self/task/tid<paramref name="file"/>. Returns the bytes read, 0 on failure.</summary>
    private static unsafe int ReadOfThread(int tid, ReadOnlySpan<byte> file, Span<byte> text)
    {
        Span<byte> path = stackalloc byte[48];
        "/proc/self/task/"u8.CopyTo(path);
        int length = 16;
        if (!tid.TryFormat(path[length..], out int digits, provider: System.Globalization.CultureInfo.InvariantCulture))
            return 0;
        file.CopyTo(path[(length + digits)..]);
        int fd;
        fixed (byte* p = path)
            fd = OpenUtf8(p, O_RDONLY | O_CLOEXEC, 0);
        if (fd < 0)
            return 0;
        nint read;
        fixed (byte* t = text)
            read = ReadInto(fd, t, (nuint)text.Length);
        close(fd);
        return Math.Max(0, (int)read);
    }

    public const int PRIO_PROCESS = 0;

    /// <summary>On Linux a "process" priority given a thread id applies to that thread only (nice is per task).</summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern int setpriority(int which, uint who, int prio);

    /// <summary>The nice value of a thread (PRIO_PROCESS and a thread id); -1 with an errno on failure, -1 also a valid value.</summary>
    [DllImport(Libc, SetLastError = true)]
    public static extern int getpriority(int which, uint who);

    private const int SCHED_OTHER = 0;
    private static long SYS_sched_getscheduler => RuntimeInformation.ProcessArchitecture is Architecture.Arm64 ? 120 : 145; // x64 or arm64
    private static long SYS_sched_setattr => RuntimeInformation.ProcessArchitecture is Architecture.Arm64 ? 274 : 314; // x64 or arm64

    [StructLayout(LayoutKind.Sequential)]
    private struct SchedAttr // SCHED_ATTR_SIZE_VER0
    {
        public uint Size;
        public uint Policy;     // SCHED_OTHER
        public ulong Flags;
        public int Nice;
        public uint Priority;
        public ulong Runtime;   // SCHED_OTHER: the slice the thread asks for
        public ulong Deadline;
        public ulong Period;
    }

    /// <summary>
    /// Thread <paramref name="tid"/> keeps the normal policy with nice value <paramref name="nice"/>, and asks the
    /// scheduler for slices of <paramref name="nanoseconds"/> (0.1 to 100 ms). No privilege is needed, as long as the nice
    /// value does not go down. Returns 0, or -errno. A thread that its operator put under another policy (<c>chrt -b</c>)
    /// is left as it is: this call would take it out of it.
    /// </summary>
    public static int SetFairSlice(int tid, long nanoseconds, int nice)
    {
        if (syscall(SYS_sched_getscheduler, tid, 0, 0, 0, 0, 0) != SCHED_OTHER)
            return -EPERM;
        SchedAttr attr = new() { Size = 48, Nice = nice, Runtime = (ulong)nanoseconds };
        unsafe
        {
            return syscall(SYS_sched_setattr, tid, (long)&attr, 0, 0, 0, 0) == 0 ? 0 : -Marshal.GetLastPInvokeError();
        }
    }

    // ---- The processors of a thread ------------------------------------------------------------------

    /// <summary>The processor the calling thread runs on: some nanoseconds, without a system call where the C library or the kernel's page can tell.</summary>
    [DllImport(Libc), SuppressGCTransition]
    public static extern int sched_getcpu();

    /// <summary>Lets another thread that waits for this processor have it (sched_yield); returns at once when none does.</summary>
    public static void Yield() => _ = sched_yield();

    [DllImport(Libc)]
    private static extern int sched_yield();

    private static long SYS_sched_getaffinity => RuntimeInformation.ProcessArchitecture is Architecture.Arm64 ? 123 : 204; // x64 or arm64
    private static long SYS_sched_setaffinity => RuntimeInformation.ProcessArchitecture is Architecture.Arm64 ? 122 : 203;

    /// <summary>The processors thread <paramref name="tid"/> may use, one bit each. Returns how many words the kernel wrote, or -errno.</summary>
    public static unsafe int GetAffinity(int tid, ulong* mask, int words) =>
        syscall(SYS_sched_getaffinity, tid, words * sizeof(ulong), (long)mask, 0, 0, 0) is var bytes and >= 0 ? (int)bytes / sizeof(ulong) : -Marshal.GetLastPInvokeError();

    /// <summary>
    /// Thread <paramref name="tid"/> may use these processors, those of its cgroup among them; it leaves the one it is on at
    /// once if that is none of them. Returns 0, or -errno.
    /// </summary>
    public static unsafe int SetAffinity(int tid, ulong* mask, int words) =>
        syscall(SYS_sched_setaffinity, tid, words * sizeof(ulong), (long)mask, 0, 0, 0) == 0 ? 0 : -Marshal.GetLastPInvokeError();

    // ---- futex ------------------------------------------------------------------------------------

    private static long SYS_futex => RuntimeInformation.ProcessArchitecture is Architecture.Arm64 ? 98 : 202; // x64 or arm64
    private const int FUTEX_WAIT_PRIVATE = 128 | 0;
    private const int FUTEX_WAKE_PRIVATE = 128 | 1;

    /// <summary>Sleeps while the int at <paramref name="address"/> equals <paramref name="expected"/> (or until the timeout, in nanoseconds; negative = none).</summary>
    public static void FutexWait(nint address, int expected, long timeoutNanoseconds = -1)
    {
        kernel_timespec timeout = new() { tv_sec = timeoutNanoseconds / 1_000_000_000, tv_nsec = timeoutNanoseconds % 1_000_000_000 };
        unsafe { SyscallIgnoringErrno(SYS_futex, address, FUTEX_WAIT_PRIVATE, expected, timeoutNanoseconds < 0 ? 0 : (long)&timeout, 0, 0); }
    }

    public static void FutexWake(nint address, int count) => SyscallIgnoringErrno(SYS_futex, address, FUTEX_WAKE_PRIVATE, count, 0, 0, 0);

    [DllImport(Libc)]
    public static extern int clock_gettime(int clock, out kernel_timespec time);

    /// <summary>The CPU-time clock of any thread of this process (MAKE_THREAD_CPUCLOCK(tid, CPUCLOCK_SCHED)).</summary>
    public static int ThreadCpuClock(int tid) => (~tid << 3) | 4 | 2;

    public static long ClockNanoseconds(int clock) =>
        clock_gettime(clock, out kernel_timespec t) == 0 ? t.tv_sec * 1_000_000_000 + t.tv_nsec : 0;

    public static string ErrorMessage(int errno) => $"{Marshal.GetPInvokeErrorMessage(errno)} (errno {errno})";
}
