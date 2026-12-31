using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings.Interop;

/// <summary>
/// The blocking calls of the worker threads (<see cref="ThreadEngine"/>) and of the rings' direct calls, on Linux and on
/// macOS: one place says which of the two has what. The system is a constant for the JIT, which keeps one of the branches:
/// on Linux the code is that of the call itself.
/// </summary>
/// <remarks>Results are those of the system calls: -1 on failure, the error in Marshal.GetLastPInvokeError, in the numbers of the system.</remarks>
internal static class Posix
{
    public const int EINTR = Linux.EINTR; // the same everywhere, as every errno up to 34 but EAGAIN
    public const int EINVAL = Linux.EINVAL;

    public static int EAGAIN => OperatingSystem.IsMacOS() ? MacOS.EAGAIN : Linux.EAGAIN;

    public static int EALREADY => OperatingSystem.IsMacOS() ? MacOS.EALREADY : Linux.EALREADY;

    public static int ECANCELED => OperatingSystem.IsMacOS() ? MacOS.ECANCELED : Linux.ECANCELED;

    public static int ENAMETOOLONG => OperatingSystem.IsMacOS() ? MacOS.ENAMETOOLONG : Linux.ENAMETOOLONG;

    public static int EDQUOT => OperatingSystem.IsMacOS() ? MacOS.EDQUOT : Linux.EDQUOT;

    /// <summary><see cref="Linux.StatusFromErrno"/>, for an errno of the system the process runs on.</summary>
    public static int StatusFromErrno(int errno) =>
        Linux.StatusFromErrno(OperatingSystem.IsMacOS() && errno == MacOS.ECANCELED ? Linux.ECANCELED : errno);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint Read(int fd, nint buffer, nuint length, long offset) => Linux.pread(fd, buffer, length, offset);

    /// <summary><paramref name="iov"/>: the address of <paramref name="count"/> <see cref="IoVec"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint ReadVectors(int fd, nint iov, int count, long offset) => Linux.preadv(fd, iov, count, offset);

    /// <summary>
    /// A write of one buffer. <paramref name="durable"/>: it has reached stable storage when the call returns. Linux: RWF_DSYNC.
    /// macOS has no such write: the file is flushed after it (<see cref="MacOS.FullSync"/>), with all that was written to it before.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint Write(int fd, nint buffer, nuint length, long offset, bool durable)
    {
        if (!OperatingSystem.IsMacOS())
            return Linux.PWriteOne(fd, buffer, length, offset, durable ? (int)Linux.RWF_DSYNC : 0);
        return Flushed(fd, Linux.PWriteOne(fd, buffer, length, offset, 0), durable);
    }

    /// <summary>The same from <paramref name="count"/> <see cref="IoVec"/> at <paramref name="iov"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static nint WriteVectors(int fd, nint iov, int count, long offset, bool durable)
    {
        if (!OperatingSystem.IsMacOS())
            return Linux.pwritev2(fd, iov, count, offset, durable ? (int)Linux.RWF_DSYNC : 0);
        return Flushed(fd, MacOS.pwritev(fd, iov, count, offset), durable);
    }

    private static nint Flushed(int fd, nint written, bool durable) =>
        durable && written >= 0 && MacOS.FullSync(fd) != 0 ? -1 : written;

    /// <summary>
    /// Makes what was written to the file durable: with <paramref name="everything"/>, all its metadata too; otherwise what it
    /// takes to read the data back. macOS knows only the first.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int Flush(int fd, bool everything)
    {
        if (OperatingSystem.IsMacOS())
            return MacOS.FullSync(fd);
        return everything ? Linux.fsync(fd) : Linux.fdatasync(fd);
    }

    /// <summary>Sleeps while the int at <paramref name="address"/> equals <paramref name="expected"/> (or until the timeout, in nanoseconds; negative = none).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void FutexWait(nint address, int expected, long timeoutNanoseconds = -1)
    {
        if (OperatingSystem.IsMacOS())
            MacOS.Wait(address, expected, timeoutNanoseconds);
        else
            Linux.FutexWait(address, expected, timeoutNanoseconds);
    }

    /// <summary>Wakes up to <paramref name="count"/> of the threads that wait there; macOS may wake more, which look and sleep again.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void FutexWake(nint address, int count)
    {
        if (OperatingSystem.IsMacOS())
            MacOS.Wake(address, count);
        else
            Linux.FutexWake(address, count);
    }
}
