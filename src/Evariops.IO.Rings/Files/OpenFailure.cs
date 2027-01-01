using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings;

/// <summary>
/// What <see cref="RingFile.Open"/> throws when the system refuses a file: the exceptions of .NET's own <see cref="File.OpenHandle"/>, for the same reasons,
/// on every system. Code that catches a file that is missing, or one that it may not read, is right wherever it runs, and whichever of the two opens it.
/// </summary>
internal static class OpenFailure
{
    /// <summary>What a system of POSIX refused.</summary>
    public static Exception OfErrno(string path, int errno)
    {
        string reason = $"Cannot open '{path}': {Linux.ErrorMessage(errno)}";
        int status = Posix.StatusFromErrno(errno);
        return errno switch
        {
            Linux.ENOTDIR => new DirectoryNotFoundException(reason),
            Linux.ENOENT when IsWithoutFolder(path) => new DirectoryNotFoundException(reason),
            Linux.ENOENT => new FileNotFoundException(reason, path),
            Linux.EACCES or Linux.EPERM or Linux.EBADF or Linux.EISDIR => Refused(reason, status),
            _ when errno == Posix.ENAMETOOLONG => new PathTooLongException(reason),
            _ => new IOException(reason, status),
        };
    }

    /// <summary>A folder opens, for who reads what is in it: it is no file.</summary>
    public static Exception OfFolder(string path) => OfErrno(path, Linux.EISDIR);

    /// <summary>What Windows refused.</summary>
    public static Exception OfWin32(string path, int error)
    {
        const int FileNotFound = 2, PathNotFound = 3, AccessDenied = 5, InvalidDrive = 15, NameTooLong = 206;
        string reason = $"Cannot open '{path}': {Marshal.GetPInvokeErrorMessage(error)}";
        int status = unchecked((int)0x80070000) | error;
        return error switch
        {
            FileNotFound => new FileNotFoundException(reason, path),
            PathNotFound or InvalidDrive => new DirectoryNotFoundException(reason),
            AccessDenied => Refused(reason, status),
            NameTooLong => new PathTooLongException(reason),
            _ => new IOException(reason, status),
        };
    }

    /// <summary>Its file system knows no transfers that bypass the cache (O_DIRECT).</summary>
    public static Exception OfUnbuffered(string path) =>
        new IOException($"Cannot open '{path}': its file system reads and writes through the system's cache only. Open the file with buffered: true.", Posix.StatusFromErrno(Linux.EINVAL));

    /// <summary>Its disk bypasses the cache by larger blocks than the memory of this library is aligned on: each operation was refused, for an invalid argument.</summary>
    public static Exception OfAlignment(string path, int alignment) =>
        new IOException($"Cannot open '{path}': without the system's cache, its disk reads and writes blocks of {alignment.ToString("N0", System.Globalization.CultureInfo.InvariantCulture)} bytes, and 4,096 are the most here. Open the file with buffered: true.", Posix.StatusFromErrno(Linux.EINVAL));

    private static UnauthorizedAccessException Refused(string reason, int status) => new(reason, new IOException(reason, status));

    private static bool IsWithoutFolder(string path) => Path.GetDirectoryName(path) is { Length: > 0 } folder && !Directory.Exists(folder);
}
