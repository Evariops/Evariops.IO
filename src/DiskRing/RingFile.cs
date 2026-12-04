using System.Buffers;
using System.Buffers.Binary;
using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using DiskRing.Interop;
using Microsoft.Win32.SafeHandles;
using static DiskRing.Interop.Native;

namespace DiskRing;

/// <summary>How <see cref="RingFile.Open"/> opens a file.</summary>
[Flags]
public enum RingFileOptions
{
    /// <summary>The OS file cache is used, writes are not write-through.</summary>
    None = 0,

    /// <summary>Bypass the OS file cache (FILE_FLAG_NO_BUFFERING). Offsets, lengths and caller memory must be sector-aligned.</summary>
    Unbuffered = 1,

    /// <summary>Every write goes through the device cache (FILE_FLAG_WRITE_THROUGH / FUA).</summary>
    WriteThrough = 2,

    /// <summary>Cache-manager hint for buffered sequential access.</summary>
    SequentialScan = 4,

    /// <summary>Cache-manager hint for buffered random access.</summary>
    RandomAccess = 8,
}

/// <summary>What <see cref="RingFile.FlushAsync"/> persists.</summary>
public enum FlushMode
{
    /// <summary>Data and metadata, like FlushFileBuffers.</summary>
    Full = 0,

    /// <summary>Data only.</summary>
    Data = 1,

    /// <summary>Data and the minimal metadata needed to read it back.</summary>
    MinimalMetadata = 2,

    /// <summary>Writes the file system's dirty data without waiting for the device cache.</summary>
    NoSync = 3,
}

/// <summary>
/// A file driven by a <see cref="RingPool"/>. Every data operation is asynchronous and allocation-free in
/// steady state. Called from a ring thread (see <see cref="RingPool.Run{T}(Func{ValueTask{T}})"/>), an
/// operation is built directly into that ring and its awaiter resumes inline on completion; called from
/// any other thread, it is handed to a ring and resumes on the thread pool.
/// </summary>
/// <remarks>Opening and length changes are synchronous metadata calls, like <see cref="File.OpenHandle"/>.</remarks>
public sealed class RingFile : IDisposable
{
    internal readonly IORING_HANDLE_REF Ref;
    internal readonly long AlignmentMask;
    private readonly RingPool? _pool;

    // Windows: one file object per ring (ReOpenFile), opened lazily by the ring itself. Writes issued through a single
    // file object from several threads serialize in the kernel (measured: 235K vs 338K random 4K writes on
    // 8 rings). Reads do not serialize, but every ring then counts its references on the same object: worth an
    // open per ring on a file that stays, not on one that is read once (an open per ring and per file made a
    // 64 KiB file cost up to 31 % more than with .NET). So a file opened for reading keeps one handle
    // for its first operations, and each ring opens its own after that. When the share mode forbids reopening,
    // every ring uses the main handle.
    private readonly uint _access;
    private readonly uint _share;
    private readonly uint _flags;
    private readonly bool _readOnly;
    private int _operationsBeforeOwnHandles; // counted without care for other rings, and only until the rings have their handles

    /// <summary>Operations a file opened for reading sees through its main handle before each ring opens its own.</summary>
    private const int OwnHandlesAfter = 256;
    private IORING_HANDLE_REF[]? _ringRefs;
    private SafeFileHandle?[]? _ringHandles;

    // Synchronous file objects, per ring and per write-through flavor, for operations a ring runs alone
    // (RingThread.TryDirect). Opened lazily by the ring; a slot holds 0 (not tried), a handle, or -1 (refused).
    private nint[]? _directHandles;
    private SafeFileHandle?[]? _directSafeHandles;

    // Flushes shared between the rings, one group per flush mode (RingThread.TryShareFlush)
    private FlushGroup?[]? _flushGroups;

    internal FlushGroup FlushGroupFor(int mode)
    {
        FlushGroup?[] groups = _flushGroups ?? Interlocked.CompareExchange(ref _flushGroups, new FlushGroup?[4], null) ?? _flushGroups!;
        return groups[mode & 3] ?? Interlocked.CompareExchange(ref groups[mode & 3], new FlushGroup(), null) ?? groups[mode & 3]!;
    }

    internal RingFile(SafeFileHandle handle, string path, bool unbuffered, RingPool? pool, uint access = 0, uint share = 0, uint flags = 0)
    {
        Handle = handle;
        Path = path;
        Unbuffered = unbuffered;
        Alignment = !unbuffered ? 1 : OperatingSystem.IsLinux() ? QueryDirectIoAlignment(handle) : QuerySectorSize(handle);
        AlignmentMask = Alignment - 1;
        Ref = new IORING_HANDLE_REF { Kind = IORING_REF_RAW, Handle = handle.DangerousGetHandle() };
        _pool = pool;
        _access = access;
        _share = share;
        _flags = flags;
        _readOnly = OperatingSystem.IsLinux() ? access == (uint)FileAccess.Read : (access & GENERIC_WRITE) == 0;
    }

    /// <summary>The handle a ring uses for this file: its own file object when possible (ring thread only).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal IORING_HANDLE_REF RefFor(RingThread ring)
    {
        IORING_HANDLE_REF[]? refs = _ringRefs;
        if (refs is not null && ring.Index < refs.Length && refs[ring.Index].Handle != 0)
            return refs[ring.Index];
        return OpenRingHandle(ring);
    }

    private IORING_HANDLE_REF OpenRingHandle(RingThread ring)
    {
        if (_access == 0 || ring.Pool != Pool)
            return Ref;
        if (_readOnly && _operationsBeforeOwnHandles < OwnHandlesAfter)
        {
            _operationsBeforeOwnHandles++; // a file that is read and closed never pays the opens
            return Ref;
        }

        IORING_HANDLE_REF[] refs = _ringRefs ?? InitRingRefs(ring.Pool.RingCount);
        if (OperatingSystem.IsLinux())
        {
            // One descriptor shared by every ring did as well as a descriptor per ring (256 readers 991K vs 862K
            // reads/s, 256 writers 933K vs 908K), without an open per ring and file.
            refs[ring.Index] = Ref;
            return Ref;
        }

        IORING_HANDLE_REF opened = ReopenFor(ring, refs);
        ring.ExcludeFromInline(); // the open is not the time of the continuation that issued the operation
        return opened;
    }

    /// <summary>Windows: the ring's own file object for this file.</summary>
    private IORING_HANDLE_REF ReopenFor(RingThread ring, IORING_HANDLE_REF[] refs)
    {
        SafeFileHandle reopened = ReOpenFile(Handle, _access, _share, _flags & 0xFFFF0000); // FILE_FLAG_* only: attributes are rejected
        if (reopened.IsInvalid)
        {
            reopened.Dispose();
            refs[ring.Index] = Ref; // sharing mode does not allow it: share the main handle
            return Ref;
        }

        _ringHandles![ring.Index] = reopened;
        refs[ring.Index] = new IORING_HANDLE_REF { Kind = IORING_REF_RAW, Handle = reopened.DangerousGetHandle() };
        return refs[ring.Index];
    }

    /// <summary>The synchronous handle of a ring for this file, or 0 when it cannot have one (ring thread only).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal nint DirectHandleFor(RingThread ring, bool writeThrough)
    {
        if (OperatingSystem.IsLinux())
            return RefFor(ring).Handle; // positional calls on any descriptor; write-through is a per-call flag (RWF_DSYNC)
        if (_readOnly)
            RefFor(ring); // a direct call counts too towards the ring's own handle: opened at a known point, not at the first operation that is not direct, whenever that is
        nint[]? handles = _directHandles;
        int slot = ring.Index * 2 + (writeThrough ? 1 : 0);
        nint handle = handles is not null && slot < handles.Length ? handles[slot] : 0;
        if (handle == 0)
        {
            // A direct call saves about 15 µs per operation; the file object it needs costs an open (hundreds of µs
            // behind a file-system filter). Not for a file that sees a few operations: until then, the I/O ring.
            // (A count kept without care for other rings: approximate is enough.)
            if (++_directWanted < DirectHandleAfter)
                return 0;
            handle = OpenDirectHandle(ring, slot, writeThrough);
        }

        return handle > 0 ? handle : 0;
    }

    private const int DirectHandleAfter = 32;
    private int _directWanted; // operations of this file that could have been direct calls, before it has the handle for them

    private nint OpenDirectHandle(RingThread ring, int slot, bool writeThrough)
    {
        if (_access == 0 || ring.Pool != Pool)
            return -1;
        // Each ring fills its own slots; the tables are created once, by whichever ring comes first (CAS).
        // The safe handles first: whoever sees the raw table sees them.
        int count = ring.Pool.RingCount * 2;
        SafeFileHandle?[] safeHandles = Volatile.Read(ref _directSafeHandles) ?? Interlocked.CompareExchange(ref _directSafeHandles, new SafeFileHandle?[count], null) ?? _directSafeHandles!;
        nint[] handles = Volatile.Read(ref _directHandles) ?? Interlocked.CompareExchange(ref _directHandles, new nint[count], null) ?? _directHandles!;

        uint flags = (_flags & 0xFFFF0000 & ~FILE_FLAG_OVERLAPPED) | (writeThrough ? FILE_FLAG_WRITE_THROUGH : 0);
        SafeFileHandle reopened = ReOpenFile(Handle, _access, _share, flags);
        ring.ExcludeFromInline(); // the open is not the time of the continuation that issued the operation
        if (reopened.IsInvalid)
        {
            reopened.Dispose();
            return handles[slot] = -1; // the share mode does not allow another file object
        }

        safeHandles[slot] = reopened;
        return handles[slot] = reopened.DangerousGetHandle();
    }

    private IORING_HANDLE_REF[] InitRingRefs(int count)
    {
        // Created once, by whichever ring comes first (CAS); the handles first: whoever sees the refs sees them.
        if (Volatile.Read(ref _ringHandles) is null)
            Interlocked.CompareExchange(ref _ringHandles, new SafeFileHandle?[count], null);
        return Volatile.Read(ref _ringRefs) ?? Interlocked.CompareExchange(ref _ringRefs, new IORING_HANDLE_REF[count], null) ?? _ringRefs!;
    }

    /// <summary>The file's handle (or descriptor on Linux).</summary>
    public SafeFileHandle Handle { get; }

    /// <summary>The path the file was opened with.</summary>
    public string Path { get; }

    /// <summary>Whether the OS file cache is bypassed: offsets, lengths and caller memory must then be aligned on <see cref="Alignment"/>.</summary>
    public bool Unbuffered { get; }

    /// <summary>Required alignment, in bytes, of offsets, lengths and caller memory (1 when the file is buffered).</summary>
    public int Alignment { get; }

    /// <summary>The pool that runs this file's operations.</summary>
    public RingPool Pool => _pool ?? RingPool.Shared;

    /// <summary>The file's length, in bytes.</summary>
    public long Length => RandomAccess.GetLength(Handle);

    /// <summary>Sets the file's length (synchronous: it changes metadata, it does no I/O through the ring).</summary>
    public void SetLength(long length) => RandomAccess.SetLength(Handle, length);

    /// <summary>Opens a file for ring I/O: always overlapped, never bound to the thread pool.</summary>
    /// <param name="path">File path.</param>
    /// <param name="mode">How to open or create it (Append is not supported: ring I/O is positional).</param>
    /// <param name="access">Read, write or both.</param>
    /// <param name="share">
    /// What other handles may do. Default: <see cref="FileShare.Read"/> for a file opened for reading,
    /// <see cref="FileShare.ReadWrite"/> for a file opened for writing. A ring can only have its own file
    /// object when the share mode allows the file's own access, and writes through one file object serialize
    /// in the kernel (measured with 256 writers: 484K writes/s with ReadWrite, 237K with Read).
    /// Linux has no share modes: ignored there (every ring uses the descriptor of the file: measured as fast as one per ring).
    /// </param>
    /// <param name="options">Unbuffered (default; O_DIRECT on Linux), write-through (O_DSYNC) and cache hints.</param>
    /// <param name="pool">The executor serving this file (default: <see cref="RingPool.Shared"/>).</param>
    public static RingFile Open(string path, FileMode mode = FileMode.Open, FileAccess access = FileAccess.Read,
        FileShare? share = null, RingFileOptions options = RingFileOptions.Unbuffered, RingPool? pool = null)
    {
        FileShare sharing = share ?? (access.HasFlag(FileAccess.Write) ? FileShare.ReadWrite : FileShare.Read);
        ArgumentException.ThrowIfNullOrEmpty(path);
        if (mode is < FileMode.CreateNew or > FileMode.Truncate)
            throw new ArgumentOutOfRangeException(nameof(mode), mode, "Append is not supported: ring I/O is positional.");

        string fullPath = System.IO.Path.GetFullPath(path);
        if (OperatingSystem.IsLinux())
            return OpenLinux(fullPath, mode, access, options, pool);
        uint desired = (access.HasFlag(FileAccess.Read) ? GENERIC_READ : 0) | (access.HasFlag(FileAccess.Write) ? GENERIC_WRITE : 0);
        uint flags = FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OVERLAPPED; // a synchronous handle serializes the ring
        if (options.HasFlag(RingFileOptions.Unbuffered)) flags |= FILE_FLAG_NO_BUFFERING;
        if (options.HasFlag(RingFileOptions.WriteThrough)) flags |= FILE_FLAG_WRITE_THROUGH;
        if (options.HasFlag(RingFileOptions.SequentialScan)) flags |= FILE_FLAG_SEQUENTIAL_SCAN;
        if (options.HasFlag(RingFileOptions.RandomAccess)) flags |= FILE_FLAG_RANDOM_ACCESS;

        // FileMode values 1..5 are exactly the Win32 creation dispositions.
        SafeFileHandle handle = CreateFileW(fullPath, desired, (uint)sharing, 0, (uint)mode, flags, 0);
        if (handle.IsInvalid)
        {
            int error = Marshal.GetLastPInvokeError();
            handle.Dispose();
            throw new IOException($"Cannot open '{fullPath}': {Marshal.GetPInvokeErrorMessage(error)}", new Win32Exception(error));
        }

        return new RingFile(handle, fullPath, options.HasFlag(RingFileOptions.Unbuffered), pool, desired, (uint)sharing, flags);
    }

    /// <summary>
    /// Linux: open(2). Unbuffered is O_DIRECT, WriteThrough is O_DSYNC, the cache hints become posix_fadvise.
    /// There are no share modes: <see cref="FileShare"/> is ignored, as by most Linux programs.
    /// </summary>
    private static RingFile OpenLinux(string path, FileMode mode, FileAccess access, RingFileOptions options, RingPool? pool)
    {
        int flags = Linux.O_CLOEXEC | access switch
        {
            FileAccess.Read => Linux.O_RDONLY,
            FileAccess.Write => Linux.O_WRONLY,
            _ => Linux.O_RDWR,
        } | mode switch
        {
            FileMode.CreateNew => Linux.O_CREAT | Linux.O_EXCL,
            FileMode.Create => Linux.O_CREAT | Linux.O_TRUNC,
            FileMode.OpenOrCreate => Linux.O_CREAT,
            FileMode.Truncate => Linux.O_TRUNC,
            _ => 0,
        };
        if (options.HasFlag(RingFileOptions.Unbuffered)) flags |= Linux.O_DIRECT;
        if (options.HasFlag(RingFileOptions.WriteThrough)) flags |= Linux.O_DSYNC;

        SafeFileHandle handle = OpenLinux(path, flags);
        if (handle.IsInvalid)
        {
            int errno = Marshal.GetLastPInvokeError();
            handle.Dispose();
            string message = $"Cannot open '{path}': {Linux.ErrorMessage(errno)}";
            throw errno == Linux.ENOENT ? new FileNotFoundException(message, path) : new IOException(message, Linux.StatusFromErrno(errno));
        }

        int advice = options.HasFlag(RingFileOptions.SequentialScan) ? Linux.POSIX_FADV_SEQUENTIAL : options.HasFlag(RingFileOptions.RandomAccess) ? Linux.POSIX_FADV_RANDOM : 0;
        if (advice != 0)
            Linux.posix_fadvise((int)handle.DangerousGetHandle(), 0, 0, advice);
        return new RingFile(handle, path, options.HasFlag(RingFileOptions.Unbuffered), pool, access: (uint)access, share: 0, flags: (uint)flags);
    }

    private static SafeFileHandle OpenLinux(string path, int flags)
    {
        int fd = Linux.open(path, flags, 0x1B6 /* 0666, less the umask */);
        return new SafeFileHandle(fd, ownsHandle: true);
    }

    /// <summary>
    /// Closes the file. Every operation on it must have completed.
    /// </summary>
    /// <remarks>
    /// For the fastest concurrent writes, open writable files with <see cref="FileShare.ReadWrite"/>: each ring then
    /// gets its own file object. A more restrictive share mode makes the rings share one handle.
    /// </remarks>
    public void Dispose()
    {
        if (_ringHandles is { } handles)
        {
            foreach (SafeFileHandle? handle in handles)
                handle?.Dispose();
        }

        if (_directSafeHandles is { } direct)
        {
            foreach (SafeFileHandle? handle in direct)
                handle?.Dispose();
        }

        Handle.Dispose();
    }

    // =============================================================================================
    // Metadata (synchronous kernel calls)
    // =============================================================================================

    /// <summary>
    /// Reserves disk space for <paramref name="bytes"/> without moving the end of file, so the file system can
    /// allocate few, large extents up front.
    /// </summary>
    /// <remarks>
    /// Linux: the reserved extents are "unwritten" until written once, and a write-through write into them waits
    /// for the file system to convert them (measured: 2.7 times slower commits than on written extents). For a log
    /// or any file of durable writes, use <see cref="TrySetValidLength"/>, which leaves written extents.
    /// </remarks>
    public void Preallocate(long bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        if (OperatingSystem.IsLinux())
        {
            if (bytes > 0 && Linux.fallocate((int)Handle.DangerousGetHandle(), Linux.FALLOC_FL_KEEP_SIZE, 0, bytes) != 0)
            {
                int errno = Marshal.GetLastPInvokeError();
                throw new IOException($"Preallocate failed for '{Path}': {Linux.ErrorMessage(errno)}", Linux.StatusFromErrno(errno));
            }

            return;
        }

        if (SetFileInformationByHandle(Handle, FileAllocationInfo, in bytes, sizeof(long)) == 0)
            ThrowLastError("Preallocate");
    }

    /// <summary>
    /// Extends the file to <paramref name="length"/> and makes that range ordinary written data, so writing it is
    /// no longer a file extension. Windows: marks it as valid data (no zero-fill); needs SeManageVolumePrivilege
    /// (an elevated administrator), returns false when it is not available. Linux: the new range is written with
    /// zeros (FALLOC_FL_WRITE_ZEROES when the kernel and the device offer it, otherwise an actual pass of zeros,
    /// about a second per few GB): write-through writes into it then complete as a single FUA write, without
    /// a flush or a worker thread (measured: 1.5 to 1.8 times the commits of a write followed by FlushAsync).
    /// </summary>
    /// <remarks>
    /// Security, Windows: until it is overwritten, the range exposes whatever the disk held before. Linux: zeros.
    /// </remarks>
    public bool TrySetValidLength(long length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        if (OperatingSystem.IsLinux())
            return SetWrittenLengthLinux(length);
        if (!TryEnablePrivilege("SeManageVolumePrivilege"))
            return false;
        if (Length < length)
            SetLength(length);
        return SetFileValidData(Handle, length) != 0;
    }

    /// <summary>Linux: [current length, <paramref name="length"/>) becomes written, zeroed extents.</summary>
    private bool SetWrittenLengthLinux(long length)
    {
        int fd = (int)Handle.DangerousGetHandle();
        long start = Length;
        if (start >= length)
            return true;
        if (Linux.fallocate(fd, Linux.FALLOC_FL_WRITE_ZEROES, start, length - start) == 0)
            return true;

        // No WRITE_ZEROES (kernel before 6.17 on ext4 or 7.3 on XFS, or a device without write-zeroes): write
        // zeros through a buffered descriptor of the same file, make them durable, then drop them from the page
        // cache (an O_DIRECT request over cached pages is handed to a worker thread).
        int zfd = Linux.open($"/proc/self/fd/{fd}", Linux.O_WRONLY | Linux.O_CLOEXEC, 0);
        if (zfd < 0)
            return false;
        const int Chunk = 1 << 20;
        nint zeros = RawMemory.AllocZeroed(Chunk);
        try
        {
            for (long offset = start; offset < length;)
            {
                nint written = Linux.PWriteOne(zfd, zeros, (nuint)Math.Min(Chunk, length - offset), offset, 0);
                if (written <= 0)
                {
                    if (written < 0 && Marshal.GetLastPInvokeError() == Linux.EINTR)
                        continue;
                    return false;
                }

                offset += written;
            }

            if (Linux.fdatasync(zfd) != 0)
                return false;
            Linux.posix_fadvise(zfd, start, length - start, Linux.POSIX_FADV_DONTNEED);
            return true;
        }
        finally
        {
            RawMemory.Free(zeros);
            Linux.close(zfd);
        }
    }

    /// <summary>
    /// Asks the file system for BypassIO on this file: reads then skip the file-system and filter stack
    /// (Windows 11). Returns false with the name of the driver that refuses it (BitLocker, a filter...).
    /// </summary>
    public bool TryEnableBypassIo(out string? blockedBy)
    {
        if (OperatingSystem.IsLinux())
        {
            blockedBy = "BypassIO is a Windows feature (O_DIRECT already goes from the file system to the block layer).";
            return false;
        }

        // FS_BPIO_INPUT (24 bytes) and FS_BPIO_OUTPUT (352 bytes): the status at 24, then the name of the driver that
        // refuses BypassIO (its length in bytes at 28, 32 characters at 30) and its reason (length at 94, 128 characters at 96)
        Span<byte> input = stackalloc byte[24];
        input.Clear();
        BinaryPrimitives.WriteInt32LittleEndian(input, 1); // FS_BPIO_OP_ENABLE
        Span<byte> output = stackalloc byte[352];
        output.Clear();
        if (DeviceIoControl(Handle, FSCTL_MANAGE_BYPASS_IO, ref input[0], (uint)input.Length, ref output[0], (uint)output.Length, out _, 0) == 0)
        {
            blockedBy = Marshal.GetPInvokeErrorMessage(Marshal.GetLastPInvokeError());
            return false;
        }

        if (BinaryPrimitives.ReadInt32LittleEndian(output[24..]) == 0)
        {
            blockedBy = null;
            return true;
        }

        string driver = Encoding.Unicode.GetString(output.Slice(30, Math.Min(BinaryPrimitives.ReadUInt16LittleEndian(output[28..]) / 2, 32) * 2));
        string reason = Encoding.Unicode.GetString(output.Slice(96, Math.Min(BinaryPrimitives.ReadUInt16LittleEndian(output[94..]) / 2, 128) * 2));
        blockedBy = $"{driver}: {reason}";
        return false;
    }

    internal static bool TryEnablePrivilege(string name)
    {
        if (OpenProcessToken(GetCurrentProcess(), TOKEN_ADJUST_PRIVILEGES | TOKEN_QUERY, out nint token) == 0)
            return false;
        try
        {
            TOKEN_PRIVILEGES privileges = new() { PrivilegeCount = 1, Attributes = SE_PRIVILEGE_ENABLED };
            if (LookupPrivilegeValueW(null, name, out privileges.Luid) == 0)
                return false;
            return AdjustTokenPrivileges(token, 0, in privileges, 0, 0, 0) != 0
                && Marshal.GetLastPInvokeError() != ERROR_NOT_ALL_ASSIGNED;
        }
        finally
        {
            CloseHandle(token);
        }
    }

    private void ThrowLastError(string operation)
    {
        int error = Marshal.GetLastPInvokeError();
        throw new IOException($"{operation} failed for '{Path}': {Marshal.GetPInvokeErrorMessage(error)}", new Win32Exception(error));
    }

    // =============================================================================================
    // Single operations
    // =============================================================================================

    // The two ReadAsync overloads differ by the type of their second parameter (int vs Memory<byte>):
    // optional cancellation tokens on both cannot make a call ambiguous.
#pragma warning disable RS0026

    /// <summary>
    /// Reads into a ring-owned buffer (zero copy). Dispose the lease to give the buffer back.
    /// <paramref name="length"/> cannot exceed <see cref="RingPoolOptions.BufferSize"/>.
    /// </summary>
    public ValueTask<IoLease> ReadAsync(long offset, int length, CancellationToken cancellationToken = default)
    {
        RingThread ring = Admit();
        if ((uint)length > (uint)ring.BufferSize)
            ThrowLeaseTooLong(length, ring.BufferSize);
        CheckAligned(offset, length);

        IoOp op = Prepare(ring, OpKind.Read, offset, length, cancellationToken, out bool onRing);
        op.WantsBuffer = true;
        return new ValueTask<IoLease>(op, Start(ring, op, onRing));
    }

    /// <summary>Reads into caller memory (zero copy). Returns the number of bytes read (short at end of file).</summary>
    public ValueTask<int> ReadAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
    {
        RingThread ring = Admit();
        MemoryHandle pin = destination.Pin();
        if (!IsAligned(offset, destination.Length, RawMemory.Address(ref pin)))
        {
            pin.Dispose();
            ThrowMisaligned(offset, destination.Length);
        }

        IoOp op = Prepare(ring, OpKind.Read, offset, destination.Length, cancellationToken, out bool onRing);
        op.Pin = pin;
        op.Address = RawMemory.Address(ref pin); // read again rather than kept in a register across the calls above
        return new ValueTask<int>(op, Start(ring, op, onRing));
    }
#pragma warning restore RS0026

    /// <summary>Writes caller memory (zero copy). Returns the number of bytes written.</summary>
    /// <param name="writeThrough">Force this write through the device cache (FUA), whatever the file options.</param>
    /// <param name="offset">File offset (sector-aligned for unbuffered files).</param>
    /// <param name="source">The bytes to write, from memory that stays valid until the write completes.</param>
    /// <param name="cancellationToken">Cancels the write if it has not completed.</param>
    public ValueTask<int> WriteAsync(long offset, ReadOnlyMemory<byte> source, bool writeThrough = false, CancellationToken cancellationToken = default)
    {
        RingThread ring = Admit();
        MemoryHandle pin = source.Pin();
        if (!IsAligned(offset, source.Length, RawMemory.Address(ref pin)))
        {
            pin.Dispose();
            ThrowMisaligned(offset, source.Length);
        }

        IoOp op = Prepare(ring, OpKind.Write, offset, source.Length, cancellationToken, out bool onRing);
        op.Pin = pin;
        op.Address = RawMemory.Address(ref pin);
        op.WriteThrough = writeThrough;
        return new ValueTask<int>(op, Start(ring, op, onRing));
    }

    /// <summary>Persists completed writes (FlushFileBuffers through the ring).</summary>
    /// <remarks>
    /// For durable commits on Linux, prefer a write with <c>writeThrough: true</c> into a range made ready by
    /// <see cref="TrySetValidLength"/>: one FUA write instead of a write plus a flush that the kernel runs on a worker thread.
    /// </remarks>
    /// <param name="afterPrecedingOperations">
    /// Start only once every operation on this file issued before it on the same ring has completed (operations on
    /// other files, and those issued after it, do not wait).
    /// </param>
    /// <param name="mode">What to persist.</param>
    /// <param name="cancellationToken">Cancels the flush if it has not started.</param>
    public ValueTask FlushAsync(FlushMode mode = FlushMode.Full, bool afterPrecedingOperations = false, CancellationToken cancellationToken = default)
    {
        RingThread ring = Admit();
        IoOp op = Prepare(ring, OpKind.Flush, 0, 0, cancellationToken, out bool onRing);
        op.FlushMode = (int)mode;
        op.AfterPreceding = afterPrecedingOperations;
        return new ValueTask(op, Start(ring, op, onRing));
    }

    /// <summary>
    /// Reads <c>pages.Length</c> contiguous 4 KiB pages starting at <paramref name="offset"/>, each into its own
    /// page buffer, in one operation (scatter). Measured: 16 pages read 8x faster, at 6x less CPU per page, than
    /// 16 separate reads, and without the copy of a single large read. Unbuffered files only.
    /// </summary>
    /// <param name="offset">File offset of the first page (sector-aligned).</param>
    /// <param name="pages">Destination pages: exactly 4096 bytes each and 4 KiB-aligned (slices of <see cref="RingMemory"/>).</param>
    /// <param name="cancellationToken">Cancels the read if it has not completed.</param>
    /// <returns>Bytes read.</returns>
    public ValueTask<int> ReadScatterAsync(long offset, ReadOnlyMemory<Memory<byte>> pages, CancellationToken cancellationToken = default) =>
        StartPages(OpKind.ReadScatter, offset, pages.Span, writeThrough: false, cancellationToken);

    /// <summary>
    /// Writes <c>pages.Length</c> separate 4 KiB pages to contiguous file bytes starting at <paramref name="offset"/>,
    /// in one operation (gather). Unbuffered files only.
    /// </summary>
    /// <param name="offset">File offset of the first page (sector-aligned).</param>
    /// <param name="pages">Source pages: exactly 4096 bytes each and 4 KiB-aligned (slices of <see cref="RingMemory"/>).</param>
    /// <param name="writeThrough">Force this write through the device cache (FUA).</param>
    /// <param name="cancellationToken">Cancels the write if it has not completed.</param>
    /// <returns>Bytes written.</returns>
    public ValueTask<int> WriteGatherAsync(long offset, ReadOnlyMemory<Memory<byte>> pages, bool writeThrough = false, CancellationToken cancellationToken = default) =>
        StartPages(OpKind.WriteGather, offset, pages.Span, writeThrough, cancellationToken);

    private ValueTask<int> StartPages(OpKind kind, long offset, ReadOnlySpan<Memory<byte>> pages, bool writeThrough, CancellationToken cancellationToken)
    {
        if (!IoRingPlatform.Capabilities.SupportsScatterGather)
            throw new PlatformNotSupportedException("Scatter/gather needs I/O ring version 4 (Windows 11 24H2 or later).");
        if (!Unbuffered)
            throw new InvalidOperationException("Scatter/gather needs a file opened with RingFileOptions.Unbuffered.");
        if (pages.IsEmpty)
            throw new ArgumentException("At least one page is needed.", nameof(pages));
        CheckAligned(offset, pages.Length * 4096);

        RingThread ring = Admit();
        IoOp op = Prepare(ring, kind, offset, pages.Length * 4096, cancellationToken, out bool onRing);
        op.WriteThrough = writeThrough;
        try
        {
            op.SetPages(pages);
        }
        catch
        {
            op.UnpinPages();
            ring.Recycle(op);
            throw;
        }

        return new ValueTask<int>(op, Start(ring, op, onRing));
    }

    // =============================================================================================
    // Streams of operations
    // =============================================================================================

    /// <summary>
    /// Reads one block at each offset, keeping the ring busy; blocks arrive in completion order
    /// (<see cref="IoBlock.Index"/> says which offset). Each block is valid until the next iteration.
    /// </summary>
    /// <param name="length">Bytes per block (default: the pool buffer size).</param>
    /// <param name="offsets">File offset of each block (sector-aligned for unbuffered files).</param>
    public BlockSequence ReadManyAsync(ReadOnlyMemory<long> offsets, int length = 0) =>
        new(this, offsets, length, 0, 0, scan: false);

    /// <summary>
    /// Reads a range sequentially with read-ahead; chunks arrive in file order. Each chunk is valid until
    /// the next iteration. The scan reads into its own window of chunks, not into the pool's lease buffers,
    /// and its read-ahead follows the consumer: one small chunk in flight at first, more and larger ones each
    /// time the consumer has to wait for the device. With <paramref name="chunkSize"/> 0 (default), chunks grow
    /// from 128 KiB to 4 MiB (a fast consumer pays 60 µs of CPU per MiB instead of 150 with 256 KiB chunks; a
    /// slow one keeps a quarter of a megabyte), and a range of at most 1 MiB (a small file) is read in one request;
    /// a given size is kept (at most 8 MiB).
    /// </summary>
    public BlockSequence ScanAsync(long offset = 0, long length = -1, int chunkSize = 0) =>
        new(this, default, chunkSize, offset, length < 0 ? Length : offset + length, scan: true);

    /// <summary>
    /// A durable append-only log over [<paramref name="start"/>, <paramref name="start"/> + <paramref name="length"/>)
    /// of this file: concurrent appends share write-through writes (group commit). See <see cref="RingLog"/>.
    /// </summary>
    /// <param name="start">File offset where the log starts (aligned for unbuffered files).</param>
    /// <param name="length">Bytes the log may fill.</param>
    /// <param name="maxBatchSize">Bytes of records one write carries at most (default 64 KiB; a multiple of 4096).</param>
    /// <param name="maxWritesInFlight">
    /// Writes of the log in flight at once (default 16). Measured with 256 committers of 4 KiB records on an NVMe
    /// drive: 1 write in flight 218K commits/s, 4 518K, 16 886K (when appends still took a lock; 1.36M with 16 since).
    /// </param>
    public RingLog CreateLog(long start, long length, int maxBatchSize = 64 << 10, int maxWritesInFlight = 16)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(length, 0);
        if (maxBatchSize < 4096 || maxBatchSize > 16 << 20 || (maxBatchSize & 4095) != 0)
            throw new ArgumentOutOfRangeException(nameof(maxBatchSize), maxBatchSize, "A batch is 4 KiB to 16 MiB, in multiples of 4096.");
        ArgumentOutOfRangeException.ThrowIfLessThan(maxWritesInFlight, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxWritesInFlight, 1024);
        CheckAligned(start, 0);
        return new RingLog(this, start, length, maxBatchSize, maxWritesInFlight);
    }

    /// <summary>Sequential write-behind stream starting at <paramref name="offset"/>.</summary>
    /// <param name="parallelism">
    /// Rings that share the writes (default 2): BitLocker encrypts on the submitting thread, so one ring is the
    /// bottleneck of a fast device (rewrite from thread-pool code: 11.6 GB/s with 1 ring, 12.2 with 2 or 4;
    /// from code running on a ring: 9.6, 11.0 and 11.7). No gain when the file grows as it is written.
    /// </param>
    /// <param name="offset">File offset of the first byte written (sector-aligned for unbuffered files).</param>
    /// <param name="bufferCount">Buffers owned by the writer: how many can be in flight at once.</param>
    /// <param name="bufferSize">Size of each buffer (default 1 MiB, multiple of 4096).</param>
    public RingWriter CreateWriter(long offset = 0, int parallelism = 2, int bufferCount = 8, int bufferSize = 0) =>
        new(this, offset, parallelism, bufferCount, bufferSize);

    /// <summary>A seekable read <see cref="Stream"/> with read-ahead, starting at <paramref name="offset"/> (any offset). The stream does not own the file.</summary>
    /// <param name="offset">Initial position.</param>
    /// <param name="chunkSize">Size of each read (default: grows from 128 KiB to 4 MiB with the consumer; otherwise a sector multiple, at most 8 MiB).</param>
    public RingStream CreateReadStream(long offset = 0, int chunkSize = 0) =>
        RingStream.ForReading(this, offset, chunkSize, ownsFile: false);

    /// <summary>A forward-only write <see cref="Stream"/> (write-behind, see <see cref="CreateWriter"/>). The stream does not own the file.</summary>
    /// <param name="offset">File offset of the first byte written (sector-aligned for unbuffered files).</param>
    /// <param name="parallelism">Rings that share the writes.</param>
    /// <param name="bufferCount">Buffers owned by the stream: how many can be in flight at once.</param>
    /// <param name="bufferSize">Size of each buffer (default 1 MiB, multiple of 4096).</param>
    public RingStream CreateWriteStream(long offset = 0, int parallelism = 2, int bufferCount = 8, int bufferSize = 0) =>
        RingStream.ForWriting(this, offset, parallelism, bufferCount, bufferSize, ownsFile: false);

    // =============================================================================================
    // Plumbing
    // =============================================================================================

    /// <summary>The ring that serves the caller's next operation, unless too many already wait for it (QueueLimit).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private RingThread Admit()
    {
        RingThread ring = Pool.RingForCaller();
        ring.Admit();
        return ring;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private IoOp Prepare(RingThread ring, OpKind kind, long offset, int length, CancellationToken cancellationToken, out bool onRing)
    {
        onRing = ring.IsCurrent;
        IoOp op = onRing ? ring.RentOp() : ring.RentSharedOp();
        op.Note(IoOp.Ev.Rent);
        op.Kind = kind;
        op.File = this;
        op.Offset = offset;
        op.Length = length;
        op.CancellationToken = cancellationToken;
        return op;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static short Start(RingThread ring, IoOp op, bool onRing)
    {
        short version = op.Core.Version;
        op.Note(IoOp.Ev.Post);
        if (op.Ring != ring)
            ThrowWrongRing(op, ring);
        if (onRing)
            ring.Issue(op);
        else
            ring.PostOperation(op);
        return version;
    }

    // Thrown out of line: an interpolated message in a hot method costs a stack frame cleared on every call
    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowWrongRing(IoOp op, RingThread ring) =>
        throw new InvalidOperationException($"I/O operation of ring {op.Ring.Index} started on ring {ring.Index}.");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowLeaseTooLong(int length, int bufferSize) =>
        throw new ArgumentOutOfRangeException(nameof(length), length, $"A leased read cannot exceed the pool buffer size ({bufferSize}); read into your own memory instead.");

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool IsAligned(long offset, int length, nint address) =>
        offset >= 0 && ((offset | (long)length | (long)address) & AlignmentMask) == 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool IsAligned(long offset, int length) =>
        offset >= 0 && ((offset | (long)length) & AlignmentMask) == 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void CheckAligned(long offset, int length)
    {
        if (offset < 0 || ((offset | (long)length) & AlignmentMask) != 0)
            ThrowMisaligned(offset, length);
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    internal void ThrowMisaligned(long offset, int length) =>
        throw new ArgumentException($"Offset {offset}, length {length} and memory address must be non-negative multiples of {Alignment} for unbuffered file '{Path}'. Use RingMemory for aligned buffers.");

    private static int QuerySectorSize(SafeFileHandle handle)
    {
        if (GetFileInformationByHandleEx(handle, FileStorageInfo, out FILE_STORAGE_INFO info, (uint)Unsafe.SizeOf<FILE_STORAGE_INFO>()) != 0
            && info.LogicalBytesPerSector is > 0 and <= 4096
            && System.Numerics.BitOperations.IsPow2(info.LogicalBytesPerSector))
        {
            return (int)info.LogicalBytesPerSector;
        }

        return 4096;
    }

    /// <summary>Linux: what O_DIRECT requires of offsets, lengths and memory (statx STATX_DIOALIGN, Linux 6.1), 4096 when unknown.</summary>
    private static int QueryDirectIoAlignment(SafeFileHandle handle)
    {
        statx_t statx = default;
        if (Linux.statx((int)handle.DangerousGetHandle(), "", Linux.AT_EMPTY_PATH, Linux.STATX_DIOALIGN, ref statx) == 0
            && (statx.stx_mask & Linux.STATX_DIOALIGN) != 0)
        {
            uint alignment = Math.Max(statx.stx_dio_mem_align, statx.stx_dio_offset_align); // memory, offset
            if (alignment is > 0 and <= 4096 && System.Numerics.BitOperations.IsPow2(alignment))
                return (int)alignment;
        }

        return 4096;
    }
}
