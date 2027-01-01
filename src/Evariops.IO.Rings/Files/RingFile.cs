using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using Microsoft.Win32.SafeHandles;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

/// <summary>What a flush persists: the FILE_FLUSH_MODE of the Windows I/O ring, mapped to fsync or fdatasync on Linux. macOS has one flush, which persists everything (F_FULLFSYNC).</summary>
internal enum FlushMode
{
    /// <summary>Data and metadata, like FlushFileBuffers (Linux: fsync).</summary>
    Full = 0,

    /// <summary>Windows: data only, not even the metadata needed to read it back. Linux: fdatasync.</summary>
    Data = 1,

    /// <summary>Data and the minimal metadata needed to read it back (Linux: fdatasync).</summary>
    MinimalMetadata = 2,
}

/// <summary>
/// A file driven by a <see cref="RingPool"/>. Every data operation is asynchronous and allocation-free in
/// steady state. Where the code after an <c>await</c> resumes depends on the mode: code that lives on a ring (see
/// <see cref="RingPool.Run{T}(Func{ValueTask{T}})"/>) always resumes on its ring; ordinary code resumes on the ring that
/// completed the operation while it is short, and on the thread pool otherwise (<see cref="ResumeMode.Ring"/>, the
/// default), or always on the thread pool (<see cref="ResumeMode.ThreadPool"/>).
/// </summary>
/// <remarks>Opening and length changes are synchronous metadata calls, like <see cref="File.OpenHandle"/>.</remarks>
public sealed class RingFile : IDisposable
{
    /// <summary>The value of <see cref="Handle"/> (a descriptor on Linux), as the engines take it.</summary>
    private readonly nint _handle;
    internal readonly long AlignmentMask;
    private RingPool? _pool; // the shared one is bound at the first use (Pool)

    // Windows: one file object per ring (ReOpenFile), opened lazily by the ring itself. Writes issued through a single
    // file object from several threads serialize in the kernel (measured: 235K vs 338K random 4K writes on
    // 8 rings). Reads do not serialize, but every ring then counts its references on the same object: worth an
    // open per ring on a file that stays, not on one that is read once (an open per ring and per file made a
    // 64 KiB file cost up to 31 % more than with .NET). So a file keeps one handle for its first operations, and
    // each ring opens its own after that: a file read or written a little (a small file written once from the thread
    // pool) pays no open per ring, and one written a lot gets the measured gain. "A lot" is a rate, not a count: after a
    // count, every file of a long run ends with a handle per ring (80,000 of them, in an application), and many files each used a little
    // read and wrote slower that way (RingPoolOptions.OwnHandlesRate). When the share mode forbids reopening, every ring
    // uses the main handle.
    private readonly uint _access;
    private readonly uint _share;
    private readonly uint _flags;
    private int _operationsBeforeOwnHandles; // counted without care for other rings, and only until the file is hot (BecomesHot)

    /// <summary>Operations a file sees through its main handle before each ring opens its own (and its direct-call handles).</summary>
    private const int OwnHandlesAfter = 256;
    private nint[]? _ringHandleValues;
    private SafeFileHandle?[]? _ringHandles;
    private int[]? _registeredPlaces; // Linux: per ring, 1 + the place of the descriptor in its table of files (0: none)

    // Synchronous file objects, per ring and per write-through flavor, for operations a ring runs alone
    // (RingThread.TryDirect). Opened lazily by the ring; a slot holds 0 (not tried), a handle, or -1 (refused).
    private nint[]? _directHandles;
    private SafeFileHandle?[]? _directSafeHandles;

    /// <summary>Evariops.IO.Rings.Kestrel's: which file it is, for what it knows of the system's cache; 0 until it is asked.</summary>
    internal ulong CacheIdentity;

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
        Alignment = !unbuffered ? 1 : OperatingSystem.IsLinux() ? QueryDirectIoAlignment(handle) : OperatingSystem.IsMacOS() ? MacAlignment : QuerySectorSize(handle);
        AlignmentMask = Alignment - 1;
        _handle = handle.DangerousGetHandle();
        _pool = pool;
        _access = access;
        _share = share;
        _flags = flags;
        _positional = IsPositional(handle);
    }

    // Direct calls are positional (pread, ReadFile at an offset): a pipe, a FIFO or a device without a position always
    // goes through the I/O ring, which reads it as it comes (found by a FIFO on Linux: pread fails with ESPIPE)
    private readonly bool _positional;

    private static bool IsPositional(SafeFileHandle handle) =>
        OperatingSystem.IsWindows() ? GetFileType(handle) == FILE_TYPE_DISK : HasPosition(handle);

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool HasPosition(SafeFileHandle handle) => Linux.lseek((int)handle.DangerousGetHandle(), 0, Linux.SEEK_CUR) >= 0;

    /// <summary>The handle a ring uses for this file: its own file object when possible (ring thread only).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal nint HandleFor(RingThread ring)
    {
        nint[]? handles = _ringHandleValues;
        if (handles is not null && ring.Index < handles.Length && handles[ring.Index] != 0)
            return handles[ring.Index];
        return OpenRingHandle(ring);
    }

    private nint OpenRingHandle(RingThread ring)
    {
        if (_access == 0 || ring.Pool != Pool)
            return _handle;
        if (!_hot && !BecomesHot(ring.Pool.Options.OwnHandlesRate))
            return _handle; // a file used a little, or slowly, never pays the opens

        nint[] handles = _ringHandleValues ?? InitRingHandles(ring.Pool.RingSlots);
        if (!OperatingSystem.IsWindows())
        {
            // One descriptor shared by every ring did as well as a descriptor per ring (256 readers 991K vs 862K
            // reads/s, 256 writers 933K vs 908K), without an open per ring and file. Registered with the ring's table of
            // files, its operations name their place instead (UringEngine.RegisterFiles); emptied when the file closes.
            int place = ring.RegisterFile((int)_handle);
            ring.ExcludeFromInline(); // a system call of the library, not time of the continuation that issued the operation
            if (place < 0)
                return handles[ring.Index] = _handle;
            int[] places = Volatile.Read(ref _registeredPlaces) ?? Interlocked.CompareExchange(ref _registeredPlaces, new int[ring.Pool.RingSlots], null) ?? _registeredPlaces!;
            places[ring.Index] = place + 1; // before the operation completes: whoever closes the handles after it sees it
            return handles[ring.Index] = (nint)(UringEngine.RegisteredFileTag | (long)place);
        }

        nint opened = ReopenFor(ring, handles);
        ring.ExcludeFromInline(); // the open is not the time of the continuation that issued the operation
        return opened;
    }

    private bool _hot;            // the file earned the rings' own handles (counted without care for other rings, as below)
    private bool _used;           // the file has seen OwnHandlesAfter operations, at any pace: the rings' direct calls may open their handles
    private long _windowStart;    // when the current count of OwnHandlesAfter operations began

    /// <summary>
    /// One more operation through the main handle: true when it makes the file hot, its rings then opening their own
    /// handles. <paramref name="rate"/> 0: after <see cref="OwnHandlesAfter"/> operations; otherwise only if they came at
    /// <paramref name="rate"/> per second or more (the count starts again otherwise). One clock read per count.
    /// A direct call needs only the count: a flow alone on its ring reads one block at a time, slower than any rate of a
    /// hot file until its direct calls start, and it is the one that needs them.
    /// </summary>
    private bool BecomesHot(int rate)
    {
        int seen = ++_operationsBeforeOwnHandles;
        if (rate > 0 && seen == 1)
            _windowStart = Stopwatch.GetTimestamp();
        if (seen <= OwnHandlesAfter)
            return false;
        if (!_used)
            Volatile.Write(ref _used, true);
        if (rate > 0 && Stopwatch.GetTimestamp() - _windowStart > Stopwatch.Frequency * OwnHandlesAfter / rate)
        {
            _operationsBeforeOwnHandles = 0;
            return false;
        }

        _hot = true;
        return true;
    }

    /// <summary>Windows: the ring's own file object for this file.</summary>
    private nint ReopenFor(RingThread ring, nint[] handles)
    {
        SafeFileHandle reopened = ReOpenFile(Handle, _access, _share, _flags & 0xFFFF0000); // FILE_FLAG_* only: attributes are rejected
        if (reopened.IsInvalid)
        {
            reopened.Dispose();
            return handles[ring.Index] = _handle; // sharing mode does not allow it: share the main handle
        }

        _ringHandles![ring.Index] = reopened;
        Interlocked.Increment(ref OpenedHandles);
        ring.Pool.AddFileHandles(1);
        return handles[ring.Index] = reopened.DangerousGetHandle();
    }

    /// <summary>The synchronous handle of a ring for this file, or 0 when it cannot have one (ring thread only).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal nint DirectHandleFor(RingThread ring, bool writeThrough)
    {
        if (!_positional)
            return 0;
        if (!OperatingSystem.IsWindows())
        {
            HandleFor(ring); // counts towards the ring's own handle (its place in the table of files), which pread cannot use
            return _handle;  // positional calls on any descriptor; write-through is a per-call flag (RWF_DSYNC)
        }
        // A direct call saves about 15 µs per operation; the file object it needs costs an open (hundreds of µs behind
        // a file-system filter). Not for a file that sees few operations: until the rings open their own handles, the
        // I/O ring. A direct call counts towards that too (HandleFor), so the opens happen at a known point.
        HandleFor(ring);
        if (!_used)
            return 0;
        nint[]? handles = _directHandles;
        int slot = ring.Index * 2 + (writeThrough ? 1 : 0);
        nint handle = handles is not null && slot < handles.Length ? handles[slot] : 0;
        if (handle == 0)
            handle = OpenDirectHandle(ring, slot, writeThrough);

        return handle > 0 ? handle : 0;
    }

    /// <summary>Handles opened for the rings beyond the file's own (tests).</summary>
    internal int OpenedHandles;

    private nint OpenDirectHandle(RingThread ring, int slot, bool writeThrough)
    {
        if (_access == 0 || ring.Pool != Pool)
            return -1;
        // Each ring fills its own slots; the tables are created once, by whichever ring comes first (CAS).
        // The safe handles first: whoever sees the raw table sees them.
        int count = ring.Pool.RingSlots * 2;
        SafeFileHandle?[] safeHandles = Volatile.Read(ref _directSafeHandles) ?? Interlocked.CompareExchange(ref _directSafeHandles, new SafeFileHandle?[count], null) ?? _directSafeHandles!;
        nint[] handles = Volatile.Read(ref _directHandles) ?? Interlocked.CompareExchange(ref _directHandles, new nint[count], null) ?? _directHandles!;

        uint flags = (_flags & 0xFFFF0000 & ~FILE_FLAG_OVERLAPPED) | (writeThrough ? FILE_FLAG_WRITE_THROUGH : 0);
        SafeFileHandle reopened = ReOpenFile(Handle, _access, _share, flags);
        ring.ExcludeFromInline(); // the open is not the time of the continuation that issued the operation
        if (reopened.IsInvalid)
        {
            reopened.Dispose();
            Volatile.Write(ref handles[slot], -1); // the share mode does not allow another file object
            return -1;
        }

        safeHandles[slot] = reopened;
        Interlocked.Increment(ref OpenedHandles);
        ring.Pool.AddFileHandles(1);
        nint value = reopened.DangerousGetHandle();
        Volatile.Write(ref handles[slot], value); // after the safe handle: whoever sees the value sees it
        return value;
    }

    private nint[] InitRingHandles(int count)
    {
        // Created once, by whichever ring comes first (CAS); the safe handles first: whoever sees the values sees them.
        if (Volatile.Read(ref _ringHandles) is null)
            Interlocked.CompareExchange(ref _ringHandles, new SafeFileHandle?[count], null);
        return Volatile.Read(ref _ringHandleValues) ?? Interlocked.CompareExchange(ref _ringHandleValues, new nint[count], null) ?? _ringHandleValues!;
    }

    /// <summary>The file's handle (or descriptor on Linux).</summary>
    internal SafeFileHandle Handle { get; }

    /// <summary>The path the file was opened with.</summary>
    internal string Path { get; }

    /// <summary>Whether the OS file cache is bypassed: offsets, lengths and caller memory must then be aligned on <see cref="Alignment"/>.</summary>
    internal bool Unbuffered { get; }

    /// <summary>Required alignment, in bytes, of offsets, lengths and caller memory (1 when the file is buffered).</summary>
    public int Alignment { get; }

    /// <summary>The pool that runs this file's operations.</summary>
    internal RingPool Pool => Volatile.Read(ref _pool) ?? BindShared();

    // Once: a file keeps, per ring of its pool, a handle, a count and a place in that ring's table of files. Asked for at
    // each use, the shared pool could be another one after RingPool.Shared was disposed: the file then used the places it
    // had in the rings of the first, and read whatever file held them in the rings of the second.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private RingPool BindShared()
    {
        RingPool shared = RingPool.Shared;
        return Interlocked.CompareExchange(ref _pool, shared, null) ?? shared;
    }

    /// <summary>The file's length, in bytes.</summary>
    public long Length => RandomAccess.GetLength(Handle);

    /// <summary>Its length for a ring that looks for its end, while an operation of it is under way; -1 or 0 when it has none.</summary>
    internal long LengthOfData() => OperatingSystem.IsLinux() ? Linux.FileLength((int)Handle.DangerousGetHandle()) : LengthIfAny();

    /// <summary>Sets the file's length. The thread that calls waits for the system, which a file system that is frozen for a snapshot holds until it is thawed: not on a ring.</summary>
    public void SetLength(long length)
    {
        long end = Volatile.Read(ref _dataEnd), written = Volatile.Read(ref _writtenEnd);
        RandomAccess.SetLength(Handle, length);
        bool alone = Interlocked.CompareExchange(ref _dataEnd, length, end) == end;
        _dataEndKnown = true;
        if (!alone)
            RaiseDataEnd(length); // a write went beyond meanwhile: its bytes are not to be cut
        if (Interlocked.CompareExchange(ref _writtenEnd, length, written) != written)
            Raise(ref _writtenEnd, length);
    }

    // Where the data ends, for the writers of this file. A writer that extended the file ahead of its writes (Linux), or
    // padded its last sector, cuts the file when it completes. It must keep what the other writers and the file's own writes
    // put beyond its end: cut at its own end, it lost them.
    //
    // Why it holds: a write that goes beyond the data raises the end (a full fence), then looks whether a cut runs
    // (RingThread.TryStart); a cut says that it runs (a full fence), then reads the end. One of the two sees the other's
    // write: either the cut keeps the range, or the write waits in its ring until the cut is over.
    //
    // A write that says so may then write nothing: it is empty, cancelled, or it fails. Taken for data, a write of no byte at 40 MiB
    // left a file of 40 MiB, most of it what a writer had extended. So each says also where its data ends once it is there, and a cut
    // that finds nothing under way goes by that. One that does goes by what was said beforehand: it may leave zeros, and cuts no data.
    private long _dataEnd;
    private long _writtenEnd;
    private volatile bool _dataEndKnown; // the file's own length was looked at
    private int _writers;
    private int _cuts;                   // running now
    private long _extendedEnd;           // as far as the writers made the file longer than its data
    private volatile bool _hasNoLength;  // a pipe, a console, NUL, a raw volume: never cut

    /// <summary>A write that ends at <paramref name="end"/> is about to be issued (any thread).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void NoteWrite(long end)
    {
        if (end > Volatile.Read(ref _dataEnd))
            RaiseDataEnd(end);
    }

    /// <summary>The data of a write that ends at <paramref name="end"/> is there (any thread, while the file still counts the write).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void NoteWritten(long end)
    {
        if (end > Volatile.Read(ref _writtenEnd))
            Raise(ref _writtenEnd, end);
    }

    /// <summary>Whether a write must wait for a cut of the file (its ring is woken after it).</summary>
    internal bool IsBeingCut => Volatile.Read(ref _cuts) != 0;

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void RaiseDataEnd(long end)
    {
        if (!_dataEndKnown)
        {
            // From now on, only the writes that make the file longer come here. The length is looked at before the
            // writers: without one after it, nothing had extended the file ahead of its data.
            long length = LengthIfAny();
            Interlocked.MemoryBarrier();
            if (Volatile.Read(ref _writers) == 0)
            {
                _dataEndKnown = true;
                end = Math.Max(end, length);
            }
        }

        Raise(ref _dataEnd, end);
    }

    /// <summary>The file's length, or 0 when it has none to give: such a file is written like another, and never cut.</summary>
    private long LengthIfAny()
    {
        try
        {
            return Length;
        }
        catch (Exception e) when (e is NotSupportedException or IOException)
        {
            _hasNoLength = true;
            return 0;
        }
    }

    private static void Raise(ref long value, long to)
    {
        long seen = Volatile.Read(ref value);
        while (to > seen)
        {
            long before = Interlocked.CompareExchange(ref value, to, seen);
            if (before == seen)
                return;
            seen = before;
        }
    }

    /// <summary>A writer starts: what the file holds now is data. Returns its length.</summary>
    internal long AddWriter()
    {
        long before = LengthIfAny();
        bool first = Interlocked.Increment(ref _writers) == 1; // the others may have extended the file: its length says nothing
        // The shorter of the two: a writer that ended between them had extended the file, one that started may extend it
        long length = Math.Min(before, LengthIfAny());
        if (first)
        {
            _dataEndKnown = true;
            RaceWindow.At(RaceWindow.WriterStarting);
            long end = Volatile.Read(ref _dataEnd), written = Volatile.Read(ref _writtenEnd);
            if (length > written)
                Raise(ref _writtenEnd, length);
            else if (length < written && NothingElseWrites() && LengthIfAny() == length)
                Interlocked.CompareExchange(ref _writtenEnd, length, written); // cut meanwhile through another handle
            if (length > end)
                Raise(ref _dataEnd, length);
            else if (length < end && NothingElseWrites() && Interlocked.CompareExchange(ref _dataEnd, length, end) == end)
            {
                // Cut meanwhile through another handle, unless a write that ended just now put its data beyond the length
                // read above: looked at again, the file is then longer, or something still writes
                if (!NothingElseWrites() || LengthIfAny() != length)
                    Raise(ref _dataEnd, end);
            }

            Raise(ref _extendedEnd, length);
        }

        return length;
    }

    private bool NothingElseWrites() => Volatile.Read(ref _writers) == 1 && NoOperation();

    /// <summary>
    /// Whether the file holds data beyond <paramref name="end"/>, where a writer ends. Its length alone does not say it: the
    /// writers make the file longer than its data.
    /// </summary>
    internal bool HoldsDataBeyond(long end)
    {
        if (Volatile.Read(ref _dataEnd) > end)
            return true;
        long length = LengthIfAny();
        return length > end && length > Volatile.Read(ref _extendedEnd); // something else made it longer
    }

    /// <summary>A writer makes the file longer than its data, up to <paramref name="end"/>: cut when it completes.</summary>
    internal void NoteExtended(long end) => Raise(ref _extendedEnd, end);

    /// <summary>A writer ended: the file is cut where its data ends, unless something else made it longer than the writers did.</summary>
    internal async ValueTask RemoveWriterAsync(bool cut)
    {
        try
        {
            if (cut && !_hasNoLength)
            {
                if (Volatile.Read(ref _closed) != 0)
                    ThrowDisposed(); // the zeros stay after its data
                await CutAfterDataAsync();
            }
        }
        finally
        {
            Interlocked.Decrement(ref _writers);
        }
    }

    private async ValueTask CutAfterDataAsync()
    {
        Interlocked.Increment(ref _cuts);
        try
        {
            RaceWindow.At(RaceWindow.FileCutting);
            long end = NoOperation() ? Volatile.Read(ref _writtenEnd) : Volatile.Read(ref _dataEnd); // in that order: a write says that its data is there before it ends
            long length = RandomAccess.GetLength(Handle);
            if (length > end && length <= Volatile.Read(ref _extendedEnd))
                await CutAtAsync(end);
        }
        finally
        {
            Interlocked.Decrement(ref _cuts);
            foreach (RingThread ring in Pool.AllRings)
                ring.CutEnded(); // the writes that waited for it
        }
    }

    /// <summary>
    /// Linux: a ring asks the kernel for it, as for the rest, and does not wait for it. A file system that is frozen, for a snapshot of its volume, holds whoever calls it until it is thawed, and is frozen only once the writes under way
    /// are over. On Linux 6.18, one is over once its ring has seen to it: a ring that made this call with a write under way waited for the thaw, and the thaw for the ring, for good.
    /// </summary>
    private async ValueTask CutAtAsync(long end)
    {
        if (OperatingSystem.IsLinux())
        {
            RingThread ring = Pool.RingForCaller();
            bool onRing = ring.IsCurrent;
            IoOp op = onRing ? ring.RentOp() : ring.RentSharedOp();
            op.Bind(this, OpKind.Truncate, end, 0);
            short version = op.Core.Version;
            if (ring.Accept(op, onRing))
            {
                try
                {
                    await new ValueTask(op, version);
                    return;
                }
                catch (ObjectDisposedException)
                {
                    // The pool stops: its rings have nothing under way any more, or soon
                }
            }
        }

        RandomAccess.SetLength(Handle, end);
    }

    /// <summary>Opens a file for ring I/O: always overlapped, never bound to the thread pool.</summary>
    /// <param name="path">File path.</param>
    /// <param name="mode">How to open or create it (Append is not supported: ring I/O is positional).</param>
    /// <param name="access">Read, write or both.</param>
    /// <param name="share">
    /// What other handles may do. Default: <see cref="FileShare.Read"/> for a file opened for reading,
    /// <see cref="FileShare.ReadWrite"/> for a file opened for writing. A ring can only have its own file
    /// object when the share mode allows the file's own access, and writes through one file object serialize in the
    /// kernel (docs/rings/design.md, Defaults). Linux has no share modes: ignored there.
    /// </param>
    /// <param name="buffered">
    /// Use the OS file cache. Default false: the cache is bypassed (FILE_FLAG_NO_BUFFERING, O_DIRECT on Linux), and
    /// offsets, lengths and memory must be multiples of <see cref="Alignment"/>. Never mix buffered and unbuffered
    /// access to one file.
    /// </param>
    /// <param name="pool">The executor serving this file (default: <see cref="RingPool.Shared"/>, which resumes ordinary code on the ring, <see cref="ResumeMode.Ring"/>): pass a pool created with <see cref="RingPoolOptions.Resume"/> to choose the other mode.</param>
    /// <exception cref="FileNotFoundException">The file does not exist. As those that follow, it is what <see cref="File.OpenHandle"/> throws, on every system.</exception>
    /// <exception cref="DirectoryNotFoundException">Its folder does not.</exception>
    /// <exception cref="UnauthorizedAccessException">The system refuses the access, or the path is a folder's.</exception>
    /// <exception cref="IOException">Anything else: a file that exists already (<see cref="FileMode.CreateNew"/>), or, on Linux, a file system that has no unbuffered transfers, or has them by blocks of more than 4,096 bytes alone.</exception>
    public static RingFile Open(string path, FileMode mode = FileMode.Open, FileAccess access = FileAccess.Read,
        FileShare? share = null, bool buffered = false, RingPool? pool = null)
    {
        FileShare sharing = share ?? (access.HasFlag(FileAccess.Write) ? FileShare.ReadWrite : FileShare.Read);
        ArgumentException.ThrowIfNullOrEmpty(path);
        if (mode is < FileMode.CreateNew or > FileMode.Truncate)
            throw new ArgumentOutOfRangeException(nameof(mode), mode, "Append is not supported: ring I/O is positional.");
        if (!access.HasFlag(FileAccess.Write) && mode is FileMode.CreateNew or FileMode.Create or FileMode.Truncate) // as .NET does: the system would empty the file
            throw new ArgumentException($"A file opened with {mode} is opened for writing: access is {access}.", nameof(access));

        string fullPath = System.IO.Path.GetFullPath(path);
        if (OperatingSystem.IsLinux())
            return OpenLinux(fullPath, mode, access, !buffered, pool);
        if (OperatingSystem.IsMacOS())
            return OpenMacOS(fullPath, mode, access, !buffered, pool);
        uint desired = (access.HasFlag(FileAccess.Read) ? GENERIC_READ : 0) | (access.HasFlag(FileAccess.Write) ? GENERIC_WRITE : 0);
        uint flags = FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OVERLAPPED; // a synchronous handle serializes the ring
        if (!buffered)
            flags |= FILE_FLAG_NO_BUFFERING;

        // FileMode values 1..5 are exactly the Win32 creation dispositions.
        SafeFileHandle handle = CreateFileW(fullPath, desired, (uint)sharing, 0, (uint)mode, flags, 0);
        if (handle.IsInvalid)
        {
            int error = Marshal.GetLastPInvokeError();
            handle.Dispose();
            throw OpenFailure.OfWin32(fullPath, error);
        }

        return new RingFile(handle, fullPath, !buffered, pool, desired, (uint)sharing, flags);
    }

    /// <summary>
    /// Linux: open(2), unbuffered is O_DIRECT. There are no share modes: <see cref="FileShare"/> is ignored, as by most
    /// Linux programs.
    /// </summary>
    private static RingFile OpenLinux(string path, FileMode mode, FileAccess access, bool unbuffered, RingPool? pool)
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
        if (unbuffered)
            flags |= Linux.O_DIRECT;

        // Unbuffered reads leave the access time alone, as fio's do: otherwise each read checks whether to update it (about
        // 4 % of the kernel's work on a 4 KiB read from a fast device). Only the file's owner (or CAP_FOWNER) may ask:
        // anyone else opens it as before.
        SafeFileHandle handle = OpenLinux(path, unbuffered ? flags | Linux.O_NOATIME : flags);
        if (unbuffered)
        {
            if (!handle.IsInvalid)
            {
                flags |= Linux.O_NOATIME;
            }
            else if (Marshal.GetLastPInvokeError() == Linux.EPERM)
            {
                handle.Dispose();
                handle = OpenLinux(path, flags); // not the owner
            }
        }

        if (handle.IsInvalid)
        {
            int errno = Marshal.GetLastPInvokeError();
            handle.Dispose();
            throw unbuffered && errno == Linux.EINVAL ? RefusedUnbuffered(path, mode, flags) : OpenFailure.OfErrno(path, errno);
        }

        if (Linux.IsFolder((int)handle.DangerousGetHandle()))
        {
            handle.Dispose();
            throw OpenFailure.OfFolder(path);
        }

        if (unbuffered && QueryDirectIoAlignment(handle) is > LargestAlignment and var alignment)
        {
            handle.Dispose();
            if (mode == FileMode.CreateNew)
                File.Delete(path); // the next try would find it there
            throw OpenFailure.OfAlignment(path, alignment);
        }

        return new RingFile(handle, path, unbuffered, pool, access: (uint)access, share: 0, flags: (uint)flags);
    }

    /// <summary>What the memory of this library is aligned on (<see cref="RingMemory"/>), and a file may ask for at most.</summary>
    private const int LargestAlignment = 4096;

    /// <summary>
    /// The system says "invalid argument" for a file system that has no unbuffered transfers, and has made the file by then: one that was to be new goes away
    /// with it, or the next try would find it there.
    /// </summary>
    private static Exception RefusedUnbuffered(string path, FileMode mode, int flags)
    {
        using SafeFileHandle buffered = OpenLinux(path, flags & ~(Linux.O_DIRECT | Linux.O_CREAT | Linux.O_EXCL | Linux.O_TRUNC));
        if (buffered.IsInvalid)
            return OpenFailure.OfErrno(path, Linux.EINVAL); // it was for something else
        if (Linux.IsFolder((int)buffered.DangerousGetHandle()))
            return OpenFailure.OfFolder(path);
        if (mode == FileMode.CreateNew)
            File.Delete(path);
        return OpenFailure.OfUnbuffered(path);
    }

    /// <summary>
    /// macOS: open(2), then F_NOCACHE for an unbuffered file. That is a wish and no condition: a file that cannot do without
    /// the cache is read and written all the same. <see cref="FileShare"/> is ignored, as on Linux.
    /// </summary>
    private static RingFile OpenMacOS(string path, FileMode mode, FileAccess access, bool unbuffered, RingPool? pool)
    {
        int flags = MacOS.O_CLOEXEC | access switch
        {
            FileAccess.Read => Linux.O_RDONLY, // these three are the same
            FileAccess.Write => Linux.O_WRONLY,
            _ => Linux.O_RDWR,
        } | mode switch
        {
            FileMode.CreateNew => MacOS.O_CREAT | MacOS.O_EXCL,
            FileMode.Create => MacOS.O_CREAT | MacOS.O_TRUNC,
            FileMode.OpenOrCreate => MacOS.O_CREAT,
            FileMode.Truncate => MacOS.O_TRUNC,
            _ => 0,
        };
        var handle = new SafeFileHandle(MacOS.Open(path, flags, 0x1B6 /* 0666, less the umask */), ownsHandle: true);
        if (handle.IsInvalid)
        {
            int errno = Marshal.GetLastPInvokeError();
            handle.Dispose();
            throw OpenFailure.OfErrno(path, errno);
        }

        if (Directory.Exists(path))
        {
            handle.Dispose();
            throw OpenFailure.OfFolder(path);
        }

        if (unbuffered)
            MacOS.BypassCache((int)handle.DangerousGetHandle());
        return new RingFile(handle, path, unbuffered, pool, access: (uint)access, share: 0, flags: (uint)flags);
    }

    private static SafeFileHandle OpenLinux(string path, int flags)
    {
        int fd;
        do
        {
            fd = Linux.open(path, flags, 0x1B6 /* 0666, less the umask */);
        }
        while (fd < 0 && Marshal.GetLastPInvokeError() == Linux.EINTR); // a file system over a network, or in a program, that a signal of the runtime interrupts

        return new SafeFileHandle(fd, ownsHandle: true);
    }

    // Operations of this file handed to a ring and not completed yet, counted by ring: the first ring that uses the file
    // counts in a field, the others in an array allocated when a second ring uses it, each count on a cache line of its
    // own. One count shared by every ring was two atomic operations per operation on one line all of them wrote: 16 % of
    // the reads of 16 rings on one file. The handles are closed once the file is disposed and every count is back to
    // zero: an operation never reaches the kernel with a handle value that was closed meanwhile, and maybe given to
    // another file.
    //
    // Why it holds: an issuer increments its count (a full fence), then reads the flag; Dispose sets the flag (a full
    // fence), then sums the counts. One of the two sees the other's write: either the issuer sees the flag and gives its
    // operation up, or the sum sees its count and the handles stay open until it completes. A completion decrements (a
    // full fence), then reads the flag and, when set, sums: the last one closes. Several may see a zero sum: closing is
    // done once (CloseHandles). The array is installed by a compare-and-swap before its first increment: the same
    // argument holds for a sum that read no array.
    private long _baseUses;
    private int _baseSlot = -1;
    private long[]? _ringUses;
    private int _closed;
    private int _handlesClosed;
    private const int UseStride = 8; // longs: one count per 64 bytes

    /// <summary>
    /// Before an operation of this file is handed to ring <paramref name="slot"/> (<see cref="RingThread.Index"/>): false
    /// once the file is disposed. The same slot releases it (<see cref="IoOp.UseSlot"/>).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryAddUse(int slot)
    {
        Interlocked.Increment(ref UseCount(slot));
        if (Volatile.Read(ref _closed) == 0)
            return true;
        ReleaseUse(slot);
        return false;
    }

    /// <summary>An operation of this file completed (or was not started after all): the last one after Dispose closes the handles.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void ReleaseUse(int slot)
    {
        Interlocked.Decrement(ref UseCount(slot));
        if (Volatile.Read(ref _closed) != 0)
            CloseIfUnused();
    }

    // Only the sum of the counts matters (CloseIfUnused): a stale read that sends an increment or its release to another
    // count than the one its slot usually takes (the field instead of the array, or the reverse) leaves the sum right,
    // since both land in counts that the sum reads; one count may go below zero meanwhile.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ref long UseCount(int slot)
    {
        if (_baseSlot == slot) // set once
            return ref _baseUses;
        long[]? uses = _ringUses; // the other rings, each on its own line: without a call (a NoInlining one cost 1 % at 16 rings)
        if (uses is not null)
            return ref uses[(slot + 1) * UseStride];
        return ref UseCountSlow(slot);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private ref long UseCountSlow(int slot)
    {
        int first = Volatile.Read(ref _baseSlot);
        if (first < 0)
        {
            first = Interlocked.CompareExchange(ref _baseSlot, slot, -1);
            if (first < 0)
                return ref _baseUses;
        }

        if (first == slot)
            return ref _baseUses;
        long[]? uses = Volatile.Read(ref _ringUses);
        if (uses is null)
        {
            var allocated = new long[(Pool.RingSlots + 2) * UseStride]; // a line of padding at each end
            uses = Interlocked.CompareExchange(ref _ringUses, allocated, null) ?? allocated;
        }

        return ref uses[(slot + 1) * UseStride];
    }

    /// <summary>Tests: whether the handles were closed (the file disposed and its last operation completed).</summary>
    internal bool HandlesClosed => Volatile.Read(ref _handlesClosed) != 0;

    private bool NoOperation()
    {
        long sum = Volatile.Read(ref _baseUses);
        if (Volatile.Read(ref _ringUses) is { } uses)
        {
            for (int i = UseStride; i < uses.Length - UseStride; i += UseStride)
                sum += Volatile.Read(ref uses[i]);
        }

        return sum == 0;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void CloseIfUnused()
    {
        if (NoOperation())
            CloseHandles();
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowNoLeaseBuffers() =>
        throw new InvalidOperationException($"The pool has no lease buffer ({nameof(RingPoolOptions)}.{nameof(RingPoolOptions.Buffers)} is 0): read into your own memory.");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    internal void ThrowDisposed() => throw new ObjectDisposedException(nameof(RingFile), $"The file '{Path}' is disposed.");

    /// <summary>A ring did not accept an operation of this file (RingThread.Accept): the file or its pool is disposed.</summary>
    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    internal void ThrowNotAccepted()
    {
        if (Volatile.Read(ref _closed) != 0)
            ThrowDisposed();
        throw new ObjectDisposedException(nameof(RingPool), $"The pool of '{Path}' is disposed.");
    }

    /// <summary>
    /// Closes the file. Operations issued from then on throw <see cref="ObjectDisposedException"/>; the handles are
    /// closed once the operations still in flight have completed (closing a file with operations in flight is a bug of
    /// the caller, but it never sends them to another file).
    /// </summary>
    /// <remarks>
    /// For the fastest concurrent writes, open writable files with <see cref="FileShare.ReadWrite"/>: each ring then
    /// gets its own file object. A more restrictive share mode makes the rings share one handle.
    /// </remarks>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _closed, 1) == 0)
            CloseIfUnused();
    }

    private void CloseHandles()
    {
        if (Interlocked.Exchange(ref _handlesClosed, 1) != 0)
            return;
        int closed = 0;
        if (_ringHandles is { } handles)
        {
            foreach (SafeFileHandle? handle in handles)
            {
                if (handle is not null)
                {
                    handle.Dispose();
                    closed++;
                }
            }
        }

        if (_directSafeHandles is { } direct)
        {
            foreach (SafeFileHandle? handle in direct)
            {
                if (handle is not null)
                {
                    handle.Dispose();
                    closed++;
                }
            }
        }

        if (closed > 0)
            Pool.AddFileHandles(-closed); // exists: its rings opened them

        // Linux: each ring that registered the descriptor empties its place (the kernel keeps a reference to the file
        // until then, not to the descriptor: closing it first sends nothing to another file)
        if (Volatile.Read(ref _registeredPlaces) is { } places)
        {
            RingPool pool = Pool; // exists: its rings registered the descriptor
            for (int slot = 0; slot < places.Length; slot++)
            {
                if (places[slot] > 0 && pool.RingAtSlot(slot) is { } ring)
                    ring.ForgetFile(places[slot] - 1);
            }
        }

        Handle.Dispose();
    }

    /// <summary>Tests: the rings that registered this file's descriptor in their table of files.</summary>
    internal int RegisteredRings => Volatile.Read(ref _registeredPlaces)?.Count(p => p > 0) ?? 0;

    // =============================================================================================
    // Metadata (synchronous kernel calls)
    // =============================================================================================

    /// <summary>
    /// Extends the file to <paramref name="length"/> and makes that range ordinary written data, so writing it is
    /// no longer a file extension. Windows: marks it as valid data (no zero-fill); needs SeManageVolumePrivilege
    /// (an elevated administrator), returns false when it is not available. Linux: the new range is written with
    /// zeros (FALLOC_FL_WRITE_ZEROES when the kernel and the device offer it, otherwise an actual pass of zeros,
    /// about a second per few GB): write-through writes into it then complete as a single FUA write, without
    /// a flush or a worker thread (docs/rings/guide.md, Durable writes on Linux). macOS: a pass of zeros too, which makes no later
    /// write cheaper.
    /// </summary>
    /// <remarks>
    /// Security, Windows: until it is overwritten, the range exposes whatever the disk held before. Linux and macOS: zeros.
    /// <para>Nothing else may make the file longer meanwhile: the new range begins at the length the file has when the call begins, and
    /// what another write appended since is written over with zeros.</para>
    /// <para>It waits for the disk, for long perhaps: not on a ring.</para>
    /// </remarks>
    /// <exception cref="IOException">There is no room for it on the disk. The file is as long as it was.</exception>
    public bool TrySetValidLength(long length)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        bool held = false;
        try
        {
            Handle.DangerousAddRef(ref held); // closed meanwhile, its descriptor could be another file's by the time the zeros go out
            return SetValidLength(length);
        }
        finally
        {
            if (held)
                Handle.DangerousRelease();
        }
    }

    private bool SetValidLength(long length)
    {
        if (OperatingSystem.IsLinux())
        {
            if (!SetWrittenLengthLinux(length))
                return false;
            NoteWrite(length); // zeros asked for: data
            NoteWritten(length);
            return true;
        }

        if (OperatingSystem.IsMacOS())
        {
            if (!SetWrittenLengthMacOS(length))
                return false;
            NoteWrite(length);
            NoteWritten(length);
            return true;
        }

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

        // Room first: without it, the zeros filled the disk, and it was said that this is not available
        if (Linux.fallocate(fd, 0, start, length - start) != 0 && Marshal.GetLastPInvokeError() is var refused && IsFull(refused))
            throw NoRoom(start, length, refused);

        // No WRITE_ZEROES (kernel before 6.17 on ext4 or 7.3 on XFS, or a device without write-zeroes): write
        // zeros through a buffered descriptor of the same file, make them durable, then drop them from the page
        // cache (an O_DIRECT request over cached pages is handed to a worker thread).
        int zfd = Linux.open($"/proc/self/fd/{fd}", Linux.O_WRONLY | Linux.O_CLOEXEC, 0);
        if (zfd < 0)
            return Failed(start, length);
        try
        {
            if (!WriteZeros(zfd, start, length) || Linux.fdatasync(zfd) != 0)
                return Failed(start, length);
            Linux.posix_fadvise(zfd, start, length - start, Linux.POSIX_FADV_DONTNEED);
            return true;
        }
        finally
        {
            Linux.close(zfd);
        }
    }

    /// <summary>macOS: the same, through the file's own descriptor, which takes any offset (<see cref="MacOS.BypassCache"/>).</summary>
    private bool SetWrittenLengthMacOS(long length)
    {
        int fd = (int)Handle.DangerousGetHandle();
        long start = Length;
        return start >= length || (WriteZeros(fd, start, length) && MacOS.FullSync(fd) == 0) || Failed(start, length);
    }

    private static bool IsFull(int errno) => errno == Linux.ENOSPC || errno == Posix.EDQUOT;

    /// <summary>The zeros could not be written: the file is as long as it was, and whoever asked is told if it is for want of room.</summary>
    private bool Failed(long start, long length)
    {
        int error = Marshal.GetLastPInvokeError();
        if (IsFull(error))
            throw NoRoom(start, length, error);
        RandomAccess.SetLength(Handle, start);
        return false;
    }

    private IOException NoRoom(long start, long length, int error)
    {
        RandomAccess.SetLength(Handle, start); // a part of it was made longer, perhaps
        return new IOException($"'{Path}' cannot be made {length:N0} bytes long: {Linux.ErrorMessage(error)}", Posix.StatusFromErrno(error));
    }

    private static bool WriteZeros(int fd, long start, long end)
    {
        const int Chunk = 1 << 20;
        nint zeros = RawMemory.AllocZeroed(Chunk);
        try
        {
            for (long offset = start; offset < end;)
            {
                nint written = Posix.Write(fd, zeros, (nuint)Math.Min(Chunk, end - offset), offset, durable: false);
                if (written <= 0)
                {
                    if (written < 0 && Marshal.GetLastPInvokeError() == Posix.EINTR)
                        continue;
                    return false;
                }

                offset += written;
            }

            return true;
        }
        finally
        {
            RawMemory.Free(zeros);
        }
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
        if (ring.BufferCount == 0)
            ThrowNoLeaseBuffers(); // it would wait for ever
        CheckAligned(offset, length);

        IoOp op = Prepare(ring, OpKind.Read, offset, length, cancellationToken, out bool onRing);
        op.WantsBuffer = true;
        return new ValueTask<IoLease>(op, Start(ring, op, onRing));
    }

    /// <summary>Reads into caller memory (zero copy). Returns the number of bytes read: short when the read crosses the end of the file, 0 when it starts at or past it.</summary>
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
        if (ring.RegistersMemory && MemoryMarshal.TryGetMemoryManager<byte, RingMemory>(destination, out RingMemory? memory))
            op.CallerMemory = memory;
        return new ValueTask<int>(op, Start(ring, op, onRing));
    }
#pragma warning restore RS0026

    /// <summary>
    /// Writes caller memory (zero copy). Returns the number of bytes written: all of them. What the system leaves out of one
    /// call (a file system about to be full, 2 GiB) is written by another, and the write fails if it cannot be.
    /// </summary>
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
        if (ring.RegistersMemory && MemoryMarshal.TryGetMemoryManager<byte, RingMemory>(source, out RingMemory? memory))
            op.CallerMemory = memory;
        return new ValueTask<int>(op, Start(ring, op, onRing));
    }

    // What makes the writes of this file durable has failed: the error, for good (0: never). Linux says once per open file that it
    // could not write back what the page cache held, and drops it: on a disk with 24 MiB left, the first two flushes of 64 MiB failed
    // and the third one succeeded. Whoever retried a commit was told that it was durable.
    private int _lostStatus;

    /// <summary>What makes the writes of this file durable has failed: with this error (0: never).</summary>
    internal int LostStatus => Volatile.Read(ref _lostStatus);

    /// <summary>
    /// Ring thread: an operation other than a read failed. A flush, or in the page cache a write-through write, may have been told of
    /// writes lost before it: no later one can claim that they are durable. On macOS a write-through write ends with a flush, whatever
    /// the file: it may be told of them too.
    /// </summary>
    internal void NoteFailure(OpKind kind, bool writeThrough, int status)
    {
        if (kind == OpKind.Flush ? !NeverStarted(status) : writeThrough && (!Unbuffered || OperatingSystem.IsMacOS()) && IsWriteBack(status))
            Interlocked.CompareExchange(ref _lostStatus, status, 0);

        static bool NeverStarted(int status) => status is HRESULT_OPERATION_ABORTED or IoOp.StatusPoolDisposed
            || (Linux.IsErrnoStatus(status) && ((status & 0xFFFF) is Linux.EBUSY or Linux.ENOMEM || (status & 0xFFFF) == Posix.EAGAIN));

        static bool IsWriteBack(int status) => Linux.IsErrnoStatus(status) && ((status & 0xFFFF) is Linux.EIO or Linux.ENOSPC || (status & 0xFFFF) == Posix.EDQUOT);
    }

    /// <summary>
    /// The flush of <see cref="FlushAsync(CancellationToken)"/>: data and the metadata needed to read it back, at least.
    /// Linux: fdatasync (write + flush commits on XFS against fsync: +4 to +8 % throughput, 8 to 10 % less CPU, p99
    /// halved). Windows: FlushFileBuffers, which every file system supports; the minimal-metadata flush made 7 % more
    /// commits with 64 committers on NTFS and the same with 1 or 16. Data only (FILE_FLUSH_DATA) does not ask the
    /// device to flush its cache: ten times the commits, and not durable.
    /// </summary>
    internal static readonly FlushMode DefaultFlush = OperatingSystem.IsLinux() ? FlushMode.MinimalMetadata : FlushMode.Full;

    /// <summary>
    /// Makes the writes that have completed durable: their data, and the metadata needed to read it back, reach
    /// stable storage (FlushFileBuffers through the ring; fdatasync on Linux; F_FULLFSYNC on macOS, where fsync stops at the drive's cache).
    /// </summary>
    /// <remarks>
    /// For durable commits on Linux, prefer a write with <c>writeThrough: true</c> into a range made ready by
    /// <see cref="TrySetValidLength"/>: one FUA write instead of a write plus a flush that the kernel runs on a worker thread.
    /// <para>A flush that fails is final: writes that had completed may be lost, and the system says so only once. Every later flush and
    /// write-through write of this <see cref="RingFile"/> fails with the same error. Open the file again, and write again what was
    /// written since the last flush that succeeded.</para>
    /// </remarks>
    /// <param name="cancellationToken">Cancels the flush if it has not started.</param>
    public ValueTask FlushAsync(CancellationToken cancellationToken = default) => FlushAsync(DefaultFlush, cancellationToken);

    /// <summary>A flush of a given mode.</summary>
    /// <param name="mode">What to persist.</param>
    /// <param name="cancellationToken">Cancels the flush if it has not started.</param>
    internal ValueTask FlushAsync(FlushMode mode, CancellationToken cancellationToken = default)
    {
        RingThread ring = Admit();
        IoOp op = Prepare(ring, OpKind.Flush, 0, 0, cancellationToken, out bool onRing);
        op.FlushMode = (int)mode;
        return new ValueTask(op, Start(ring, op, onRing));
    }

    /// <summary>
    /// Reads <c>pages.Length</c> contiguous 4 KiB pages starting at <paramref name="offset"/>, each into its own
    /// page buffer, in one operation (scatter): far cheaper than separate reads, and without the copy of a single large
    /// read. Unbuffered files only.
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

    private const int MaxPages = int.MaxValue / 4096;

    private ValueTask<int> StartPages(OpKind kind, long offset, ReadOnlySpan<Memory<byte>> pages, bool writeThrough, CancellationToken cancellationToken)
    {
        if (!Unbuffered)
            throw new InvalidOperationException("Scatter/gather needs an unbuffered file.");
        if (pages.IsEmpty)
            throw new ArgumentException("At least one page is needed.", nameof(pages));
        if (pages.Length > MaxPages)
            throw new ArgumentOutOfRangeException(nameof(pages), pages.Length, $"An operation carries at most {MaxPages} pages (its length is an int).");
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
    public IAsyncEnumerable<IoBlock> ReadManyAsync(ReadOnlyMemory<long> offsets, int length = 0) =>
        new BlockSequence(this, offsets, length, 0, 0, scan: false);

    /// <summary>
    /// Reads a range sequentially with read-ahead; chunks arrive in file order. Each chunk is valid until the next
    /// iteration. The scan reads into its own window of chunks, not into the pool's lease buffers, and its read-ahead
    /// follows the consumer: chunks grow from 128 KiB to 4 MiB, and from one to four in flight, each time the consumer
    /// has to wait for the device: a fast consumer gets large requests, a slow one keeps little memory in flight. A range
    /// of at most 1 MiB (a small file) is read in one request.
    /// </summary>
    /// <param name="offset">File offset of the first byte (sector-aligned for unbuffered files).</param>
    /// <param name="length">Bytes to read (default: up to the end of the file).</param>
    public IAsyncEnumerable<IoBlock> ScanAsync(long offset = 0, long length = -1) => ScanAsync(offset, length, chunkSize: 0);

    /// <summary>A scan with a fixed chunk size (at most 8 MiB; 0: adaptive).</summary>
    internal IAsyncEnumerable<IoBlock> ScanAsync(long offset, long length, int chunkSize) =>
        new BlockSequence(this, default, chunkSize, offset, EndOfScan(offset, length), scan: true);

    // Never beyond the end of the file: a longer range read blocks of zero bytes, for ever with long.MaxValue. A device has
    // no length, or says 0: the range is the caller's then, as far as an offset can go.
    private long EndOfScan(long offset, long length)
    {
        if (length < 0)
            return Length;
        long end = LengthIfAny(), last = offset + Math.Min(length, (long.MaxValue & -(long)ScanWindow.MaxChunk) - offset);
        return end > 0 ? Math.Min(last, end) : last;
    }


    /// <summary>The window of a scan of [<paramref name="start"/>, <paramref name="end"/>), for code that drives it directly.</summary>
    internal BlockEnumerator OpenScan(long start, long end, int chunkSize) =>
        new(this, default, chunkSize, start, end, scan: true, cancellationToken: default);

    /// <summary>
    /// Sequential write-behind starting at <paramref name="offset"/>, in eight 1 MiB buffers spread over two rings (on
    /// Windows, BitLocker encrypts on the submitting thread, so one ring is the bottleneck of a fast device).
    /// </summary>
    /// <param name="offset">File offset of the first byte written (sector-aligned for unbuffered files).</param>
    public RingWriter CreateWriter(long offset = 0) => new(this, offset, parallelism: 2, bufferCount: 8, bufferSize: 0);

    /// <summary>A writer with its own number of rings, buffers and buffer size (default 1 MiB, multiple of 4096).</summary>
    internal RingWriter CreateWriter(long offset, int parallelism, int bufferCount, int bufferSize) =>
        new(this, offset, parallelism, bufferCount, bufferSize);

    /// <summary>A seekable read <see cref="Stream"/> with read-ahead (like <see cref="ScanAsync(long, long)"/>), starting at <paramref name="offset"/>.</summary>
    /// <param name="offset">Initial position (any offset).</param>
    /// <param name="leaveOpen">False: disposing the stream closes this file (a stream handed to code that disposes it).</param>
    public RingStream CreateReadStream(long offset = 0, bool leaveOpen = true) =>
        RingStream.ForReading(this, offset, chunkSize: 0, ownsFile: !leaveOpen);

    /// <summary>A forward-only write <see cref="Stream"/>, written behind like <see cref="CreateWriter(long)"/>.</summary>
    /// <param name="offset">File offset of the first byte written (sector-aligned for unbuffered files).</param>
    /// <param name="leaveOpen">False: disposing the stream closes this file.</param>
    public RingStream CreateWriteStream(long offset = 0, bool leaveOpen = true) =>
        RingStream.ForWriting(this, offset, parallelism: 2, bufferCount: 8, bufferSize: 0, ownsFile: !leaveOpen);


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
        op.Bind(this, kind, offset, length);
        op.CancellationToken = cancellationToken;
        return op;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private short Start(RingThread ring, IoOp op, bool onRing)
    {
        short version = op.Core.Version;
        op.Note(IoOp.Ev.Post);
        if (!ring.Accept(op, onRing))
            ThrowNotAccepted();
        return version;
    }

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

    /// <summary>macOS asks for no alignment; what is not aligned on this goes through the cache, block by block.</summary>
    private const int MacAlignment = 4096;

    /// <summary>Linux: what O_DIRECT requires of offsets, lengths and memory (statx STATX_DIOALIGN, Linux 6.1), 4096 when unknown.</summary>
    private static int QueryDirectIoAlignment(SafeFileHandle handle)
    {
        uint alignment = 0;
        statx_t statx = default;
        if (Linux.statx((int)handle.DangerousGetHandle(), "", Linux.AT_EMPTY_PATH, Linux.STATX_DIOALIGN, ref statx) == 0
            && (statx.stx_mask & Linux.STATX_DIOALIGN) != 0)
        {
            alignment = Math.Max(statx.stx_dio_mem_align, statx.stx_dio_offset_align); // memory, offset
        }

        alignment = RaceWindow.Alignment(alignment);
        return alignment is > 0 and <= 1 << 30 && System.Numerics.BitOperations.IsPow2(alignment) ? (int)alignment : LargestAlignment;
    }
}
