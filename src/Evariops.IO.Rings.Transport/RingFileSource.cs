using System.IO.Pipelines;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// A file that a server sends, or reads to send it. A large piece that the system holds in its cache leaves from there: nobody reads it, and nobody copies it. Any other piece is read into the very
/// memory that is sent: at once when it is cached, by a ring when a disk is to be waited for. The thread that asks never waits for the disk.
/// </summary>
/// <remarks>One caller at a time.</remarks>
[SupportedOSPlatform("linux")]
[SupportedOSPlatform("windows10.0.26100")]
[SupportedOSPlatform("macos14.4")]
public sealed class RingFileSource : IDisposable
{
    /// <summary>From there on the kernel's calls to send pages cost less than to copy them (32 KiB: 7 % more; 64 KiB: 21 % less).</summary>
    internal const int WorthSending = 48 * 1024;

    /// <summary>One look at the cache is good for that much: a slow peer takes its time, and the cache changes.</summary>
    internal const int Piece = 1024 * 1024;

    /// <summary>What is read at once: a block of the connection (Block.Large).</summary>
    private const int ReadSize = 64 * 1024;

    private readonly RingPool? _pool;
    private readonly bool _isOurs;
    private readonly long _length;
    private RingFile? _file;
    private ulong _identity;

    /// <summary>One that the application keeps open.</summary>
    internal RingFileSource(RingFile file)
    {
        _file = file;
        Handle = file.Handle;
        Path = file.Path;
        Alignment = file.Alignment;
    }

    private RingFileSource(SafeFileHandle handle, string path, long length, RingPool? pool)
    {
        Handle = handle;
        Path = path;
        Alignment = 1;
        _length = length;
        _pool = pool;
        _isOurs = true;
    }

    /// <summary>Opens a file to read it. This is done on the thread that calls, as any opening.</summary>
    /// <param name="path">Its path.</param>
    /// <param name="pool">Whose rings wait for the disk; null, those of <see cref="RingPool.Shared"/>. That of the connections, for a request that stays on its ring.</param>
    /// <returns>Null when it cannot be opened, or is no file (a directory opens): whoever wants to know why asks the system.</returns>
    [SupportedOSPlatform("linux")]
    public static RingFileSource? TryOpen(string path, RingPool? pool = null)
    {
        ArgumentNullException.ThrowIfNull(path);
        int descriptor = Linux.open(path, Linux.O_RDONLY | Linux.O_CLOEXEC, 0);
        if (descriptor < 0)
            return null;
        long length = Linux.FileLength(descriptor);
        if (length >= 0)
            return new RingFileSource(new SafeFileHandle(descriptor, ownsHandle: true), path, length, pool);
        Linux.close(descriptor);
        return null;
    }

    /// <summary>The open file. It is closed by <see cref="Dispose"/>.</summary>
    public SafeFileHandle Handle { get; }

    /// <summary>Its length when it was opened.</summary>
    public long Length => _isOurs ? _length : _file!.Length;

    internal string Path { get; }

    internal int Alignment { get; }

    /// <summary>Which file it is, for <see cref="SystemCache"/>: 0 until it is asked.</summary>
    internal ref ulong Identity => ref _isOurs ? ref _identity : ref _file!.CacheIdentity;

    internal bool IsCachedBySystem => Alignment == 1 && OperatingSystem.IsLinux();

    /// <summary>Where its pieces may leave from the system's cache, for who has made sure that nothing else is to see them. Null once one could not.</summary>
    internal RingOutput? Direct { get; set; }

    /// <summary>What reads it when a disk is to be waited for.</summary>
    private RingFile File => _file ??= new RingFile(Handle, Path, unbuffered: false, _pool);

    /// <summary>
    /// Reads what the system has of a part of the file in its cache. This never waits for a disk: a thread that serves others may call it. Some file systems do not say what is cached: what was read of
    /// theirs in the last ten seconds is taken as cached if they are those of a container's image or of memory, and nothing is of the others.
    /// </summary>
    /// <param name="offset">The first byte.</param>
    /// <param name="destination">Where to.</param>
    /// <returns>The bytes that were read: fewer than there is room for when only some are cached, or at the end of the file, and 0 past it. -1 when a disk is to be waited for; past the end too, on a file system that does not say what is cached: the file may have grown, and <see cref="ReadAsync"/> tells.</returns>
    [SupportedOSPlatform("linux")]
    public int TryRead(long offset, Span<byte> destination)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        long left = Length - offset;
        if (left > 0 && left < destination.Length)
            destination = destination[..(int)left]; // nobody knows whether the system has what is behind the end, where it does not say what it has
        return destination.IsEmpty ? 0 : SystemCache.Read(Handle, ref Identity, destination, offset);
    }

    /// <summary>
    /// Reads a part of the file: at once what the system has of it in its cache, and by a ring what a disk must bring. Code that runs on a ring goes on there, as after any read of a <see cref="RingFile"/>.
    /// </summary>
    /// <param name="offset">The first byte.</param>
    /// <param name="destination">Where to.</param>
    /// <param name="next">How many bytes will be asked for right after these. As soon as a disk is to be waited for, they are asked of it beforehand, up to 1 MiB of them.</param>
    /// <param name="cancellationToken">Gives the read up.</param>
    /// <returns>The bytes that were read: fewer than there is room for when only some are cached, or at the end of the file, and 0 past it.</returns>
    [SupportedOSPlatform("linux")]
    public ValueTask<int> ReadAsync(long offset, Memory<byte> destination, long next = 0, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(next);
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<int>(cancellationToken);
        int read = TryRead(offset, destination.Span);
        if (read >= 0)
        {
            ReadAhead(offset + read, destination.Length - read + next);
            return new ValueTask<int>(read);
        }

        StartReadingAhead(offset + destination.Length, next);
        return ReadFromDisk(offset, destination, isLast: next == 0, cancellationToken).AsValueTask();
    }

    private async RingTask<int> ReadFromDisk(long offset, Memory<byte> destination, bool isLast, CancellationToken cancellationToken)
    {
        int read = await File.ReadAsync(offset, destination, cancellationToken);
        if (OperatingSystem.IsLinux())
            SystemCache.WasRead(Identity, offset, read, isLast);
        return read;
    }

    /// <summary>
    /// Writes the next piece of a part of the file to a connection, after what was written before, and tells its length. It leaves with the next flush of <see cref="IRingConnection"/>'s output, which is to follow
    /// each piece: that is what waits for a peer that takes its time.
    /// </summary>
    /// <remarks>
    /// Only for bytes that the peer is to get as they are in the file: neither encrypted nor cut in frames. A file that is written to while it is sent arrives as a mix of both contents, and one that becomes shorter
    /// ends the connection, which its peer sees reset: files are to be replaced, by renaming another. This may be disposed before the piece has left.
    /// </remarks>
    /// <param name="connection">The connection.</param>
    /// <param name="offset">The first byte of what is left to send.</param>
    /// <param name="count">How many are left to send, all pieces together: 1 at least.</param>
    /// <param name="most">The longest piece: 1 MiB at the most. A server that bounds the time that a flush takes has slow clients take shorter ones; from 48 KiB on they leave without a copy.</param>
    /// <param name="cancellationToken">Gives up the wait for the disk.</param>
    /// <returns>The length of the piece: 1 byte at least.</returns>
    /// <exception cref="EndOfStreamException">The file ends before: it is shorter than it was.</exception>
    [SupportedOSPlatform("linux")]
    public ValueTask<int> WriteAsync(IRingConnection connection, long offset, long count, int most = Piece, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(most);
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<int>(cancellationToken);
        Direct = (connection as RingConnection)?.Direct;
        ValueTask<int> writing = Write(connection.Output, offset, count, Math.Min(most, Piece), cancellationToken);
        if (!writing.IsCompletedSuccessfully)
            return writing; // what comes next is asked for already
        int length = writing.Result;
        ReadAhead(offset + length, count - length);
        return new ValueTask<int>(length);
    }

    /// <summary>
    /// Writes the next piece of a part of the file, as if it had been read into the memory of <paramref name="writer"/>, and tells its length. <see cref="ReadAhead"/> and a flush are to follow.
    /// </summary>
    internal ValueTask<int> Write(PipeWriter writer, long offset, long count, int most, CancellationToken cancellationToken)
    {
        if (Direct is { } output && OperatingSystem.IsLinux() && count >= WorthSending)
        {
            int length = SystemCache.HeldFrom(Handle, ref Identity, offset, (int)Math.Min(count, most));
            if (length >= WorthSending)
            {
                if (output.TryWriteFile(writer, Handle, offset, length))
                    return new ValueTask<int>(length);
                Direct = null;
            }
        }

        return Read(writer, offset, (int)Math.Min(count, Math.Min(most, ReadSize)), count, cancellationToken);
    }

    private ValueTask<int> Read(PipeWriter writer, long offset, int length, long left, CancellationToken cancellationToken)
    {
        // A file that bypasses the cache is read by whole sectors: into a block of its own, which begins on a page
        Memory<byte> memory = writer.GetMemory(Alignment == 1 ? length : ReadSize);
        if (Alignment == 1)
        {
            memory = memory[..length];
            int read = OperatingSystem.IsLinux() ? SystemCache.Read(Handle, ref Identity, memory.Span, offset) : -1;
            if (read > 0)
            {
                writer.Advance(read);
                return new ValueTask<int>(read);
            }

            if (read == 0)
                return ValueTask.FromException<int>(Shorter());
            if (OperatingSystem.IsLinux())
                StartReadingAhead(offset + length, left - length);
        }

        return Wait(writer, memory, offset, length, isLast: length == left, cancellationToken).AsValueTask();
    }

    private async RingTask<int> Wait(PipeWriter writer, Memory<byte> memory, long offset, int length, bool isLast, CancellationToken cancellationToken)
    {
        RingFile file = File;
        int alignment = file.Alignment;
        int before = (int)(offset & (alignment - 1)); // read with it, and left out
        int read;
        if (alignment == 1)
        {
            read = await file.ReadAsync(offset, memory, cancellationToken);
            if (OperatingSystem.IsLinux())
                SystemCache.WasRead(Identity, offset, read, isLast);
        }
        else if (before == 0 && IsAligned(memory, alignment) && length <= (memory.Length & -alignment))
        {
            read = Math.Min(length, await file.ReadAsync(offset, memory[..((length + alignment - 1) & -alignment)], cancellationToken));
        }
        else
        {
            length = Math.Min(length, ReadSize - before);
            using IoLease lease = await file.ReadAsync(offset - before, (before + length + alignment - 1) & -alignment, cancellationToken);
            read = Math.Clamp(lease.Length - before, 0, length);
            lease.Memory.Slice(Math.Min(before, lease.Length), read).CopyTo(memory);
        }

        if (read == 0)
            throw Shorter();
        writer.Advance(read);
        return read;
    }

    private static unsafe bool IsAligned(Memory<byte> memory, int alignment)
    {
        using System.Buffers.MemoryHandle pinned = memory.Pin();
        return ((nint)pinned.Pointer & (alignment - 1)) == 0;
    }

    private EndOfStreamException Shorter() => new($"'{Path}' ends before the bytes that were to be sent.");

    // ---- What a disk is asked for beforehand ------------------------------------------------------------------

    /// <summary>What the system is asked to read before it is needed. Twice as much brought no more, and half as much less.</summary>
    internal const int Ahead = 1024 * 1024;

    private const int Request = 128 * 1024;

    /// <summary>Up to where it was asked; 0 as long as everything was cached.</summary>
    private long _askedTo;

    /// <summary>
    /// A disk is to be waited for: what the response needs next is asked for meanwhile. The system reads ahead by itself,
    /// by 128 KiB: a disk that takes a while to answer then sends no faster than that much at a time.
    /// </summary>
    [SupportedOSPlatform("linux")]
    internal void StartReadingAhead(long offset, long count)
    {
        if (_askedTo < offset)
            _askedTo = offset;
        ReadAhead(offset, count);
    }

    /// <summary>Goes on so once it started: never past what the response sends.</summary>
    [SupportedOSPlatform("linux")]
    internal void ReadAhead(long offset, long count)
    {
        if (_askedTo == 0)
            return;
        long to = offset + Math.Min(count, Ahead), from = Math.Max(offset, _askedTo);
        if (to <= from || (to - from < Ahead / 2 && to < offset + count))
            return; // enough of it is on its way, or all
        _askedTo = to;
        bool held = false;
        Handle.DangerousAddRef(ref held);

        // Never on a ring's thread: the call reads where the file's bytes are, and may wait for the disk
        ThreadPool.UnsafeQueueUserWorkItem(static asked =>
        {
            // The kernel cuts each request to what the disk takes at once, which may be no more than that
            for (long at = asked.from; at < asked.to; at += Request)
                Linux.posix_fadvise((int)asked.Handle.DangerousGetHandle(), at, Math.Min(Request, asked.to - at), Linux.POSIX_FADV_WILLNEED);
            asked.Handle.DangerousRelease();
        }, (Handle, from, to), preferLocal: false);
    }

    /// <summary>Closes the file, unless the application keeps it. The pieces that wait to be sent keep it open for themselves.</summary>
    public void Dispose()
    {
        if (!_isOurs)
            return;
        _file?.Dispose();
        Handle.Dispose();
    }
}
