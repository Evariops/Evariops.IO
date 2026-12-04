using System.Runtime.CompilerServices;

namespace DiskRing;

/// <summary>
/// A <see cref="Stream"/> over a <see cref="RingFile"/>, for code that consumes streams: <c>CopyToAsync</c>,
/// hashing, serializers, compression, HTTP responses. A read stream keeps a window of sequential reads in
/// flight (like <see cref="RingFile.ScanAsync"/>) and can seek; a write stream writes behind (like
/// <see cref="RingWriter"/>) and is forward-only.
/// </summary>
/// <remarks>
/// <para>Async only: <c>Read</c>, <c>Write</c> and <c>CopyTo</c> throw <see cref="NotSupportedException"/>.
/// <see cref="CopyToAsync(Stream, int, CancellationToken)"/> hands the ring buffers to the destination
/// without an intermediate copy.</para>
/// <para>Its awaits keep the caller's context on purpose: on a ring thread the stream then stays on the ring
/// (a continuation without a context that completes on a ring thread is sent to the thread pool by the runtime).</para>
/// <para>A write stream writes each buffer once it is full and the last, partial one when it is disposed:
/// <see cref="FlushAsync(CancellationToken)"/> only waits for buffer space (back-pressure).</para>
/// <para>Close it with <c>await using</c> (<see cref="DisposeAsync"/>). Closing waits for operations in flight,
/// and this library never blocks a thread on them: <c>Dispose</c> and <c>Close</c> throw
/// <see cref="NotSupportedException"/> on a stream that is still open. A wrapper that closes its stream
/// synchronously (<see cref="StreamReader"/>, <see cref="BinaryWriter"/>...) must be created with
/// <c>leaveOpen: true</c>.</para>
/// </remarks>
#pragma warning disable RS0027 // overloads are dictated by Stream
public sealed class RingStream : Stream
{
    private readonly RingFile _file;
    private readonly bool _ownsFile;
    private readonly int _chunkSize;
    private readonly RingWriter? _writer;
    private bool _disposed;

    // read side: _blocks yields blocks from the current position; _stale is a window abandoned by a seek
    private long _position;
    private BlockEnumerator? _blocks;
    private BlockEnumerator? _stale;
    private ReadOnlyMemory<byte> _block;   // current block (borrowed from the ring until the next block)
    private long _blockOffset;
    private ReadOnlyMemory<byte> _rest;    // unread part of _block

    private RingStream(RingFile file, bool ownsFile, long offset, int chunkSize, RingWriter? writer)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        _file = file;
        _ownsFile = ownsFile;
        _position = offset;
        _chunkSize = chunkSize;
        _writer = writer;
    }

    internal static RingStream ForReading(RingFile file, long offset, int chunkSize, bool ownsFile)
    {
        if (chunkSize < 0 || (chunkSize & file.AlignmentMask) != 0 || chunkSize > ScanWindow.MaxChunk)
            throw new ArgumentOutOfRangeException(nameof(chunkSize), chunkSize, $"chunkSize must be a multiple of {file.Alignment}, at most {ScanWindow.MaxChunk}.");
        return new RingStream(file, ownsFile, offset, chunkSize, writer: null);
    }

    internal static RingStream ForWriting(RingFile file, long offset, int parallelism, int bufferCount, int bufferSize, bool ownsFile) =>
        new(file, ownsFile, offset, 0, file.CreateWriter(offset, parallelism, bufferCount, bufferSize));

    /// <summary>Opens a file for sequential reading; the stream owns the file.</summary>
    /// <param name="path">File to read.</param>
    /// <param name="options">How the file is opened (default: unbuffered).</param>
    /// <param name="pool">Rings that run the reads (default: <see cref="RingPool.Shared"/>).</param>
    public static RingStream OpenRead(string path, RingFileOptions options = RingFileOptions.Unbuffered, RingPool? pool = null) =>
        ForReading(RingFile.Open(path, FileMode.Open, FileAccess.Read, FileShare.Read, options, pool), 0, 0, ownsFile: true);

    /// <summary>Creates (or overwrites) a file for sequential writing; the stream owns the file.</summary>
    /// <param name="path">File to write.</param>
    /// <param name="mode">How to open it: <see cref="FileMode.Create"/> replaces an existing file.</param>
    /// <param name="options">How the file is opened (default: unbuffered).</param>
    /// <param name="pool">Rings that run the writes (default: <see cref="RingPool.Shared"/>).</param>
    public static RingStream OpenWrite(string path, FileMode mode = FileMode.Create, RingFileOptions options = RingFileOptions.Unbuffered, RingPool? pool = null)
    {
        RingFile file = RingFile.Open(path, mode, FileAccess.ReadWrite, share: null, options, pool);
        try
        {
            return ForWriting(file, 0, 2, 8, 0, ownsFile: true);
        }
        catch
        {
            file.Dispose();
            throw;
        }
    }

    /// <summary>The file read or written.</summary>
    public RingFile File => _file;

    /// <summary>True for a stream opened for reading, until it is disposed.</summary>
    public override bool CanRead => _writer is null && !_disposed;

    /// <summary>True for a stream opened for reading, until it is disposed.</summary>
    public override bool CanSeek => _writer is null && !_disposed;

    /// <summary>True for a stream opened for writing, until it is disposed.</summary>
    public override bool CanWrite => _writer is not null && !_disposed;

    /// <summary>The file's length; for a write stream, what was written so far.</summary>
    public override long Length
    {
        get
        {
            ThrowIfDisposed();
            return _writer is null ? _file.Length : _writer.Length;
        }
    }

    /// <summary>The position in the file. Seeking a read stream inside the current block costs no I/O.</summary>
    public override long Position
    {
        get => _writer?.Position ?? _position;
        set
        {
            ThrowIfNotSeekable();
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            if (!_block.IsEmpty && value >= _blockOffset && value <= _blockOffset + _block.Length)
                _rest = _block[(int)(value - _blockOffset)..]; // inside the current block: no I/O
            else
                Retire();
            _position = value;
        }
    }

    /// <summary>Moves the position of a read stream.</summary>
    public override long Seek(long offset, SeekOrigin origin)
    {
        ThrowIfNotSeekable();
        long target = origin switch
        {
            SeekOrigin.Begin => offset,
            SeekOrigin.Current => _position + offset,
            SeekOrigin.End => _file.Length + offset,
            _ => throw new ArgumentOutOfRangeException(nameof(origin)),
        };
        Position = target;
        return target;
    }

    // =============================================================================================
    // Reading
    // =============================================================================================

    /// <summary>Copies the next bytes into <paramref name="buffer"/>; the read-ahead keeps the next blocks in flight.</summary>
    public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ThrowIfNotReadable();
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<int>(cancellationToken);
        if (!_rest.IsEmpty || buffer.IsEmpty)
            return new ValueTask<int>(CopyOut(buffer.Span));
        return ReadBlockAsync(buffer, cancellationToken);
    }

    /// <inheritdoc/>
    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    // Pooled state machines: a read that crosses into a block not ready yet allocated two of them
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<int> ReadBlockAsync(Memory<byte> buffer, CancellationToken cancellationToken)
    {
        if (!await NextBlockAsync(cancellationToken))
            return 0;
        return CopyOut(buffer.Span);
    }

    /// <summary>Copies the rest of the stream to <paramref name="destination"/>, straight from the ring buffers.</summary>
    public override async Task CopyToAsync(Stream destination, int bufferSize, CancellationToken cancellationToken)
    {
        ValidateCopyToArguments(destination, bufferSize);
        ThrowIfNotReadable();
        while (!_rest.IsEmpty || await NextBlockAsync(cancellationToken))
        {
            ReadOnlyMemory<byte> chunk = _rest;
            _rest = default;
            _position += chunk.Length;
            await destination.WriteAsync(chunk, cancellationToken);
        }
    }

    private int CopyOut(Span<byte> destination)
    {
        int n = Math.Min(_rest.Length, destination.Length);
        _rest.Span[..n].CopyTo(destination);
        _rest = _rest[n..];
        _position += n;
        return n;
    }

    /// <summary>Moves to the block that holds <see cref="_position"/>; false at the end of the file.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> NextBlockAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        while (true)
        {
            if (_blocks is null)
            {
                if (_stale is { } stale)
                {
                    _stale = null;
                    await stale.DisposeAsync();
                }

                long length = _file.Length; // one system call: the scan is given its range rather than asking again
                if (_position >= length)
                    return false;
                long start = _position & ~_file.AlignmentMask;
                _blocks = _file.ScanAsync(start, length - start, _chunkSize).GetAsyncEnumerator();
            }

            _block = default;
            if (!await _blocks.MoveNextAsync())
            {
                Retire(); // the file may grow: the next read looks at its length again
                return false;
            }

            IoBlock block = _blocks.Current;
            long skip = _position - block.Offset; // > 0 only for the first block after a seek
            if (skip >= block.Length)
                continue;
            _block = block.Memory;
            _blockOffset = block.Offset;
            _rest = _block[(int)skip..];
            return true;
        }
    }

    /// <summary>Abandons the read-ahead window; it is disposed at the next read (or with the stream).</summary>
    private void Retire()
    {
        if (_blocks is not null)
        {
            _stale = _blocks; // at most one: a new window is only opened after the stale one is disposed
            _blocks = null;
        }

        _block = default;
        _rest = default;
    }

    // =============================================================================================
    // Writing
    // =============================================================================================

    /// <summary>Copies <paramref name="buffer"/> into the write-behind buffers; waits only when they are all in flight.</summary>
    public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ThrowIfNotWritable();
        return _writer!.WriteAsync(buffer, cancellationToken);
    }

    /// <inheritdoc/>
    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    /// <summary>Waits until the next write can be buffered. Data reaches the file buffer by buffer, the rest at dispose.</summary>
    public override Task FlushAsync(CancellationToken cancellationToken)
    {
        ThrowIfDisposed();
        return _writer is null ? Task.CompletedTask : _writer.FlushAsync(cancellationToken).AsTask();
    }

    // =============================================================================================
    // Synchronous members: not supported (async only)
    // =============================================================================================

    /// <summary>Not supported: RingStream is asynchronous only (throws <see cref="NotSupportedException"/>).</summary>
    public override int Read(byte[] buffer, int offset, int count) => throw AsyncOnly();

    /// <summary>Not supported: RingStream is asynchronous only (throws <see cref="NotSupportedException"/>).</summary>
    public override int Read(Span<byte> buffer) => throw AsyncOnly();

    /// <summary>Not supported: RingStream is asynchronous only (throws <see cref="NotSupportedException"/>).</summary>
    public override int ReadByte() => throw AsyncOnly();

    /// <summary>Not supported: RingStream is asynchronous only (throws <see cref="NotSupportedException"/>).</summary>
    public override void Write(byte[] buffer, int offset, int count) => throw AsyncOnly();

    /// <summary>Not supported: RingStream is asynchronous only (throws <see cref="NotSupportedException"/>).</summary>
    public override void Write(ReadOnlySpan<byte> buffer) => throw AsyncOnly();

    /// <summary>Not supported: RingStream is asynchronous only (throws <see cref="NotSupportedException"/>).</summary>
    public override void WriteByte(byte value) => throw AsyncOnly();

    /// <summary>Not supported: RingStream is asynchronous only (throws <see cref="NotSupportedException"/>). Use CopyToAsync.</summary>
    public override void CopyTo(Stream destination, int bufferSize) => throw AsyncOnly();

    /// <summary>Does nothing: buffers are written as they fill (see <see cref="FlushAsync(CancellationToken)"/>).</summary>
    public override void Flush()
    {
        // nothing to do synchronously: buffers are written as they fill (see FlushAsync)
    }

    /// <summary>Not supported: use <see cref="RingFile.SetLength"/>.</summary>
    public override void SetLength(long value) => throw new NotSupportedException("Use RingFile.SetLength.");

    private static NotSupportedException AsyncOnly() =>
        new("RingStream is asynchronous only: use ReadAsync, WriteAsync or CopyToAsync.");

    // =============================================================================================
    // Lifetime
    // =============================================================================================

    /// <summary>Writes what is buffered (write stream), stops the read-ahead (read stream) and closes the file when the stream owns it.</summary>
    public override async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;
        _disposed = true;
        try
        {
            if (_writer is not null)
                await _writer.DisposeAsync();
            Retire();
            if (_stale is { } stale)
            {
                _stale = null;
                await stale.DisposeAsync();
            }
        }
        finally
        {
            if (_ownsFile)
                _file.Dispose();
        }
    }

    /// <summary>
    /// Not supported on an open stream: closing waits for operations in flight, which is asynchronous work.
    /// Use <see cref="DisposeAsync"/> (<c>await using</c>). After it, this does nothing.
    /// </summary>
    protected override void Dispose(bool disposing)
    {
        if (disposing && !_disposed)
            throw new NotSupportedException("RingStream is asynchronous only: close it with DisposeAsync (await using).");
        base.Dispose(disposing);
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed, this);

    private void ThrowIfNotReadable()
    {
        ThrowIfDisposed();
        if (_writer is not null)
            throw new NotSupportedException("This RingStream was created for writing.");
    }

    private void ThrowIfNotWritable()
    {
        ThrowIfDisposed();
        if (_writer is null)
            throw new NotSupportedException("This RingStream was created for reading.");
    }

    private void ThrowIfNotSeekable()
    {
        ThrowIfDisposed();
        if (_writer is not null)
            throw new NotSupportedException("A write RingStream is forward-only.");
    }
}
