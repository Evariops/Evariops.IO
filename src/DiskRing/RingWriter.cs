using System.Buffers;
using System.Runtime.InteropServices;
using System.Threading.Tasks.Sources;

namespace DiskRing;

/// <summary>
/// Sequential write-behind, shaped like a <c>PipeWriter</c>: fill memory with <see cref="GetSpan"/> /
/// <see cref="Advance"/>, every full buffer goes to the device while you fill the next one, and
/// <see cref="FlushAsync"/> applies back-pressure. Unaligned tails are carried over, so any write pattern
/// works on unbuffered files. <see cref="CompleteAsync"/> writes the rest and waits for everything.
/// </summary>
/// <remarks>
/// <para><see cref="GetSpan"/> never blocks: when every buffer is in flight it throws. Await
/// <see cref="FlushAsync"/> (or use <see cref="WriteAsync"/>) between buffers.</para>
/// <para>Linux: a writer that goes past the end of the file extends the file ahead of its writes, by steps of
/// 64 MiB to 1 GiB (fallocate), and sets the final length in <see cref="CompleteAsync"/>. A write that extends a
/// file cannot be issued without blocking, so the kernel hands every one of them to a worker thread; ahead of the
/// end of file they are issued inline (measured: 1.00 to 0.11 punts per write, +31 % to +83 % throughput). After a
/// crash before <see cref="CompleteAsync"/>, the file may end with up to one step of zeros.</para>
/// </remarks>
public sealed class RingWriter : IBufferWriter<byte>, IAsyncDisposable, IOpTarget, IValueTaskSource
{
    private const long MinExtendStep = 64L << 20;
    private const long MaxExtendStep = 1L << 30;

    private readonly RingFile _file;
    private readonly RingThread[] _rings;
    private readonly int _bufferSize;
    private readonly NativeMemoryManager[] _managers;
    private readonly nint _memory;
    private bool _freed;
    private int _nextRing;

    // P4 (Linux): the file is extended ahead of the writes
    private readonly long _start;
    private readonly long _initialLength;
    private long _extendedTo;
    private bool _extendAhead;
    private bool _extended;

    // shared with ring threads, guarded by _gate
    private readonly object _gate = new();
    private readonly int[] _free;
    private int _freeCount;
    private int _inFlight;
    private int _errorHr;
    private long _errorOffset;
    private bool _waitingForBuffer;
    private bool _waitingForDrain;
    private RingCompletionCore _core;
    private readonly QueuedContinuation _carrier;

    // consumer side
    private int _current = -1;
    private int _filled;
    private long _position;
    private bool _completed;

    internal unsafe RingWriter(RingFile file, long offset, int parallelism, int bufferCount, int bufferSize)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(parallelism, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(bufferCount, 2);
        if (bufferSize == 0)
            bufferSize = 1 << 20;
        if (bufferSize < 4096 || (bufferSize & 4095) != 0)
            throw new ArgumentOutOfRangeException(nameof(bufferSize), "bufferSize must be a positive multiple of 4096.");
        file.CheckAligned(offset, 0);

        _file = file;
        _carrier = new QueuedContinuation(this);
        _position = offset;
        _bufferSize = bufferSize;

        RingPool pool = file.Pool;
        RingThread first = pool.RingForCaller();
        parallelism = Math.Min(parallelism, pool.RingCount);
        _rings = new RingThread[parallelism];
        for (int i = 0; i < parallelism; i++)
            _rings[i] = pool.Rings[(first.Index + i) % pool.RingCount];

        _start = offset;
        if (OperatingSystem.IsLinux() && file.Pool.Options.WriterExtendAhead)
        {
            _initialLength = file.Length;
            _extendedTo = _initialLength;
            _extendAhead = true;
        }

        _memory = (nint)LargeBuffers.Allocate((nuint)bufferCount * (nuint)bufferSize);
        _managers = new NativeMemoryManager[bufferCount];
        _free = new int[bufferCount];
        for (int i = bufferCount - 1; i >= 0; i--)
        {
            _managers[i] = new NativeMemoryManager((byte*)Buffer(i), bufferSize);
            _free[_freeCount++] = i;
        }
    }

    /// <summary>File offset of the next byte written.</summary>
    public long Position => _position + _filled;

    /// <summary>The length the file will have once complete (the file itself may already be longer: extended ahead).</summary>
    internal long Length => _extended ? Math.Max(_initialLength, Position) : Math.Max(_file.Length, Position);

    private nint Buffer(int index) => _memory + (nint)index * _bufferSize;

    private Span<byte> BufferSpan(int index) => _managers[index].GetSpan();

    // =============================================================================================
    // IBufferWriter
    // =============================================================================================

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        EnsureSpace(sizeHint);
        return BufferSpan(_current)[_filled..];
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureSpace(sizeHint);
        return _managers[_current].Memory[_filled..];
    }

    public void Advance(int count)
    {
        if (_current < 0 || (uint)count > (uint)(_bufferSize - _filled))
            throw new ArgumentOutOfRangeException(nameof(count));
        _filled += count;
        if (_filled == _bufferSize)
        {
            int buffer = _current;
            _current = -1;
            _filled = 0;
            Issue(buffer, _position, _bufferSize);
            _position += _bufferSize;
        }
    }

    /// <summary>
    /// Back-pressure: completes once a spare buffer is free, so the next <see cref="GetSpan"/> succeeds
    /// whatever its size hint. Synchronous (no allocation, no wait) while the device keeps up.
    /// </summary>
    public ValueTask FlushAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            ThrowIfFailed();
            if (_freeCount > 0)
                return default;
            Arm();
            _waitingForBuffer = true;
        }

        return new ValueTask(this, _core.Version);
    }

    /// <summary>Copies <paramref name="data"/> into the stream, waiting for buffers as needed.</summary>
    public async ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        while (!data.IsEmpty)
        {
            await FlushAsync(cancellationToken);
            int n = CopyIn(data.Span);
            data = data[n..];
        }
    }

    private int CopyIn(ReadOnlySpan<byte> data)
    {
        Span<byte> span = GetSpan();
        int n = Math.Min(span.Length, data.Length);
        data[..n].CopyTo(span);
        Advance(n);
        return n;
    }

    /// <summary>
    /// Writes what is left (zero-padded to the sector size, the padding is then trimmed), waits for every
    /// write and, if asked, makes them durable.
    /// </summary>
    public async ValueTask CompleteAsync(bool flushToDisk = false)
    {
        if (_completed)
            return;
        _completed = true;

        (long end, long paddedEnd, long lengthBefore) = WriteTail();
        try
        {
            await DrainAsync();
            lock (_gate)
                ThrowIfFailed();
        }
        finally
        {
            // the final length: without the padding of the last sector, without what was extended ahead
            if (_extended)
                _file.SetLength(Math.Max(_initialLength, end));
            else if (paddedEnd != end && paddedEnd > lengthBefore)
                _file.SetLength(Math.Max(lengthBefore, end));
        }

        if (flushToDisk)
            await _file.FlushAsync();
    }

    /// <summary>
    /// Linux, before a write that ends at <paramref name="end"/> beyond what was extended: extends the file
    /// (fallocate, size included) by a step that grows with what has been written, from 64 MiB to 1 GiB.
    /// </summary>
    private unsafe void ExtendAhead(long end)
    {
        long step = Math.Clamp(end - _start, MinExtendStep, MaxExtendStep);
        long target = (end + step + (1L << 20) - 1) & ~((1L << 20) - 1);
        if (Interop.Linux.fallocate((int)_file.Handle.DangerousGetHandle(), 0, _extendedTo, target - _extendedTo) != 0)
        {
            _extendAhead = false; // not supported by this file system: writes extend the file one by one
            return;
        }

        _extendedTo = target;
        _extended = true;
    }

    private (long End, long PaddedEnd, long LengthBefore) WriteTail()
    {
        long end = Position;
        long paddedEnd = end;
        long lengthBefore = 0;
        if (_current >= 0)
        {
            int buffer = _current;
            _current = -1;
            if (_filled > 0)
            {
                int ioLength = (_filled + _file.Alignment - 1) & -_file.Alignment;
                BufferSpan(buffer)[_filled..ioLength].Clear();
                paddedEnd = _position + ioLength;
                if (paddedEnd != end)
                    lengthBefore = _file.Length;
                Issue(buffer, _position, ioLength);
            }
            else
            {
                lock (_gate)
                    _free[_freeCount++] = buffer;
            }
        }

        return (end, paddedEnd, lengthBefore);
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await CompleteAsync();
        }
        finally
        {
            FreeIfIdle();
        }
    }

    private unsafe void FreeIfIdle()
    {
        lock (_gate)
        {
            if (_inFlight != 0 || _freed)
                return;
            _freed = true;
        }

        NativeMemory.AlignedFree((void*)_memory);
    }

    // =============================================================================================
    // Plumbing
    // =============================================================================================

    private void EnsureSpace(int sizeHint)
    {
        ObjectDisposedException.ThrowIf(_completed, this);
        if (sizeHint > _bufferSize)
            throw new ArgumentOutOfRangeException(nameof(sizeHint), sizeHint, $"Cannot exceed the writer buffer size ({_bufferSize}).");
        if (_current < 0)
        {
            _current = TakeFree();
            _filled = 0;
        }
        else if (_bufferSize - _filled < Math.Max(sizeHint, 1))
        {
            Rotate();
        }
    }

    // Writes the aligned part of the current buffer and carries the unaligned tail into a fresh one.
    private void Rotate()
    {
        int next = TakeFree(); // throws before any state changes
        int aligned = _filled & -_file.Alignment;
        int tail = _filled - aligned;
        BufferSpan(_current).Slice(aligned, tail).CopyTo(BufferSpan(next));
        int buffer = _current;
        if (aligned > 0)
        {
            Issue(buffer, _position, aligned);
        }
        else
        {
            lock (_gate)
                _free[_freeCount++] = buffer;
        }

        _position += aligned;
        _current = next;
        _filled = tail;
    }

    private int TakeFree()
    {
        lock (_gate)
        {
            ThrowIfFailed();
            if (_freeCount == 0)
                throw new InvalidOperationException("Every writer buffer is in flight: await FlushAsync() before asking for more memory.");
            return _free[--_freeCount];
        }
    }

    private unsafe void Issue(int buffer, long offset, int length)
    {
        if (_extendAhead && offset + length > _extendedTo)
            ExtendAhead(offset + length);
        RingThread ring = _rings[_nextRing];
        _nextRing = _nextRing + 1 == _rings.Length ? 0 : _nextRing + 1;
        bool onRing = ring.IsCurrent;
        IoOp op = onRing ? ring.RentOp() : ring.RentSharedOp();
        op.Kind = OpKind.Write;
        op.File = _file;
        op.Offset = offset;
        op.Length = length;
        op.Address = (byte*)Buffer(buffer);
        op.Target = this;
        op.Tag = buffer;
        lock (_gate)
            _inFlight++;
        if (onRing)
            ring.Issue(op);
        else
            ring.PostOperation(op);
    }

    void IOpTarget.OnOpCompleted(IoOp op)
    {
        int buffer = op.Tag;
        int hr = op.Result;
        bool shortWrite = op.Succeeded && op.Bytes != op.Length;
        long offset = op.Offset;
        op.Ring.Recycle(op);

        bool signal = false;
        lock (_gate)
        {
            _free[_freeCount++] = buffer;
            _inFlight--;
            if ((hr < 0 || shortWrite) && _errorHr == 0)
            {
                _errorHr = hr < 0 ? hr : unchecked((int)0x8007001D); // ERROR_WRITE_FAULT
                _errorOffset = offset;
            }

            if (_waitingForBuffer || (_waitingForDrain && _inFlight == 0))
            {
                _waitingForBuffer = false;
                _waitingForDrain = false;
                signal = true;
            }
        }

        if (signal)
            _core.SetResult(_carrier);
    }

    private ValueTask DrainAsync()
    {
        lock (_gate)
        {
            if (_inFlight == 0)
                return default;
            Arm();
            _waitingForDrain = true;
        }

        return new ValueTask(this, _core.Version);
    }

    /// <summary>Carries the caller's continuation to the thread pool when the ring hands it over.</summary>
    private sealed class QueuedContinuation(RingWriter owner) : IThreadPoolWorkItem
    {
        public void Execute() => owner._core.RunQueued();
    }

    private void Arm()
    {
        _core.Reset();
        RingThread? current = RingThread.Current;
        _core.RunAsynchronously = (current is null || current.Pool != _file.Pool)
            && _file.Pool.Options.ExternalContinuations != ExternalContinuations.Inline;
    }

    private void ThrowIfFailed()
    {
        if (_errorHr != 0)
        {
            int hr = _errorHr;
            _errorHr = 0;
            throw new IoRingException(hr, _errorOffset);
        }
    }

    // A single-ring writer resumes awaiters of that ring inline; with several rings the completion can
    // arrive on any of them, so the awaiter's own ring context is captured instead.
    private RingThread? CompletionOwner => _rings.Length == 1 ? _rings[0] : null;

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(CompletionOwner, continuation, state, token, flags);

    void IValueTaskSource.GetResult(short token)
    {
        _core.Validate(token);
        _core.ThrowIfFailed();
    }
}
