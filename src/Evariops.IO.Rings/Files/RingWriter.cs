using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings;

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
/// end of file they are issued inline (docs/rings/design.md). After a
/// crash before <see cref="CompleteAsync"/>, the file may end with up to one step of zeros. The final length keeps what
/// the other writers and writes of the same <see cref="RingFile"/> put beyond this writer's end; what another handle
/// writes there meanwhile may be cut.</para>
/// <para>A write that fails makes the writer fail for good: what it held is lost, so every later call reports it, and the
/// file must not be taken for complete.</para>
/// </remarks>
public sealed class RingWriter : IBufferWriter<byte>, IAsyncDisposable, IOpTarget
{
    private const long MinExtendStep = 64L << 20;
    private const long MaxExtendStep = 1L << 30;

    private readonly RingFile _file;
    private readonly RingThread[] _rings;
    private readonly int _bufferSize;
    private readonly WriterMemory[] _managers;
    private readonly nint _memory;
    private readonly long _nativeBytes; // counted in the pool's native memory until freed
    private int _freed;
    private int _nextRing;

    // Linux: the file is extended ahead of the writes, by its rings (Allocate). The producer's
    private readonly long _start;
    private readonly long _initialLength;
    private long _extendedTo;  // up to there, or about to be...
    private long _readyTo;     // ... and up to there for sure: a write beyond waits
    private readonly long _extendsUpTo; // the size that a file of this process may have (RLIMIT_FSIZE)
    private bool _extendAhead;
    private bool _extended;

    // Between the producer and the ring that extends: the writes that wait for it, the last on top, or null; or this mark, and none waits. Only the producer takes the mark away, as it asks for an extension, and only that ring
    // puts it back, as it has extended the file, and issues them
    private static readonly RingWorkItem s_notExtending = new Mark();
    private RingWorkItem? _held = s_notExtending;
    private volatile bool _cannotExtend;

    private sealed class Mark : RingWorkItem
    {
        public override void Execute()
        {
        }
    }

    // Shared with the ring threads that complete the writes (several with parallelism), without a lock: the producer
    // takes free buffers (it alone clears bits), completions give them back (they only set bits).
    private const int WaitBuffer = 1, WaitDrain = 2;
    private readonly long[] _freeBits;   // one bit per free buffer
    private int _inFlight;
    private WriteError? _error;          // the first failure: the writer's for good
    private int _waiting;                // 0, WaitBuffer or WaitDrain: published by the producer, taken back by whoever wakes it
    private RingCompletionCore _core;
    private readonly QueuedContinuation _carrier;

    private sealed class WriteError(int hr, long offset, bool isRefused = false)
    {
        public readonly bool IsRefused = isRefused; // the file or its pool was disposed of before it was issued
        public readonly int Hr = hr;
        public readonly long Offset = offset;
    }

    // consumer side
    private int _current = -1;
    private int _filled;
    private long _position;
    private CancellationToken _waitToken; // of the wait for a buffer, when it has one
    private int _cancelled;
    private bool _completed;
    private int _ended;       // its last write is over, and the file cut: nothing uses its buffers any more
    private int _disposed;
    private bool _flushed;
    private bool _reported;   // its caller has seen the failure: disposing does not throw it again
    private Exception? _failure; // the completion failed otherwise than by a write (its last sector, its flush)

    internal RingWriter(RingFile file, long offset, int parallelism, int bufferCount, int bufferSize)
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
        int start = first.Index % pool.RingCount; // code rings are numbered after the service rings
        for (int i = 0; i < parallelism; i++) // the rings of the caller's group: code that lives on a ring writes through code rings
            _rings[i] = first.IsCodeRing ? pool.CodeRing((start + i) % pool.RingCount) : pool.ServiceRing((start + i) % pool.RingCount);

        _start = offset;
        _nativeBytes = (long)bufferCount * bufferSize;
        pool.AddNativeBytes(_nativeBytes);
        _memory = LargeBuffers.Allocate((nuint)_nativeBytes); // after its count: the finalizer takes both back
        _managers = new WriterMemory[bufferCount];
        _freeBits = new long[(bufferCount + 63) / 64];
        for (int i = 0; i < bufferCount; i++)
        {
            _managers[i] = new WriterMemory(this, i);
            _freeBits[i >> 6] |= 1L << (i & 63);
        }

        try
        {
            _initialLength = file.AddWriter(); // last: nothing after it can fail
        }
        catch
        {
            FreeIfIdle(); // the file was closed meanwhile
            throw;
        }

        if (OperatingSystem.IsLinux() && file.Pool.Options.WriterExtendAhead)
        {
            // From where it writes: from the end of the file, 2 MiB written at 256 MiB of an empty one took 258 MiB of the disk
            _extendedTo = _readyTo = Math.Max(_initialLength, offset);
            _extendAhead = true;
            _extendsUpTo = Interop.Linux.getrlimit(Interop.Linux.RLIMIT_FSIZE, out Interop.RLimit limit) == 0 ? (long)Math.Min(limit.rlim_cur, long.MaxValue) : long.MaxValue;
        }
    }

    /// <summary>Whether the file was extended ahead of the writes (tests).</summary>
    internal bool ExtendsAhead => _extended && !_cannotExtend;

    /// <summary>File offset of the next byte written.</summary>
    public long Position => _position + _filled;

    /// <summary>The length the file will have once complete (the file itself may already be longer: extended ahead).</summary>
    internal long Length => _extended ? Math.Max(_initialLength, Position) : Math.Max(_file.Length, Position);

    private nint Buffer(int index) => _memory + (nint)index * _bufferSize;

    private Span<byte> BufferSpan(int index)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _freed) != 0, this);
        return RawMemory.Span(Buffer(index), _bufferSize);
    }

    /// <summary>One of its buffers. Kept once the writer is disposed, it throws: that memory is the system's again.</summary>
    private sealed class WriterMemory(RingWriter writer, int index) : MemoryManager<byte>
    {
        public override Span<byte> GetSpan() => writer.BufferSpan(index);

        public override MemoryHandle Pin(int elementIndex = 0)
        {
            _ = writer.BufferSpan(index)[elementIndex..];
            return RawMemory.Pin(writer.Buffer(index) + elementIndex, this);
        }

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }

    // =============================================================================================
    // IBufferWriter
    // =============================================================================================

    /// <inheritdoc/>
    public Span<byte> GetSpan(int sizeHint = 0)
    {
        EnsureSpace(sizeHint);
        return BufferSpan(_current)[_filled..];
    }

    /// <inheritdoc/>
    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureSpace(sizeHint);
        return _managers[_current].Memory[_filled..];
    }

    /// <inheritdoc/>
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
            Issue(buffer, _position, _bufferSize, _bufferSize);
            _position += _bufferSize;
        }
    }

    /// <summary>
    /// Back-pressure: completes once a spare buffer is free, so the next <see cref="GetSpan"/> succeeds
    /// whatever its size hint. Synchronous (no allocation, no wait) while the device keeps up. A cancelled wait leaves the writer
    /// as it was: what was given to it is written.
    /// </summary>
    public ValueTask FlushAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ThrowIfFailed();
        if (HasFreeBuffer)
            return default;
        return cancellationToken.CanBeCanceled ? WaitCancellable(cancellationToken) : Wait(WaitBuffer);
    }

    [System.Runtime.CompilerServices.AsyncMethodBuilder(typeof(System.Runtime.CompilerServices.PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask WaitCancellable(CancellationToken cancellationToken)
    {
        _waitToken = cancellationToken;
        ValueTask wait = Wait(WaitBuffer);
        try
        {
            using (cancellationToken.UnsafeRegister(static s => ((RingWriter)s!).CancelWait(), this)) // over before the next wait begins
                await wait;
        }
        finally
        {
            Volatile.Write(ref _cancelled, 0);
        }
    }

    private void CancelWait()
    {
        Interlocked.Exchange(ref _cancelled, 1); // before the wait is read: a ring that gives back a wake-up taken for nothing reads it after
        WakeProducer();
    }

    /// <summary>Copies <paramref name="data"/> into the stream, waiting for buffers as needed.</summary>
    [System.Runtime.CompilerServices.AsyncMethodBuilder(typeof(System.Runtime.CompilerServices.PoolingAsyncValueTaskMethodBuilder))]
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
    /// write and, if asked, makes them durable. Called again, it reports the same failure, or flushes if it had not.
    /// </summary>
    /// <remarks>
    /// An unbuffered file is written by whole sectors. When the last one holds data beyond this writer's end, that data is
    /// read back and kept: the file must then be open for reading.
    /// </remarks>
    public async ValueTask CompleteAsync(bool flushToDisk = false)
    {
        if (!_completed)
        {
            _core.ThrowIfAwaited(); // a write waits for a buffer: it has more to give
            _completed = true;
            bool padded = false;
            try
            {
                try
                {
                    padded = await WriteTailAsync();
                }
                finally
                {
                    await DrainAsync(); // even when the tail failed: the writes in flight use the buffers
                }
            }
            catch (Exception e)
            {
                _failure ??= e;
            }

            try
            {
                await _file.RemoveWriterAsync(cut: _extended || padded); // without the padding of the last sector, nor what was extended ahead
            }
            catch (Exception e)
            {
                _failure ??= e; // the file keeps zeros after its data: every call says so, as for a write that failed
            }

            Interlocked.Exchange(ref _ended, 1);
            if (Volatile.Read(ref _disposed) != 0)
                FreeIfIdle(); // disposed meanwhile, by another caller, which found writes in flight and left its buffers to nobody
        }

        ThrowIfFailed();
        if (flushToDisk && !_flushed)
        {
            try
            {
                await _file.FlushAsync();
                _flushed = true;
            }
            catch (Exception e)
            {
                // The system may report a lost write to one flush only: a second one that succeeds would prove nothing
                _failure = e;
                ThrowIfFailed();
            }
        }
    }

    /// <summary>
    /// Linux, before a write that ends at <paramref name="end"/>: whether the file is being extended, for that write or for those to come. By a step that grows with what has been written, from 64 MiB to 1 GiB, and before the
    /// last one is used up: only the first writes wait for it.
    /// </summary>
    private bool IsExtending(long end)
    {
        if (Volatile.Read(ref _held) != s_notExtending)
            return true;
        _readyTo = _extendedTo;
        if (!_extendAhead || _completed || end <= _extendedTo - (_extended ? 2 * _nativeBytes : 0)) // not for the last write: nothing follows it that the step would serve
            return false;
        long step = Math.Clamp(end - _start, MinExtendStep, MaxExtendStep), unit = 1L << 20;
        long target = Math.Min((Math.Max(end, _extendedTo) + step + unit - 1) & -unit, _extendsUpTo); // past that size, the kernel would end the process (SIGXFSZ)
        if (_cannotExtend || target <= _extendedTo)
        {
            _extendAhead = false; // not supported by this file system, no room, or no larger a file: writes extend it one by one
            return false;
        }

        // By the ring, which goes on meanwhile: a file system that is frozen for a snapshot holds whoever asks for this (RingFile.CutAtAsync)
        RingThread ring = _rings[_nextRing];
        bool onRing = ring.IsCurrent;
        IoOp op = onRing ? ring.RentOp() : ring.RentSharedOp();
        op.Bind(_file, OpKind.Allocate, _extendedTo, 0);
        op.End = target;
        op.Target = this;
        _file.NoteExtended(target);
        Volatile.Write(ref _held, null);
        Interlocked.Increment(ref _inFlight);
        if (!ring.Accept(op, onRing))
        {
            Interlocked.Decrement(ref _inFlight);
            Volatile.Write(ref _held, s_notExtending);
            _extendAhead = false; // disposed: the write that follows is refused
            return false;
        }

        (_extendedTo, _extended) = (target, true); // a failure half-way may have made it longer too
        return true;
    }

    /// <summary>The producer: has a write wait for the extension under way. False when that is over.</summary>
    private bool Hold(IoOp op)
    {
        RingWorkItem? head = Volatile.Read(ref _held);
        while (head != s_notExtending)
        {
            op.NextInInbox = head;
            RingWorkItem? seen = Interlocked.CompareExchange(ref _held, op, head);
            if (seen == head)
                return true;
            head = seen;
        }

        op.NextInInbox = null;
        return false;
    }

    /// <summary>A ring thread: the file is extended, or cannot be. The writes that waited are issued, in order.</summary>
    private void Extended(bool isDone)
    {
        if (!isDone)
            _cannotExtend = true;
        RingWorkItem? held = Interlocked.Exchange(ref _held, s_notExtending), first = null;
        while (held is not null)
        {
            RingWorkItem? next = held.NextInInbox;
            held.NextInInbox = first;
            first = held;
            held = next;
        }

        while (first is not null)
        {
            var op = (IoOp)first;
            first = op.NextInInbox;
            op.NextInInbox = null;
            (int buffer, long offset) = (op.Tag, op.Offset);
            if (op.Ring.Accept(op, op.Ring.IsCurrent))
                continue;
            Interlocked.CompareExchange(ref _error, new WriteError(IoOp.StatusPoolDisposed, offset, isRefused: true), null);
            ReturnBuffer(buffer);
            Interlocked.Decrement(ref _inFlight);
        }
    }

    /// <summary>Issues what is left. True when the last sector was padded beyond the end of the data.</summary>
    private async ValueTask<bool> WriteTailAsync()
    {
        int buffer = _current;
        if (buffer < 0)
            return false;
        _current = -1;
        if (_filled == 0 || Volatile.Read(ref _error) is not null)
        {
            ReturnBuffer(buffer);
            return false;
        }

        int length = (_filled + _file.Alignment - 1) & -_file.Alignment;
        if (length != _filled)
        {
            BufferSpan(buffer)[_filled..length].Clear();
            if (_file.HoldsDataBeyond(Position))
                await KeepRestOfSectorAsync(buffer, length);
            _file.NoteExtended(_position + length);
        }

        Issue(buffer, _position, length, data: _filled);
        return length != _filled;
    }

    // The end of the data falls inside the file: the rest of its last sector, written with it, is what the file holds there.
    // Written as zeros, it erased up to a sector of data after the writer's end.
    private async ValueTask KeepRestOfSectorAsync(int buffer, int length)
    {
        int sector = length - _file.Alignment;
        long offset = _position + sector;
        await DrainAsync(); // this writer may have written there, and a buffer is needed
        ThrowIfFailed();
        int spare = TakeFree();
        try
        {
            int read;
            try
            {
                read = await _file.ReadAsync(offset, _managers[spare].Memory[.._file.Alignment]);
            }
            catch (IoRingException e)
            {
                throw new IOException($"The writer ends at {Position}, inside a sector of '{_file.Path}' that holds data beyond it, and that sector cannot be read back: open the file for reading too, or end the writer on a multiple of {_file.Alignment}.", e);
            }

            int filled = _filled - sector;
            if (read > filled)
                BufferSpan(spare)[filled..read].CopyTo(BufferSpan(buffer)[_filled..]);
        }
        finally
        {
            ReturnBuffer(spare);
        }
    }

    /// <summary>Completes the writer if <see cref="CompleteAsync"/> was not called, then frees its buffers.</summary>
    public async ValueTask DisposeAsync()
    {
        bool known = _reported;
        try
        {
            await CompleteAsync();
        }
        catch (Exception) when (known)
        {
            // its caller has it already: thrown again here, it would hide what an await using is unwinding
        }
        finally
        {
            Interlocked.Exchange(ref _disposed, 1);
            if (Volatile.Read(ref _ended) != 0)
                FreeIfIdle();
        }
    }

    /// <summary>A writer that was forgotten: its file keeps what was written, and may keep zeros after it. Its writes in flight keep it alive.</summary>
    ~RingWriter()
    {
        if (_memory != 0) // the constructor went that far
            FreeIfIdle();
    }

    private void FreeIfIdle()
    {
        if (Volatile.Read(ref _inFlight) != 0 || Interlocked.Exchange(ref _freed, 1) != 0)
            return;
        LargeBuffers.Free(_memory, (nuint)_nativeBytes);
        _file.Pool.AddNativeBytes(-_nativeBytes);
        GC.SuppressFinalize(this);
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
            if (_bufferSize - _filled < sizeHint) // what is left of an unaligned end stays in front
                throw new ArgumentOutOfRangeException(nameof(sizeHint), sizeHint, $"Cannot exceed the writer buffer size ({_bufferSize}) less the {_filled} bytes of a sector not complete yet.");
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
            Issue(buffer, _position, aligned, aligned);
        }
        else
        {
            ReturnBuffer(buffer);
        }

        _position += aligned;
        _current = next;
        _filled = tail;
    }

    /// <summary>Producer: takes a free buffer. Completions only set bits, so a failed exchange means one more is free.</summary>
    private int TakeFree()
    {
        ThrowIfFailed();
        long[] words = _freeBits;
        for (int w = 0; w < words.Length; w++)
        {
            long bits = Volatile.Read(ref words[w]);
            while (bits != 0)
            {
                long taken = bits & (bits - 1); // the lowest free buffer
                long seen = Interlocked.CompareExchange(ref words[w], taken, bits);
                if (seen == bits)
                    return w * 64 + BitOperations.TrailingZeroCount(bits);
                bits = seen;
            }
        }

        throw new InvalidOperationException("Every writer buffer is in flight: await FlushAsync() before asking for more memory.");
    }

    private void ReturnBuffer(int buffer) => Interlocked.Or(ref _freeBits[buffer >> 6], 1L << (buffer & 63));

    private bool HasFreeBuffer
    {
        get
        {
            foreach (ref long word in _freeBits.AsSpan())
            {
                if (Volatile.Read(ref word) != 0)
                    return true;
            }

            return false;
        }
    }

    /// <summary>Issues a write of <paramref name="length"/> bytes, of which <paramref name="data"/> are not padding.</summary>
    private void Issue(int buffer, long offset, int length, int data)
    {
        _file.NoteWrite(offset + data);
        bool isExtending = IsExtending(offset + length);
        RingThread ring = _rings[_nextRing];
        _nextRing = _nextRing + 1 == _rings.Length ? 0 : _nextRing + 1;
        bool onRing = ring.IsCurrent;
        IoOp op = onRing ? ring.RentOp() : ring.RentSharedOp();
        op.Bind(_file, OpKind.Write, offset, length);
        op.Address = Buffer(buffer);
        op.Target = this;
        op.Tag = buffer;
        op.End = offset + data;
        Interlocked.Increment(ref _inFlight);
        if (isExtending && offset + length > _readyTo && Hold(op))
            return;
        if (!ring.Accept(op, onRing))
        {
            Interlocked.Decrement(ref _inFlight);
            ReturnBuffer(buffer);
            ThrowRefused();
        }
    }

    // Kept, as the failure of a write: what the buffer held is lost
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowRefused()
    {
        try
        {
            _file.ThrowNotAccepted();
        }
        catch (ObjectDisposedException e)
        {
            _failure ??= e;
            _reported = true;
            throw;
        }
    }

    /// <summary>A ring thread (any of the writer's rings): a write completed.</summary>
    void IOpTarget.OnOpCompleted(IoOp op)
    {
        if (op.Kind == OpKind.Allocate)
        {
            bool isDone = op.Succeeded;
            op.Ring.Recycle(op);
            Extended(isDone);
            Interlocked.Decrement(ref _inFlight);
            WakeProducer();
            return;
        }

        int buffer = op.Tag;
        int hr = op.Result;
        bool shortWrite = op.Succeeded && op.Bytes != op.Length;
        long offset = op.Offset;
        op.Ring.Recycle(op);

        if (hr < 0 || shortWrite)
            Interlocked.CompareExchange(ref _error, new WriteError(hr < 0 ? hr : unchecked((int)0x8007001D) /* ERROR_WRITE_FAULT */, offset), null);
        ReturnBuffer(buffer);
        Interlocked.Decrement(ref _inFlight);
        WakeProducer();
    }

    /// <summary>
    /// A ring thread, after it gave a buffer back, or any thread, once the wait is cancelled (both writes above are full fences before the wait is read; the
    /// producer publishes its wait before it looks at the buffers and at _inFlight again). The wake-up is decided
    /// once it is owned: whoever turns _waiting back to 0 holds the producer parked, so what it reads then is exact.
    /// A view taken before is not: the producer may have taken the buffer this completion gave back, and be waiting
    /// for the next one (replayed by LockFreeRaceTests).
    /// </summary>
    private void WakeProducer()
    {
        while (true)
        {
            int waiting = Volatile.Read(ref _waiting);
            if (waiting == 0 || !(Ready(waiting) || IsCancelled(waiting)))
                return;
            RaceWindow.At(RaceWindow.WriterWake);
            if (Interlocked.CompareExchange(ref _waiting, 0, waiting) != waiting)
                return; // the producer took its own wake-up, or another completion owns it (and looks after this one's buffer)
            if (Ready(waiting))
            {
                _core.SetResult(_carrier);
                RaceWindow.At(RaceWindow.WriterWoken);
                return;
            }

            if (IsCancelled(waiting)) // asked again, now that the wait is owned: before, it may have been said of the one before this
            {
                _core.SetException(new OperationCanceledException(_waitToken), _carrier);
                return;
            }

            // Taken for nothing: given back (a full fence), then looked at again, for what came back meanwhile
            Interlocked.Exchange(ref _waiting, waiting);
        }
    }

    private bool IsCancelled(int waiting) => waiting == WaitBuffer && Volatile.Read(ref _cancelled) != 0;

    private bool Ready(int waiting) => waiting == WaitBuffer ? HasFreeBuffer : Volatile.Read(ref _inFlight) == 0;

    private ValueTask DrainAsync() => Volatile.Read(ref _inFlight) == 0 ? default : Wait(WaitDrain);

    /// <summary>Producer: waits for a free buffer or for every write, unless it came while the wait was being published.</summary>
    private ValueTask Wait(int reason)
    {
        Arm();
        short version = _core.Version;
        Interlocked.Exchange(ref _waiting, reason);
        RaceWindow.At(RaceWindow.WriterWaitPublished);
        if (Ready(reason) && Interlocked.CompareExchange(ref _waiting, 0, reason) == reason)
            return default; // nobody will signal: the core stays unused
        return new ValueTask(_carrier, version);
    }

    /// <summary>
    /// The awaitable of the producer's waits, which also carries its continuation to the thread pool when the ring
    /// hands it over. A private object rather than the writer itself: the writer is public, and a public
    /// <see cref="IValueTaskSource"/> would let any code complete or observe its waits.
    /// </summary>
    private sealed class QueuedContinuation(RingWriter owner) : IPoolCarrier, IValueTaskSource
    {
        private IPoolCarrier? _nextCaptive;

        public ref IPoolCarrier? NextCaptive => ref _nextCaptive;

        public void Execute() => owner._core.RunQueued();

        public ValueTaskSourceStatus GetStatus(short token) => owner._core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            owner._core.OnCompleted(owner.CompletionOwner, this, continuation, state, token, flags);

        public void GetResult(short token)
        {
            owner._core.Validate(token);
            owner._core.ThrowIfFailed();
        }
    }

    private void Arm()
    {
        _core.Rearm();
        RingThread? current = RingThread.Current;
        _core.RunAsynchronously = (current is null || current.Pool != _file.Pool)
            && _file.Pool.Options.ExternalContinuations != ExternalContinuations.Inline;
    }

    /// <summary>
    /// Reports the failure of a write, at every call from then on: the buffer it held was given back, nothing can write it
    /// again. Reported once, the calls that followed succeeded over a hole in the file.
    /// </summary>
    private void ThrowIfFailed()
    {
        if (Volatile.Read(ref _error) is { } error)
        {
            _reported = true;
            if (error.IsRefused)
                _file.ThrowNotAccepted();
            throw new IoRingException(error.Hr, error.Offset);
        }

        if (_failure is { } failure)
        {
            _reported = true;
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);
        }
    }

    // A single-ring writer resumes awaiters of that ring inline; with several rings the completion can
    // arrive on any of them, so the awaiter's own ring context is captured instead.
    private RingThread? CompletionOwner => _rings.Length == 1 ? _rings[0] : null;
}
