using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings;

/// <summary>
/// A durable append-only log over a range of a <see cref="RingFile"/>: records appended by concurrent writers share
/// write-through writes (group commit). Created by <see cref="RingFile.CreateLog"/>.
/// </summary>
/// <remarks>
/// <para>Up to <c>maxWritesInFlight</c> write-through writes are in flight. A record that finds a free slot is
/// written at once, alone if need be: there is no timer, and a writer alone waits for its own write only. A record
/// appended while every slot is busy joins the next batch, written as soon as a slot frees; a batch holds at most
/// <c>maxBatchSize</c> bytes. Measured on Windows (NVMe, 4 KiB records): 256 concurrent committers make 1.36M
/// commits/s at 10 µs of CPU each, against 545K at 51 µs with one synchronous write-through write per commit
/// (the best .NET code) and 544K at 37 µs with one <see cref="RingFile.WriteAsync"/> per commit.</para>
/// <para>A batch starts at an aligned offset and is padded with zeros to the file's alignment: the offset of a
/// record (the result of <see cref="AppendAsync"/>) is that of its batch plus its place in the batch. Each record
/// is durable when its task completes; records of different batches may become durable out of order. Records
/// are not framed: a reader of the log needs their lengths and checksums, which the records carry.</para>
/// <para>For a write-through write to be a single FUA write, the range of the log should be written extents:
/// <see cref="RingFile.TrySetValidLength"/>, or one pass of writes. An append beyond the range throws
/// <see cref="InvalidOperationException"/>: the log does not grow, a new one follows it.</para>
/// <para>Lock-free: a writer reserves its place in the open batch with one CAS and copies its record in parallel
/// with the others; the batch is closed by CAS when it is full or when a write slot is free, and any thread may
/// install the batch that follows it.</para>
/// </remarks>
internal sealed class RingLog : IAsyncDisposable, IOpTarget
{
    // The state of a batch, one word changed by CAS: generation (bits 0-21: the installation the word belongs to, so
    // that a thread holding a batch recycled meanwhile fails its CAS), reserved bytes (22-46), writers still copying
    // (47-62), sealed (63: the word is negative).
    private const long GenerationMask = (1L << 22) - 1;
    private const int ReservedShift = 22;
    private const long ReservedMask = (1L << 25) - 1;
    private const int WritersShift = 47;
    private const long WriterUnit = 1L << WritersShift;
    private const long WritersMask = (1L << 16) - 1;
    private const long Sealed = long.MinValue;

    private readonly RingFile _file;
    private readonly long _start;
    private readonly long _length;
    private readonly int _maxBatch;
    private readonly int _maxInFlight;
    private readonly IndexRegistry<Batch> _batches = new();          // by IoOp.Tag; a batch is free, open, ready or in flight
    private IndexStack _freeBatches;
    private IndexQueue _ready;                                       // sealed, every writer done, waiting for a slot
    private readonly IndexRegistry<LogRecord> _recordRegistry = new();
    private IndexStack _freeRecords;

    private LogError? _error;    // the first failed write: every record from then on fails
    private int _disposed;
    private int _drained;
    private readonly Drain _drain;
    private Hot _hot;

    // The words many threads write, 128 bytes apart: the count every append changes twice does not share a cache
    // line with the words every append reads.
    [StructLayout(LayoutKind.Explicit, Size = 448)]
    private struct Hot
    {
        [FieldOffset(64)] public int Appending;   // writers inside AppendAsync

        // Read by every append, written once per batch
        [FieldOffset(192)] public long Current;   // the open batch: (generation << 32) | index; the generation makes an installation unique (ABA)
        [FieldOffset(200)] public int InFlight;   // write slots taken
        [FieldOffset(204)] public int Live;       // batches that hold records and are not retired yet (open, sealed, ready or in flight)

        // Written by the completions
        [FieldOffset(320)] public long Writes;
        [FieldOffset(328)] public long Records;
    }

    internal RingLog(RingFile file, long start, long length, int maxBatchSize, int maxWritesInFlight)
    {
        _file = file;
        _start = start;
        _length = length;
        _maxBatch = maxBatchSize;
        _maxInFlight = maxWritesInFlight;
        _drain = new Drain();
        Batch first = RentBatch();
        first.Offset = start;
        first.State = 1;
        _hot.Current = (1L << 32) | (uint)first.Index;
    }

    /// <summary>The file offset where the log starts.</summary>
    public long Start => _start;

    /// <summary>Bytes of the range the log may fill.</summary>
    public long Length => _length;

    /// <summary>Bytes of the range taken so far by closed batches (records and padding), written or being written.</summary>
    public long Position => Volatile.Read(ref _batches[(int)Volatile.Read(ref _hot.Current)].Offset) - _start;

    /// <summary>Batches written so far: with <see cref="Records"/>, how much the records shared their writes.</summary>
    public long Writes => Volatile.Read(ref _hot.Writes);

    /// <summary>Records written so far.</summary>
    public long Records => Volatile.Read(ref _hot.Records);

    /// <summary>
    /// Copies <paramref name="record"/> into the next batch and completes when it is durable, with its file offset.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">The record is empty or longer than a batch.</exception>
    /// <exception cref="InvalidOperationException">The record does not fit in the range of the log.</exception>
    /// <exception cref="IoRingException">A write of the log failed: this record, and every one after it, fails.</exception>
    public ValueTask<long> AppendAsync(ReadOnlySpan<byte> record)
    {
        if (record.Length == 0 || record.Length > _maxBatch)
            throw new ArgumentOutOfRangeException(nameof(record), record.Length, $"A record holds 1 to {_maxBatch} bytes.");

        // Against DisposeAsync: counted in (a full fence) before _disposed is read; DisposeAsync sets _disposed first.
        Interlocked.Increment(ref _hot.Appending);
        LogRecord? unused = null;
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (Volatile.Read(ref _error) is { } error)
                throw error.ToException();

            // The record first: nothing may fail between the reservation and the moment the writer leaves the batch.
            // A writer that never left would hold the batch, and the records of the others in it, for ever.
            LogRecord waiter = unused = RentRecord();
            (Batch batch, int place) = Reserve(record.Length); // throws when the log is full
            if ((uint)place > (uint)(_maxBatch - record.Length))
                FailOutsideBatch(batch, place, record.Length); // the copy below would write outside the batch's memory
            unused = null;
            record.CopyTo(RawMemory.Span(batch.Memory + place, record.Length));
            waiter.Arm(_file.Pool);
            waiter.InBatch = place;
            short version = waiter.Core.Version;
            PushWaiter(batch, waiter);

            // The writer leaves the batch; the last one out of a sealed batch makes it ready.
            long state = Interlocked.Add(ref batch.State, -WriterUnit);
            if (state < 0 && Writers(state) == 0)
                _ready.Enqueue(_batches, batch.Index);
            return new ValueTask<long>(waiter, version);
        }
        finally
        {
            if (unused is not null)
                Return(unused);
            Pump(); // after a failure too: a batch sealed on the way does not wait for the next append
            if (Interlocked.Decrement(ref _hot.Appending) == 0 && Volatile.Read(ref _disposed) != 0)
                CheckDrained();
        }
    }

    /// <summary>
    /// A reservation that ends beyond its batch: <see cref="Reserve"/> is broken, which cannot happen unless the state
    /// word lies. Copied, the record would overwrite whatever follows the batch in native memory. The log fails instead:
    /// the writer leaves the batch (a writer that stayed would hold it, and every record in it, for ever), the batch is
    /// retired with the error when its turn comes (nothing written), and every record from then on fails.
    /// </summary>
    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void FailOutsideBatch(Batch batch, int place, int length)
    {
        Interlocked.CompareExchange(ref _error, new LogError(unchecked((int)0x8000FFFF) /* E_UNEXPECTED */, Volatile.Read(ref batch.Offset) + place), null);
        long state = Interlocked.Add(ref batch.State, -WriterUnit); // after the error: whoever writes the batch sees it
        if (state < 0 && Writers(state) == 0)
            _ready.Enqueue(_batches, batch.Index);
        throw new InvalidOperationException($"The log reserved bytes {place} to {place + length} of a {_maxBatch}-byte batch: it is failed, no record is written any more.");
    }

    private int Aligned(long bytes) => (int)((bytes + _file.AlignmentMask) & ~(long)_file.AlignmentMask);

    private static int Reserved(long state) => (int)((state >> ReservedShift) & ReservedMask);

    private static int Writers(long state) => (int)((state >> WritersShift) & WritersMask);

    /// <summary>A place of <paramref name="length"/> bytes in the open batch, the writer counted in (one CAS when nobody competes).</summary>
    private (Batch Batch, int Place) Reserve(int length)
    {
        while (true)
        {
            long current = Volatile.Read(ref _hot.Current);
            Batch batch = _batches[(int)current];
            long state = Volatile.Read(ref batch.State);
            if ((state & GenerationMask) != ((current >> 32) & GenerationMask))
                continue; // a batch recycled meanwhile: look again
            if (state < 0)
            {
                Advance(current, batch, state); // sealed: help install the next one
                continue;
            }

            int reserved = Reserved(state);
            if (reserved + length > _maxBatch)
            {
                if (TrySeal(current, batch, state, out bool ready) && ready)
                    _ready.Enqueue(_batches, batch.Index); // full: written as soon as a slot frees
                continue;
            }

            if (Volatile.Read(ref batch.Offset) + Aligned(reserved + length) > _start + _length)
            {
                if (Volatile.Read(ref _hot.Current) != current)
                    continue; // a stale view
                throw new InvalidOperationException($"The log is full ({_length:N0} bytes from offset {_start:N0}).");
            }

            if (Interlocked.CompareExchange(ref batch.State, state + ((long)length << ReservedShift) + WriterUnit, state) == state)
            {
                // The first record of a batch: the batch is live until Retire has completed its records. Counted
                // before this writer leaves the batch, so before the batch can be written.
                if (reserved == 0)
                    Interlocked.Increment(ref _hot.Live);
                return (batch, reserved);
            }
        }
    }

    /// <summary>Seals the open batch (whoever wins the CAS) and installs the next one. Ready: nobody is copying into it.</summary>
    private bool TrySeal(long current, Batch batch, long state, out bool ready)
    {
        ready = false;
        if (Interlocked.CompareExchange(ref batch.State, state | Sealed, state) != state)
            return false;
        ready = Writers(state) == 0;
        Advance(current, batch, state | Sealed);
        return true;
    }

    /// <summary>
    /// Installs the batch that follows a sealed one, right after its last byte. Any thread may do it; one CAS wins.
    /// A batch is never recycled while it is the open one (<see cref="Retire"/>), so its offset holds here, unless the
    /// next one is installed already, in which case the CAS fails.
    /// </summary>
    private void Advance(long current, Batch batch, long sealedState)
    {
        if (Volatile.Read(ref _hot.Current) != current)
            return;
        Batch next = RentBatch();
        long generation = (current >> 32) + 1;
        next.Offset = Volatile.Read(ref batch.Offset) + Aligned(Reserved(sealedState));
        next.Waiters = null;
        Volatile.Write(ref next.State, generation & GenerationMask);
        if (Interlocked.CompareExchange(ref _hot.Current, (generation << 32) | (uint)next.Index, current) != current)
            _freeBatches.Push(_batches, next.Index); // another thread installed one
    }

    private static void PushWaiter(Batch batch, LogRecord waiter)
    {
        LogRecord? head = Volatile.Read(ref batch.Waiters);
        while (true)
        {
            waiter.Next = head;
            LogRecord? seen = Interlocked.CompareExchange(ref batch.Waiters, waiter, head);
            if (seen == head)
                return;
            head = seen;
        }
    }

    /// <summary>
    /// Fills the free write slots: ready batches first, then the open batch if it holds records (group commit without
    /// a timer). Called after every append, completion and seal. Against a lost slot: a writer reserves (a CAS) before
    /// it looks at the slots; a completion gives its slot back (a CAS) before it looks at the batches.
    /// </summary>
    private void Pump()
    {
        while (true)
        {
            int inFlight = Volatile.Read(ref _hot.InFlight);
            if (inFlight >= _maxInFlight)
                return;
            if (Interlocked.CompareExchange(ref _hot.InFlight, inFlight + 1, inFlight) != inFlight)
                continue;

            if (_ready.TryDequeue(_batches, out int index))
            {
                RaceWindow.At(RaceWindow.LogBatchTaken);
                Issue(_batches[index]);
                continue;
            }

            if (TrySealOpen(out Batch? open))
            {
                RaceWindow.At(RaceWindow.LogBatchTaken);
                Issue(open);
                continue;
            }

            Interlocked.Decrement(ref _hot.InFlight);
            if (_ready.IsEmpty)
                return; // otherwise a batch became ready meanwhile, maybe while its writer found no slot
        }
    }

    /// <summary>With a slot: seals the open batch if it holds records; true if it can be written now (nobody is copying).</summary>
    private bool TrySealOpen([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out Batch? ready)
    {
        while (true)
        {
            ready = null;
            long current = Volatile.Read(ref _hot.Current);
            Batch batch = _batches[(int)current];
            long state = Volatile.Read(ref batch.State);
            if ((state & GenerationMask) != ((current >> 32) & GenerationMask) || state < 0 || Reserved(state) == 0)
                return false; // nothing to write (or a batch is being installed: its writers pump after)
            if (!TrySeal(current, batch, state, out bool now))
                continue; // a writer reserved meanwhile: try again
            if (now)
                ready = batch;
            return now; // otherwise its last writer makes it ready
        }
    }

    /// <summary>With a slot: writes a sealed batch, every writer done.</summary>
    private void Issue(Batch batch)
    {
        RingThread? current = RingThread.Current is { } thread && thread.Pool == _file.Pool ? thread : null;
        if (Volatile.Read(ref _error) is { } error)
        {
            Retire(batch, current, error, pump: false); // the log failed: its records will not be written (Pump goes on)
            return;
        }

        int fill = Reserved(Volatile.Read(ref batch.State));
        int length = Aligned(fill);
        RawMemory.Span(batch.Memory + fill, length - fill).Clear(); // padding
        RingThread ring = current ?? _file.Pool.RingForCaller();
        bool onRing = ring.IsCurrent;
        IoOp op = onRing ? ring.RentOp() : ring.RentSharedOp();
        op.Bind(_file, OpKind.Write, batch.Offset, length);
        op.Address = batch.Memory;
        op.WriteThrough = true;
        op.Target = this;
        op.Tag = batch.Index;
        if (!ring.Accept(op, onRing))
        {
            // The file was disposed under the log: this batch, and every record from now on, fails
            Interlocked.CompareExchange(ref _error, new LogError(unchecked((int)0x80070006) /* E_HANDLE */, batch.Offset), null);
            Retire(batch, current, Volatile.Read(ref _error), pump: false);
        }
    }

    /// <summary>Ring thread: a batch is written. Its slot goes to the next batch first, then its records complete.</summary>
    void IOpTarget.OnOpCompleted(IoOp op)
    {
        RingThread ring = op.Ring;
        int hr = op.Result;
        bool shortWrite = op.Succeeded && op.Bytes != op.Length;
        long offset = op.Offset;
        Batch batch = _batches[op.Tag];
        ring.Recycle(op);

        if (hr < 0 || shortWrite)
            Interlocked.CompareExchange(ref _error, new LogError(hr < 0 ? hr : unchecked((int)0x8007001D) /* ERROR_WRITE_FAULT */, offset), null);
        Interlocked.Increment(ref _hot.Writes);
        Retire(batch, ring, Volatile.Read(ref _error), pump: true);
    }

    /// <summary>A batch is done (written, or failed): it is recycled, its slot refilled, its records completed.</summary>
    private void Retire(Batch batch, RingThread? ring, LogError? error, bool pump)
    {
        RaceWindow.At(RaceWindow.LogRetiring);
        long offset = batch.Offset;
        LogRecord? waiters = Interlocked.Exchange(ref batch.Waiters, null);

        // A batch is recycled only once the next one is installed (Advance reads its offset until then)
        long current = Volatile.Read(ref _hot.Current);
        if ((int)current == batch.Index && ((current >> 32) & GenerationMask) == (Volatile.Read(ref batch.State) & GenerationMask))
            Advance(current, batch, Volatile.Read(ref batch.State));
        _freeBatches.Push(_batches, batch.Index);
        Interlocked.Decrement(ref _hot.InFlight);
        RaceWindow.At(RaceWindow.LogSlotFreed);
        if (pump)
            Pump();

        // The records, in append order, counted before any of them resumes
        LogRecord? first = null;
        int count = 0;
        while (waiters is not null)
        {
            LogRecord? next = waiters.Next;
            waiters.Next = first;
            first = waiters;
            waiters = next;
            count++;
        }

        Interlocked.Add(ref _hot.Records, count);
        while (first is not null)
        {
            LogRecord? next = first.Next;
            first.Next = null;
            if (error is null)
                first.Complete(ring, offset + first.InBatch);
            else
                first.Fail(ring, error.ToException());
            first = next;
        }

        Interlocked.Decrement(ref _hot.Live); // last: DisposeAsync completes after the records of the last batch
        CheckDrained();
    }

    private Batch RentBatch()
    {
        if (_freeBatches.TryPop(_batches, out int index))
            return _batches[index];
        var batch = new Batch(_maxBatch);
        batch.Index = _batches.Register(batch);
        _file.Pool.AddNativeBytes(_maxBatch);
        return batch;
    }

    private LogRecord RentRecord()
    {
        if (_freeRecords.TryPop(_recordRegistry, out int index))
            return _recordRegistry[index];
        var record = new LogRecord(this);
        record.Index = _recordRegistry.Register(record);
        return record;
    }

    private void Return(LogRecord record) => _freeRecords.Push(_recordRegistry, record.Index);

    /// <summary>Waits for the records appended so far to be written, then frees the log's memory. The file stays open.</summary>
    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return default;
        Pump(); // the open batch, if a slot is free
        RaceWindow.At(RaceWindow.LogDisposing);
        CheckDrained();
        return new ValueTask(_drain, _drain.Core.Version);
    }

    /// <summary>
    /// Disposed, nobody appending, no batch with records left: the memory is freed and DisposeAsync completes.
    /// Called after everything that may be the last step (an append, a completion, the dispose itself).
    /// </summary>
    /// <remarks>
    /// Read in this order, the three make a final answer: once the log is disposed and nobody is inside AppendAsync,
    /// no batch gets a first record any more, so the count of live batches only goes down. Where a batch is (open,
    /// ready, in flight) is not looked at: read one after the other, those places lie. A completion frees its write
    /// slot, then takes it again for the next batch: a check that read "no write in flight" in between and "no batch
    /// waiting" after freed the memory of a batch about to be written (replayed by LockFreeRaceTests).
    /// </remarks>
    private void CheckDrained()
    {
        if (Volatile.Read(ref _disposed) == 0 || Volatile.Read(ref _hot.Appending) != 0 || Volatile.Read(ref _hot.Live) != 0)
            return;
        RaceWindow.At(RaceWindow.LogDrainCheck);
        if (Interlocked.Exchange(ref _drained, 1) != 0)
            return;
        for (int i = 0; i < _batches.Count; i++)
            RawMemory.AlignedFree(_batches[i].Memory);
        _file.Pool.AddNativeBytes(-(long)_batches.Count * _maxBatch);
        _drain.Core.SetResult(_drain);
    }

    private sealed class Batch(int size)
    {
        public int Index;
        public readonly nint Memory = RawMemory.AlignedAlloc((nuint)size, 4096);
        public long State;
        public long Offset;
        public LogRecord? Waiters; // a stack: writers push, the completion takes it whole
    }

    private sealed class LogError(int hr, long offset)
    {
        public Exception ToException() => new IoRingException(hr, offset);
    }

    /// <summary>The awaitable of <see cref="DisposeAsync"/>: resumes on the thread pool.</summary>
    private sealed class Drain : IValueTaskSource, IPoolCarrier
    {
        public RingCompletionCore Core;
        private IPoolCarrier? _nextCaptive;

        public Drain() => Core.RunAsynchronously = true;

        ref IPoolCarrier? IPoolCarrier.NextCaptive => ref _nextCaptive;

        void IThreadPoolWorkItem.Execute() => Core.RunQueued();

        public ValueTaskSourceStatus GetStatus(short token) => Core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            Core.OnCompleted(null, this, continuation, state, token, flags);

        public void GetResult(short token)
        {
            Core.ValidateCompleted(token);
            Core.ThrowIfFailed();
        }
    }

    /// <summary>The awaitable of one record: resumes its writer inline when it lives on the ring that completes it, on the thread pool otherwise.</summary>
    private sealed class LogRecord(RingLog log) : IValueTaskSource<long>, IPoolCarrier
    {
        public RingCompletionCore Core;
        public int Index;
        public int InBatch;
        public LogRecord? Next;
        private long _offset;
        private IPoolCarrier? _nextCaptive;

        ref IPoolCarrier? IPoolCarrier.NextCaptive => ref _nextCaptive;

        public void Arm(RingPool pool)
        {
            Core.Reset();
            RingThread? current = RingThread.Current;
            Core.RunAsynchronously = (current is null || current.Pool != pool) && pool.Options.ExternalContinuations != ExternalContinuations.Inline;
        }

        public void Complete(RingThread? ring, long offset)
        {
            _offset = offset;
            if (ring is not null)
                Core.SetResult(ring, this);
            else
                Core.SetResult(this);
        }

        public void Fail(RingThread? ring, Exception error)
        {
            if (ring is not null)
                Core.SetException(error, ring, this);
            else
                Core.SetException(error, this);
        }

        void IThreadPoolWorkItem.Execute() => Core.RunQueued();

        public ValueTaskSourceStatus GetStatus(short token) => Core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            Core.OnCompleted(null, this, continuation, state, token, flags); // the batch may be written by any ring

        public long GetResult(short token)
        {
            Core.ValidateCompleted(token);
            try
            {
                Core.ThrowIfFailed();
                return _offset;
            }
            finally
            {
                log.Return(this);
            }
        }
    }
}
