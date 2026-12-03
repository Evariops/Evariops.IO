using System.Runtime.InteropServices;
using System.Threading.Tasks.Sources;

namespace DiskRing;

/// <summary>
/// A durable append-only log over a range of a <see cref="RingFile"/>: records appended by concurrent writers share
/// write-through writes (group commit). Created by <see cref="RingFile.CreateLog"/>.
/// </summary>
/// <remarks>
/// <para>Up to <c>maxWritesInFlight</c> write-through writes are in flight. A record that finds a free slot is
/// written at once, alone if need be: there is no timer, and a writer alone waits for its own write only. A record
/// appended while every slot is busy joins the next batch, written as soon as a slot frees; a batch holds at most
/// <c>maxBatchSize</c> bytes. Measured on Windows (NVMe, 4 KiB records): 256 concurrent committers make 886K
/// commits/s at 9 µs of CPU each, against 511K at 50 µs with one synchronous write-through write per commit
/// (the best .NET code) and 525K at 37 µs with one <see cref="RingFile.WriteAsync"/> per commit.</para>
/// <para>A batch starts at an aligned offset and is padded with zeros to the file's alignment: the offset of a
/// record (the result of <see cref="AppendAsync"/>) is that of its batch plus its place in the batch. Each record
/// is durable when its task completes; records of different batches may become durable out of order. Records
/// are not framed: a reader of the log needs their lengths and checksums, which the records carry.</para>
/// <para>For a write-through write to be a single FUA write, the range of the log should be written extents:
/// <see cref="RingFile.TrySetValidLength"/>, or one pass of writes. An append beyond the range throws
/// <see cref="InvalidOperationException"/>: the log does not grow, a new one follows it.</para>
/// </remarks>
public sealed unsafe class RingLog : IAsyncDisposable, IOpTarget
{
    private readonly RingFile _file;
    private readonly long _start;
    private readonly long _length;
    private readonly int _maxBatch;
    private readonly int _maxInFlight;
    private readonly object _gate = new();
    private readonly List<Batch> _batches = [];   // by id (IoOp.Tag)
    private readonly Stack<Batch> _free = new();
    private readonly Queue<Batch> _sealed = new();
    private readonly Stack<LogRecord> _records = new();
    private readonly Stack<List<LogRecord>> _lists = new();
    private Batch _open;
    private long _position;      // bytes of the range taken by the batches issued so far
    private long _queued;        // aligned bytes of the sealed batches, not issued yet
    private int _inFlight;
    private int _errorHr;
    private long _errorOffset;
    private bool _disposed;
    private TaskCompletionSource? _drained;

    internal RingLog(RingFile file, long start, long length, int maxBatchSize, int maxWritesInFlight)
    {
        _file = file;
        _start = start;
        _length = length;
        _maxBatch = maxBatchSize;
        _maxInFlight = maxWritesInFlight;
        _open = NewBatch();
    }

    /// <summary>The file offset where the log starts.</summary>
    public long Start => _start;

    /// <summary>Bytes of the range the log may fill.</summary>
    public long Length => _length;

    /// <summary>Bytes of the range taken so far by written batches (records and padding).</summary>
    public long Position
    {
        get
        {
            lock (_gate)
                return _position;
        }
    }

    /// <summary>Batches written so far: with <see cref="Records"/>, how much the records shared their writes.</summary>
    public long Writes { get; private set; }

    /// <summary>Records written so far.</summary>
    public long Records { get; private set; }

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
        LogRecord waiter;
        Batch? issue = null;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_errorHr != 0)
                throw new IoRingException(_errorHr, _errorOffset);
            if (_open.Fill + record.Length > _maxBatch)
                Seal();
            if (_position + _queued + Aligned(_open.Fill + record.Length) > _length)
                throw new InvalidOperationException($"The log is full ({_length:N0} bytes from offset {_start:N0}).");

            record.CopyTo(new Span<byte>(_open.Memory + _open.Fill, record.Length));
            waiter = _records.TryPop(out LogRecord? recycled) ? recycled : new LogRecord(this);
            waiter.Arm(_file.Pool);
            waiter.InBatch = _open.Fill;
            _open.Fill += record.Length;
            _open.Waiters.Add(waiter);
            if (_inFlight < _maxInFlight)
                issue = TakeNext();
        }

        if (issue is not null)
            Issue(issue);
        return new ValueTask<long>(waiter, waiter.Core.Version);
    }

    private int Aligned(int bytes) => (int)((bytes + (long)_file.AlignmentMask) & ~(long)_file.AlignmentMask);

    private Batch NewBatch()
    {
        Batch batch = _free.TryPop(out Batch? recycled) ? recycled : new Batch(_batches.Count, _maxBatch);
        if (batch.Id == _batches.Count)
            _batches.Add(batch);
        return batch;
    }

    /// <summary>Under the gate: the open batch is full; it waits for a slot, a new one opens.</summary>
    private void Seal()
    {
        _queued += Aligned(_open.Fill);
        _sealed.Enqueue(_open);
        _open = NewBatch();
    }

    /// <summary>Under the gate, with a free slot: the oldest batch with records takes it, and its place in the range.</summary>
    private Batch? TakeNext()
    {
        Batch batch;
        if (_sealed.Count > 0)
        {
            batch = _sealed.Dequeue();
            _queued -= Aligned(batch.Fill);
        }
        else if (_open.Fill > 0)
        {
            batch = _open;
            _open = NewBatch();
        }
        else
        {
            return null;
        }

        batch.Offset = _start + _position;
        batch.Length = Aligned(batch.Fill);
        _position += batch.Length;
        _inFlight++;
        return batch;
    }

    private void Issue(Batch batch)
    {
        new Span<byte>(batch.Memory + batch.Fill, batch.Length - batch.Fill).Clear(); // padding
        RingThread ring = RingThread.Current is { } current && current.Pool == _file.Pool ? current : _file.Pool.RingForCaller();
        bool onRing = ring.IsCurrent;
        IoOp op = onRing ? ring.RentOp() : ring.RentSharedOp();
        op.Kind = OpKind.Write;
        op.File = _file;
        op.Offset = batch.Offset;
        op.Length = batch.Length;
        op.Address = batch.Memory;
        op.WriteThrough = true;
        op.Target = this;
        op.Tag = batch.Id;
        if (onRing)
            ring.Issue(op);
        else if (!ring.TryIssueFromCaller(op))
            ring.PostOperation(op);
    }

    /// <summary>Ring thread: a batch is written. The next batch takes the slot first, then its records complete.</summary>
    void IOpTarget.OnOpCompleted(IoOp op)
    {
        RingThread ring = op.Ring;
        int hr = op.Result;
        bool shortWrite = op.Succeeded && op.Bytes != op.Length;
        long offset = op.Offset;
        Batch batch = _batches[op.Tag];
        ring.Recycle(op);

        List<LogRecord> waiters;
        Batch? next = null;
        TaskCompletionSource? drained = null;
        List<LogRecord>? orphans = null;
        lock (_gate)
        {
            _inFlight--;
            Writes++;
            // The batch goes back to the pool at once and may complete again while its records resume below:
            // it takes a fresh list
            waiters = batch.Waiters;
            batch.Waiters = _lists.TryPop(out List<LogRecord>? list) ? list : [];
            Records += waiters.Count;
            batch.Fill = 0;
            _free.Push(batch);
            if ((hr < 0 || shortWrite) && _errorHr == 0)
            {
                _errorHr = hr < 0 ? hr : unchecked((int)0x8007001D); // ERROR_WRITE_FAULT
                _errorOffset = offset;

                // The records that wait for a slot will never be written: they fail now
                orphans = [];
                while (_sealed.TryDequeue(out Batch? queued))
                {
                    orphans.AddRange(queued.Waiters);
                    queued.Waiters.Clear();
                    queued.Fill = 0;
                    _free.Push(queued);
                }

                orphans.AddRange(_open.Waiters);
                _open.Waiters.Clear();
                _open.Fill = 0;
                _queued = 0;
            }

            if (_errorHr == 0)
                next = TakeNext();
            if (_inFlight == 0 && _drained is not null && (_errorHr != 0 || (_sealed.Count == 0 && _open.Fill == 0)))
                drained = _drained;
        }

        if (next is not null)
            Issue(next);
        foreach (LogRecord waiter in waiters)
        {
            if (_errorHr == 0)
                waiter.Complete(ring, offset + waiter.InBatch);
            else
                waiter.Fail(ring, new IoRingException(_errorHr, _errorOffset));
        }

        waiters.Clear();
        lock (_gate)
            _lists.Push(waiters);
        if (orphans is not null)
        {
            foreach (LogRecord orphan in orphans)
                orphan.Fail(ring, new IoRingException(_errorHr, _errorOffset));
        }

        drained?.TrySetResult();
    }

    private void Return(LogRecord record)
    {
        lock (_gate)
            _records.Push(record);
    }

    /// <summary>Waits for the records appended so far to be written, then frees the log's memory. The file stays open.</summary>
    public ValueTask DisposeAsync()
    {
        Task? wait = null;
        lock (_gate)
        {
            if (_disposed)
                return default;
            _disposed = true;
            if (_inFlight > 0)
            {
                _drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                wait = _drained.Task;
            }
        }

        if (wait is null)
        {
            FreeMemory();
            return default;
        }

        return new ValueTask(wait.ContinueWith(static (_, log) => ((RingLog)log!).FreeMemory(), this,
            CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default));
    }

    private void FreeMemory()
    {
        lock (_gate)
        {
            foreach (Batch batch in _batches)
                NativeMemory.AlignedFree(batch.Memory);
            _batches.Clear();
        }
    }

    private sealed class Batch(int id, int size)
    {
        public readonly int Id = id;
        public readonly byte* Memory = (byte*)NativeMemory.AlignedAlloc((nuint)size, 4096);
        public int Fill;
        public int Length;
        public long Offset;
        public List<LogRecord> Waiters = [];
    }

    /// <summary>The awaitable of one record: resumes its writer with the ring's usual policy (inline when it can).</summary>
    private sealed class LogRecord(RingLog log) : IValueTaskSource<long>, IThreadPoolWorkItem
    {
        public RingCompletionCore Core;
        public int InBatch;
        private long _offset;

        public void Arm(RingPool pool)
        {
            Core.Reset();
            RingThread? current = RingThread.Current;
            Core.RunAsynchronously = (current is null || current.Pool != pool) && pool.Options.ExternalContinuations != ExternalContinuations.Inline;
        }

        public void Complete(RingThread ring, long offset)
        {
            _offset = offset;
            Core.SetResult(ring, this);
        }

        public void Fail(RingThread ring, Exception error) => Core.SetException(error, ring, this);

        void IThreadPoolWorkItem.Execute() => Core.RunQueued();

        public ValueTaskSourceStatus GetStatus(short token) => Core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            Core.OnCompleted(null, continuation, state, token, flags); // the batch may be written by any ring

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
