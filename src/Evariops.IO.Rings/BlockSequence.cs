using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings;

/// <summary>
/// The blocks of <see cref="RingFile.ScanAsync(long, long)"/> or <see cref="RingFile.ReadManyAsync"/>, consumed with
/// <c>await foreach</c>. Each enumeration has its own window of reads (<see cref="BlockEnumerator"/>).
/// </summary>
internal sealed class BlockSequence : IAsyncEnumerable<IoBlock>
{
    private readonly RingFile _file;
    private readonly ReadOnlyMemory<long> _offsets;
    private readonly int _length;
    private readonly long _start;
    private readonly long _end;
    private readonly bool _scan;

    internal BlockSequence(RingFile file, ReadOnlyMemory<long> offsets, int length, long start, long end, bool scan)
    {
        _file = file;
        _offsets = offsets;
        _length = length;
        _start = start;
        _end = end;
        _scan = scan;
    }

    /// <summary>Starts the enumeration. Blocks come in completion order (ReadManyAsync) or file order (ScanAsync).</summary>
    public BlockEnumerator GetAsyncEnumerator(CancellationToken cancellationToken = default) =>
        new(_file, _offsets, _length, _start, _end, _scan, cancellationToken);

    IAsyncEnumerator<IoBlock> IAsyncEnumerable<IoBlock>.GetAsyncEnumerator(CancellationToken cancellationToken) =>
        GetAsyncEnumerator(cancellationToken);
}

/// <summary>
/// Keeps a window of reads in flight on one ring. The block returned by <see cref="Current"/> is borrowed:
/// it goes back to the ring at the next <see cref="MoveNextAsync"/>.
/// </summary>
/// <remarks>
/// Two modes, chosen at the first <see cref="MoveNextAsync"/>:
/// <list type="bullet">
/// <item><b>direct</b> (consumer on the ring thread): no lock, no queue; a ready block is returned
/// synchronously, otherwise the consumer resumes inline when it completes;</item>
/// <item><b>pump</b> (consumer on any other thread): the ring keeps the window full by itself and publishes ready
/// blocks in a ring buffer that the consumer reads (one producer, one consumer, no lock); the consumer hands its
/// blocks back through a lock-free stack. It only waits (and pays a thread hop) when no block is ready.</item>
/// </list>
/// The window itself (issue, completion, retirement, the scan's memory) belongs to the ring thread in both modes.
/// </remarks>
internal sealed class BlockEnumerator : IAsyncEnumerator<IoBlock>, IValueTaskSource<bool>, IValueTaskSource, IOpTarget
{
    private enum Mode : byte { Unset, Direct, Pump }

    private enum Waiting : byte { None, MoveNext, Dispose }

    private readonly RingThread _ring;
    private readonly RingFile _file;
    private readonly bool _scan;
    private int _blockLength;          // scan: grows while the consumer keeps up with the device (see Grow)
    private readonly ReadOnlyMemory<long> _offsets;
    private readonly long _end;
    private readonly int _window;      // operations in flight at most (and the size of the queue)
    private readonly int _maxBlockLength;
    private const int ManyWindow = 32; // read-many on a pool without lease buffers
    private int _depth;                // scan: operations in flight right now, from 1 up to _window
    private int _waits;                // scan: times the consumer had to wait for the device
    private readonly CancellationToken _cancellationToken;

    private Mode _mode;
    private int _nextIndex;
    private long _nextOffset;
    private int _issued;
    private int _outstanding;          // issued and not yet taken by the consumer
    private readonly IoOp[] _queue;    // scan: issue order; read-many: completion order (a power of 2, at least the window)
    private ScanWindow? _scanWindow;   // scan: the chunks being read ahead (rented at the first read)
    private int _head;
    private int _count;
    private IoOp? _current;
    private RingCompletionCore _core;
    private bool _result;
    private Waiting _waiting;
    private bool _disposed;

    // pump mode: the ring publishes, the consumer takes
    private IoOp?[]? _ready;           // ready blocks, ring → consumer (never more than the window: they are outstanding)
    private long _readyTail;           // written by the ring
    private long _readyHead;           // written by the consumer
    private long _takenSeen;           // ring: _readyHead when it last looked
    private volatile bool _finished;   // ring: every block of the sequence is in _ready
    private Exception? _pumpError;     // ring → consumer: the window could not be refilled
    private IoOp? _releasedHead;       // consumer → ring: blocks it is done with (a stack linked by NextInInbox)
    private int _pumpQueued;           // the PumpItem is posted and has not started yet
    private int _consumerWaits;        // written by the consumer: times it found no block (the ring grows a scan's read-ahead)
    private int _waitsSeen;            // ring
    private volatile bool _grown;      // ring: a scan's read-ahead is at its limits, the consumer's waits no longer matter
    private int _disposeQueued;        // the DisposeItem is posted: a work item is in one inbox at a time
    private int _consumerWaiting;      // 1 while the consumer waits; whoever turns it back to 0 owns the wake-up
    private bool _started;             // consumer
    private bool _consumerDisposing;
    private PumpItem? _pump;           // pump mode only
    private readonly QueuedContinuation _carrier;
    private DisposeItem? _disposeItem; // created by the consumer when it first closes off the ring
    private HopItem? _hop;             // created by the consumer when a direct flow first moves off the ring

    internal BlockEnumerator(RingFile file, ReadOnlyMemory<long> offsets, int length, long start, long end, bool scan, CancellationToken cancellationToken)
    {
        _file = file;
        _ring = file.Pool.RingForCaller();
        _scan = scan;
        _offsets = offsets;
        _nextOffset = start;
        _end = end;
        if (scan)
        {
            // A scan reads into its own window of large chunks, whatever the size of the pool's lease buffers.
            // Read-ahead adapts to the consumer: one small chunk in flight at first, more and larger ones each
            // time the consumer has to wait for the device. A chunk size given by the caller is kept.
            if (length < 0 || length > ScanWindow.MaxChunk)
                throw new ArgumentOutOfRangeException(nameof(length), length, $"A scan chunk is at most {ScanWindow.MaxChunk} bytes.");
            _maxBlockLength = length == 0 ? ScanWindow.MaxAdaptiveChunk : length;
            _blockLength = length == 0 ? Math.Max(ScanWindow.StartChunk, file.Alignment) : length;
            long range = end - start;
            if (length == 0 && range > _blockLength && range <= ScanWindow.WholeRange)
                _blockLength = (int)((range + file.AlignmentMask) & ~file.AlignmentMask); // a short range: one request
            file.CheckAligned(start, _blockLength);
            _window = Math.Min(ScanWindow.DepthFor(_maxBlockLength, file.Pool.Options.ScanReadAhead), _ring.Depth);
            _depth = 1;
        }
        else
        {
            _blockLength = length == 0 ? _ring.BufferSize : length;
            if ((uint)_blockLength > (uint)_ring.BufferSize)
                throw new ArgumentOutOfRangeException(nameof(length), length, $"A block cannot exceed the pool buffer size ({_ring.BufferSize}).");
            // In a window of its own, as a scan: the blocks not taken yet held every lease buffer of the ring, and a leased read
            // in the body of the loop, or of any other flow of that ring, waited for a consumer that waited for it.
            _window = Math.Max(1, Math.Min(_ring.Depth, _ring.BufferCount > 0 ? _ring.BufferCount : ManyWindow));
            _maxBlockLength = _blockLength;
            _depth = _window;
        }

        _queue = new IoOp[System.Numerics.BitOperations.RoundUpToPowerOf2((uint)_window)];
        _cancellationToken = cancellationToken;
        _carrier = new QueuedContinuation(this);
    }

    /// <summary>The current block, borrowed until the next call to <see cref="MoveNextAsync"/>.</summary>
    public IoBlock Current
    {
        get
        {
            IoOp? op = _current;
            if (op is null)
                return default;
            int length = _scan ? (int)Math.Min(op.Bytes, _end - op.Offset) : op.Bytes;
            return op.Slot >= 0 && _scanWindow is { } window
                ? new IoBlock(window.Manager(op.Slot), op.Tag, op.Offset, length)
                : new IoBlock(_ring, op.Buffer, op.Tag, op.Offset, length);
        }
    }

    /// <summary>Waits for the next block; false once every block was returned.</summary>
    public ValueTask<bool> MoveNextAsync()
    {
        if (_mode == Mode.Unset)
            ChooseMode();
        return _mode == Mode.Direct ? DirectMoveNext() : PumpMoveNext();
    }

    private void ChooseMode()
    {
        if (_ring.IsCurrent)
        {
            _mode = Mode.Direct;
            return;
        }

        // Before the mode is published: the ring reads them once the first pump (posted below) reaches it
        _ready = new IoOp?[_queue.Length];
        _pump = new PumpItem(this);
        _mode = Mode.Pump;
    }

    /// <summary>Stops the enumeration: cancels what is still in flight and gives the buffers back.</summary>
    public ValueTask DisposeAsync() => _mode == Mode.Pump ? PumpDispose() : DirectDispose();

    // =============================================================================================
    // Direct mode: everything on the ring thread
    // =============================================================================================

    private ValueTask<bool> DirectMoveNext()
    {
        if (!_ring.IsCurrent)
            return new ValueTask<bool>(this, HopVersion(_hop ??= new HopItem(this))); // the flow left the ring: hop back (the item ran before the last MoveNext completed: it is in no inbox)

        if (TryAdvance(out bool hasBlock))
            return new ValueTask<bool>(hasBlock);
        Grow();
        Refill();
        _core.Reset();
        _waiting = Waiting.MoveNext;
        return new ValueTask<bool>(this, _core.Version);
    }

    private ValueTask DirectDispose()
    {
        if (!_ring.IsCurrent)
        {
            if (Interlocked.Exchange(ref _disposeQueued, 1) != 0)
                return default;
            _core.Reset();
            _core.RunAsynchronously = _file.Pool.Options.ExternalContinuations != ExternalContinuations.Inline;
            short version = _core.Version;
            return _ring.TryPost(_disposeItem ??= new DisposeItem(this)) ? new ValueTask(this, version) : default; // a stopped ring: nothing left to stop
        }
        if (TryDispose())
            return default;
        _core.Reset();
        _waiting = Waiting.Dispose;
        return new ValueTask(this, _core.Version);
    }

    /// <summary>Carries the consumer's continuation to the thread pool when the ring hands it over.</summary>
    private sealed class QueuedContinuation(BlockEnumerator owner) : IPoolCarrier
    {
        private IPoolCarrier? _nextCaptive;

        public ref IPoolCarrier? NextCaptive => ref _nextCaptive;

        public void Execute() => owner._core.RunQueued();
    }

    private short HopVersion(RingWorkItem item)
    {
        _core.Reset();
        _core.RunAsynchronously = _file.Pool.Options.ExternalContinuations != ExternalContinuations.Inline;
        short version = _core.Version;
        _ring.Post(item);
        return version;
    }

    private sealed class HopItem(BlockEnumerator owner) : RingWorkItem
    {
        public override void Execute()
        {
            try
            {
                if (owner.TryAdvance(out bool hasBlock))
                {
                    owner._result = hasBlock;
                    owner._core.SetResult(owner._carrier);
                }
                else
                {
                    owner.Grow();
                    owner.Refill();
                    owner._waiting = Waiting.MoveNext;
                }
            }
            catch (Exception e)
            {
                owner._core.SetException(e, owner._carrier);
            }
        }
    }

    private bool TryAdvance(out bool hasBlock)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_current is { } op)
        {
            _current = null;
            Retire(op);
        }

        _cancellationToken.ThrowIfCancellationRequested();
        Refill();
        if (!TryTake(out hasBlock))
            return false;
        if (_scan && hasBlock)
            Refill(); // the block taken leaves room: the next chunk is read ahead while the consumer works on this one
        return true;
    }

    // =============================================================================================
    // Pump mode: the ring refills on its own and publishes ready blocks; the consumer takes them
    // =============================================================================================

    private ValueTask<bool> PumpMoveNext()
    {
        ObjectDisposedException.ThrowIf(_consumerDisposing, this);
        IoOp? previous = _current;
        _current = null;
        if (previous is null && !_started)
        {
            _started = true;
            SchedulePump(); // first call: start the window
        }

        bool taken, hasBlock;
        try
        {
            _cancellationToken.ThrowIfCancellationRequested();
            taken = TryConsume(out hasBlock);
        }
        finally
        {
            // The ring recycles it and refills the window, without waiting for that. Released after the take, so that the
            // pump it posts counts the new block as taken: released first, a pump that ran before the take left the window
            // one short until the next call (a window of one read nothing ahead, and its consumer waited at every chunk)
            if (previous is not null)
                Release(previous);
        }

        if (taken)
        {
            if (previous is null && hasBlock)
                SchedulePump(); // nothing released (after a failed block): the take alone lets the ring read ahead
            return new ValueTask<bool>(hasBlock);
        }

        // Nothing ready. A scan that can still grow tells the ring: the consumer keeps up with the device, more
        // read-ahead would help. Otherwise nothing is posted (it would wake a ring that sleeps on the device for
        // nothing): the window is refilled when blocks are released.
        if (_scan && !_grown)
        {
            Volatile.Write(ref _consumerWaits, _consumerWaits + 1);
            SchedulePump();
        }

        _core.Reset();
        _core.RunAsynchronously = true; // never resume the consumer inline on the ring
        short version = _core.Version;

        // Publish the wait (a full fence), then look again: a block published before the ring could see the wait
        // would otherwise never wake us. Whoever turns the flag back to 0 owns the wake-up.
        while (true)
        {
            Interlocked.Exchange(ref _consumerWaiting, 1);
            RaceWindow.At(RaceWindow.PumpWaitPublished);
            if (!Available || Interlocked.CompareExchange(ref _consumerWaiting, 0, 1) != 1)
                return new ValueTask<bool>(this, version); // the ring wakes us (or already took the wake-up)
            if (TryConsume(out hasBlock))
            {
                if (hasBlock)
                    SchedulePump(); // taken after the pumps posted above may have run: the ring reads the next one ahead
                return new ValueTask<bool>(hasBlock);
            }
        }
    }

    /// <summary>A block, the end of the sequence or a failure is waiting for the consumer (exact on the consumer, a hint on the ring).</summary>
    private bool Available => Volatile.Read(ref _readyTail) != Volatile.Read(ref _readyHead) || _finished || Volatile.Read(ref _pumpError) is not null;

    /// <summary>
    /// Whether the next <see cref="MoveNextAsync"/> would find what it asks for, a block or the end (tests; direct mode: on
    /// the ring's thread).
    /// </summary>
    internal bool Ready => _mode == Mode.Direct ? (_count > 0 && _queue[_head].Done) || (_outstanding == 0 && !HasMoreRequests) : Available;

    /// <summary>
    /// Consumer: takes the next ready block (true, <paramref name="hasBlock"/>), or sees the end (true, no block), or
    /// finds nothing yet (false). Throws the failure of the window or of the block.
    /// </summary>
    private bool TryConsume(out bool hasBlock)
    {
        if (Volatile.Read(ref _pumpError) is { } error)
            throw error; // and at every call from now on: the window cannot be filled any more
        bool finished = _finished; // first: the ring publishes the last block before it sets _finished
        long head = _readyHead;
        if (head != Volatile.Read(ref _readyTail))
        {
            IoOp op = _ready![(int)head & (_ready.Length - 1)]!;
            Volatile.Write(ref _readyHead, head + 1);
            if (!op.Succeeded)
            {
                Exception failure = op.ToException();
                Release(op);
                throw failure;
            }

            _current = op;
            hasBlock = true;
            return true;
        }

        hasBlock = false;
        return finished;
    }

    /// <summary>Consumer: hands a block back to the ring (a lock-free stack), which retires it at its next pump.</summary>
    private void Release(IoOp op)
    {
        IoOp? head = Volatile.Read(ref _releasedHead);
        while (true)
        {
            op.NextInInbox = head; // the operation is in no inbox: it was issued on the ring, never posted
            IoOp? seen = Interlocked.CompareExchange(ref _releasedHead, op, head);
            if (seen == head)
                break;
            head = seen;
        }

        SchedulePump();
    }

    /// <summary>Posts the pump unless it is posted already: once it starts, a new request posts it again.</summary>
    private void SchedulePump()
    {
        // A ring that has stopped (its pool disposed) will never pump: the consumer gets the failure instead of a wait
        if (Interlocked.Exchange(ref _pumpQueued, 1) == 0 && !_ring.TryPost(_pump!))
            Interlocked.CompareExchange(ref _pumpError, new ObjectDisposedException(nameof(RingPool), "The pool was disposed."), null);
    }

    private sealed class PumpItem(BlockEnumerator owner) : RingWorkItem
    {
        public override void Execute() => owner.PumpOnRing();
    }

    private void PumpOnRing()
    {
        Interlocked.Exchange(ref _pumpQueued, 0); // first (a full fence): what the consumer does from now on posts again
        RetireReleased();
        if (_disposed)
            return;
        SyncTaken();
        for (int waits = Volatile.Read(ref _consumerWaits); _waitsSeen < waits; _waitsSeen++)
            Grow();

        try
        {
            Refill();
            PublishReady();
        }
        catch (Exception e)
        {
            Volatile.Write(ref _pumpError, e);
        }

        WakeConsumer();
    }

    /// <summary>Ring: the blocks the consumer took no longer count against the window.</summary>
    private void SyncTaken()
    {
        long taken = Volatile.Read(ref _readyHead);
        _outstanding -= (int)(taken - _takenSeen);
        _takenSeen = taken;
    }

    private void RetireReleased()
    {
        for (IoOp? op = Interlocked.Exchange(ref _releasedHead, null); op is not null;)
        {
            IoOp? next = (IoOp?)op.NextInInbox;
            op.NextInInbox = null;
            Retire(op);
            op = next;
        }
    }

    /// <summary>
    /// Ring: moves the blocks the consumer may take into <see cref="_ready"/>: a scan's in file order (the head of the
    /// issue order, while it is done), the others as they complete (<see cref="IOpTarget.OnOpCompleted"/>).
    /// </summary>
    private void PublishReady()
    {
        while (_count > 0 && _queue[_head].Done)
        {
            PushReady(_queue[_head]);
            _queue[_head] = null!;
            _head = (_head + 1) & (_queue.Length - 1);
            _count--;
        }

        if (!HasMoreRequests && _readyTail == _issued)
            _finished = true; // after the last block: the consumer reads _finished first
    }

    private void PushReady(IoOp op)
    {
        long tail = _readyTail;
        _ready![(int)tail & (_ready.Length - 1)] = op;
        Volatile.Write(ref _readyTail, tail + 1);
    }

    /// <summary>
    /// Ring: wakes the consumer if it waits, after a block, the end or a failure was published. The CAS is a full
    /// fence after those writes; the consumer publishes its wait before it looks at them.
    /// </summary>
    private void WakeConsumer()
    {
        if (!Available)
            return;
        RaceWindow.At(RaceWindow.PumpWake);
        if (Interlocked.CompareExchange(ref _consumerWaiting, 0, 1) != 1)
            return; // not waiting (it looks by itself), or it took its own wake-up

        // The wake-up is owned: the consumer is parked and takes nothing, so this view is exact. The one above is not:
        // the consumer may have taken that block since, and be waiting for the next one (replayed by LockFreeRaceTests).
        if (Available)
        {
            _core.SetResult(_carrier);
            RaceWindow.At(RaceWindow.PumpWoken);
        }
        else
        {
            Interlocked.Exchange(ref _consumerWaiting, 1); // taken for nothing: given back; only this thread publishes
        }
    }

    private ValueTask PumpDispose()
    {
        _consumerDisposing = true;
        if (Interlocked.Exchange(ref _disposeQueued, 1) != 0)
            return default; // disposed already (or being disposed)
        if (_current is { } op)
        {
            _current = null;
            Release(op);
        }

        _core.Reset();
        _core.RunAsynchronously = true;
        short version = _core.Version;
        return _ring.TryPost(_disposeItem ??= new DisposeItem(this)) ? new ValueTask(this, version) : default; // a stopped ring: nothing left to stop
    }

    private sealed class DisposeItem(BlockEnumerator owner) : RingWorkItem
    {
        public override void Execute()
        {
            if (owner._mode == Mode.Pump)
            {
                // the consumer is gone: the blocks it did not take are retired here
                owner.RetireReleased();
                owner.SyncTaken();
                IoOp?[] ready = owner._ready!;
                for (long i = owner._readyHead; i < owner._readyTail; i++)
                {
                    owner.Retire(ready[(int)i & (ready.Length - 1)]!);
                    owner._outstanding--;
                }

                owner._readyHead = owner._takenSeen = owner._readyTail;
            }

            if (owner.TryDispose())
                owner._core.SetResult(owner._carrier);
            else
                owner._waiting = Waiting.Dispose;
        }
    }

    // =============================================================================================
    // Window (ring thread)
    // =============================================================================================

    private void Retire(IoOp op)
    {
        if (op.Buffer >= 0)
            _ring.ReleaseBuffer(op.Buffer);
        op.Buffer = -1;
        if (op.Slot >= 0)
        {
            _scanWindow?.Return(op.Slot);
            op.Slot = -1;
        }

        _ring.Recycle(op);
    }

    /// <summary>The scan is over and nothing is in flight: its window can serve another scan.</summary>
    private void ReleaseWindow()
    {
        if (_scanWindow is { } window)
        {
            _scanWindow = null;
            _file.Pool.ReturnScanWindow(window);
        }
    }

    private bool HasMoreRequests => _scan ? _nextOffset < _end : _nextIndex < _offsets.Length;

    /// <summary>
    /// Scan: the consumer has to wait for the device, so more read-ahead would help: one more operation in
    /// flight and chunks twice as large, up to the limits. A consumer slower than the device never comes here
    /// after the first read and keeps its small window: each block it takes lets the ring read the next one ahead
    /// (pump mode: a pump follows every take; direct mode: the take refills). Until 14 December a window of one
    /// read nothing ahead after a wait, and a slow consumer always grew to 256 KiB, two in flight. (Ring thread.)
    /// </summary>
    private void Grow()
    {
        if (!_scan || _waits++ == 0)
            return;
        if (_depth < _window)
            _depth++;
        if (_blockLength < _maxBlockLength)
            _blockLength = Math.Min(_blockLength * 2, _maxBlockLength);
        if (_depth == _window && _blockLength == _maxBlockLength)
            _grown = true;
    }

    // Without memory for one more operation, what was taken for it goes back
    private IoOp RentOp(int slot)
    {
        try
        {
            return _ring.RentOp();
        }
        catch
        {
            _file.ReleaseUse(_ring.Index);
            _scanWindow!.Return(slot);
            throw;
        }
    }

    private void Refill()
    {
        while (_outstanding < _depth && HasMoreRequests)
        {
            // What can fail comes first, and what is taken last: a failure leaves nothing taken, and the next call meets it again
            if (!_scan && !_file.IsAligned(_offsets.Span[_nextIndex], _blockLength))
                _file.ThrowMisaligned(_offsets.Span[_nextIndex], _blockLength);
            if (!(_scanWindow ??= _file.Pool.RentScanWindow(_window + 1)).TryTake(_blockLength, out int slot))
                break; // every chunk is in flight or still with the consumer: its next MoveNext refills
            if (!_file.TryAddUse(_ring.Index)) // counted until the read completes (RingThread.Accept for the other operations)
            {
                _scanWindow.Return(slot);
                _file.ThrowDisposed();
            }

            IoOp op = RentOp(slot);
            op.Bind(_file, OpKind.Read, 0, 0);
            op.UseSlot = _ring.Index;
            op.Target = this;
            op.Tag = _issued++;
            op.CancellationToken = _cancellationToken; // cancelled, a read that waits or has not started ends, and the wait with it
            op.UseChunk(_scanWindow!, slot);
            if (_scan)
            {
                long remaining = _end - _nextOffset;
                op.Offset = _nextOffset;
                op.Length = remaining >= _blockLength ? _blockLength : (int)((remaining + _file.Alignment - 1) & -(long)_file.Alignment);
                _nextOffset += op.Length;
                Push(op); // issue order
            }
            else
            {
                op.Offset = _offsets.Span[_nextIndex++];
                op.Length = _blockLength;
            }

            _outstanding++;
            _ring.Issue(op); // may complete synchronously (cancelled, failed to start)
        }
    }

    private bool TryTake(out bool hasBlock)
    {
        hasBlock = false;
        if (_count == 0)
            return _outstanding == 0 && !HasMoreRequests; // end of the sequence, or wait for completions
        IoOp op = _queue[_head];
        if (!op.Done)
            return false; // scan: the next chunk in file order is still in flight
        _queue[_head] = null!;
        _head = (_head + 1) & (_queue.Length - 1);
        _count--;
        _outstanding--;
        if (!op.Succeeded)
        {
            Exception error = op.ToException();
            Retire(op);
            throw error;
        }

        _current = op;
        hasBlock = true;
        return true;
    }

    private void Push(IoOp op)
    {
        _queue[(_head + _count) & (_queue.Length - 1)] = op;
        _count++;
    }

    void IOpTarget.OnOpCompleted(IoOp op)
    {
        if (_scan && op.Bytes == 0 && op.Succeeded)
            _nextOffset = _end; // the file ends before the range: nothing more to ask for
        if (_disposed)
        {
            Retire(op);
            _outstanding--;
            if (_outstanding == 0)
                ReleaseWindow();
            if (_outstanding == 0 && _waiting == Waiting.Dispose)
            {
                _waiting = Waiting.None;
                _core.SetResult(_carrier);
            }

            return;
        }

        if (_mode == Mode.Pump)
        {
            if (!_scan)
                PushReady(op); // completion order
            PublishReady();    // a scan's blocks done at the head of the issue order; the end of the sequence
            WakeConsumer();
            return;
        }

        if (!_scan)
            Push(op);
        if (_waiting != Waiting.MoveNext)
            return;
        try
        {
            if (TryTake(out bool hasBlock))
            {
                _waiting = Waiting.None;
                _result = hasBlock;
                if (_scan && hasBlock)
                    Refill(); // read ahead while the consumer works on it (as TryAdvance does)
                _core.SetResult(_carrier);
            }
        }
        catch (Exception e)
        {
            _waiting = Waiting.None;
            _core.SetException(e, _carrier);
        }
    }

    private bool TryDispose()
    {
        if (!_disposed)
        {
            _disposed = true;
            if (_current is { } current)
            {
                _current = null;
                Retire(current);
            }

            for (; _count > 0; _count--)
            {
                IoOp op = _queue[_head];
                _queue[_head] = null!;
                _head = (_head + 1) & (_queue.Length - 1);
                if (op.Done)
                {
                    Retire(op);
                    _outstanding--;
                }
            }
        }

        if (_outstanding == 0)
            ReleaseWindow();
        return _outstanding == 0;
    }

    // =============================================================================================
    // IValueTaskSource
    // =============================================================================================

    ValueTaskSourceStatus IValueTaskSource<bool>.GetStatus(short token) => _core.GetStatus(token);

    ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => _core.GetStatus(token);

    void IValueTaskSource<bool>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(_ring, _carrier, continuation, state, token, flags);

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(_ring, _carrier, continuation, state, token, flags);

    bool IValueTaskSource<bool>.GetResult(short token)
    {
        _core.Validate(token);
        _core.ThrowIfFailed();
        if (_mode != Mode.Pump)
            return _result;

        // Pump mode: the ring only woke us; the block (or the end, or the failure) is taken here, by the consumer. The ring
        // counts it as taken at its next pump, and only then reads the next one ahead: one is posted for that.
        if (!TryConsume(out bool hasBlock))
            throw new InvalidOperationException("The consumer of a block sequence was woken with nothing to take.");
        if (hasBlock)
            SchedulePump();
        return hasBlock;
    }

    void IValueTaskSource.GetResult(short token)
    {
        _core.Validate(token);
        _core.ThrowIfFailed();
    }
}
