using System.Collections.Concurrent;
using System.Threading.Tasks.Sources;

namespace DiskRing;

/// <summary>An asynchronous stream of blocks read through a ring: <c>await foreach (IoBlock block in ...)</c>.</summary>
public readonly struct BlockSequence : IAsyncEnumerable<IoBlock>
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
/// <item><b>pump</b> (consumer on any other thread): the ring keeps the window full by itself, the consumer
/// takes ready blocks under a lock and hands buffers back through a concurrent queue. It only waits (and pays
/// a thread hop) when no block is ready.</item>
/// </list>
/// </remarks>
public sealed class BlockEnumerator : IAsyncEnumerator<IoBlock>, IValueTaskSource<bool>, IValueTaskSource, IOpTarget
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
    private int _depth;                // scan: operations in flight right now, from 1 up to _window
    private int _waits;                // scan: times the consumer had to wait for the device
    private readonly CancellationToken _cancellationToken;

    private Mode _mode;
    private int _nextIndex;
    private long _nextOffset;
    private int _issued;
    private int _outstanding;          // issued and not yet taken by the consumer
    private readonly IoOp[] _queue;    // scan: issue order; read-many: completion order
    private ScanWindow? _scanWindow;   // scan: the chunks being read ahead (rented at the first read)
    private int _head;
    private int _count;
    private IoOp? _current;
    private RingCompletionCore _core;
    private bool _result;
    private Waiting _waiting;
    private bool _disposed;

    // pump mode
    private readonly object _gate = new();
    private readonly ConcurrentQueue<IoOp> _released = new();
    private readonly PumpItem _pump;
    private readonly QueuedContinuation _carrier;
    private readonly DisposeItem _disposeItem;
    private bool _consumerWaiting;
    private bool _consumerDisposing;
    private Exception? _pumpError;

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
            file.CheckAligned(start, _blockLength);
            _window = Math.Min(ScanWindow.DepthFor(_maxBlockLength, file.Pool.Options.ScanReadAhead), _ring.Depth);
            _depth = 1;
        }
        else
        {
            _blockLength = length == 0 ? _ring.BufferSize : length;
            if ((uint)_blockLength > (uint)_ring.BufferSize)
                throw new ArgumentOutOfRangeException(nameof(length), length, $"A block cannot exceed the pool buffer size ({_ring.BufferSize}).");
            _window = Math.Max(1, Math.Min(_ring.Depth, _ring.BufferCount));
            _maxBlockLength = _blockLength;
            _depth = _window;
        }

        _queue = new IoOp[_window];
        _cancellationToken = cancellationToken;
        _pump = new PumpItem(this);
        _carrier = new QueuedContinuation(this);
        _disposeItem = new DisposeItem(this);
    }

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

    public ValueTask<bool> MoveNextAsync()
    {
        if (_mode == Mode.Unset)
            _mode = _ring.IsCurrent ? Mode.Direct : Mode.Pump;
        return _mode == Mode.Direct ? DirectMoveNext() : PumpMoveNext();
    }

    public ValueTask DisposeAsync() => _mode == Mode.Pump ? PumpDispose() : DirectDispose();

    // =============================================================================================
    // Direct mode: everything on the ring thread
    // =============================================================================================

    private ValueTask<bool> DirectMoveNext()
    {
        if (!_ring.IsCurrent)
            return new ValueTask<bool>(this, HopVersion(new HopItem(this))); // the flow left the ring: hop back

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
            return new ValueTask(this, HopVersion(_disposeItem));
        if (TryDispose())
            return default;
        _core.Reset();
        _waiting = Waiting.Dispose;
        return new ValueTask(this, _core.Version);
    }

    /// <summary>Carries the consumer's continuation to the thread pool when the ring hands it over.</summary>
    private sealed class QueuedContinuation(BlockEnumerator owner) : IThreadPoolWorkItem
    {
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
        return TryTake(out hasBlock);
    }

    // =============================================================================================
    // Pump mode: the ring refills on its own, the consumer takes ready blocks under _gate
    // =============================================================================================

    private ValueTask<bool> PumpMoveNext()
    {
        ObjectDisposedException.ThrowIf(_consumerDisposing, this);
        if (_current is { } op)
        {
            _current = null;
            _released.Enqueue(op);
            _ring.Post(_pump); // recycle it and refill the window, without waiting for that
        }
        else if (_issued == 0)
        {
            _ring.Post(_pump); // first call: start the window
        }

        _cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (_pumpError is { } error)
            {
                _pumpError = null;
                throw error;
            }

            if (TryTake(out bool hasBlock))
                return new ValueTask<bool>(hasBlock);

            int depth = _depth, chunk = _blockLength;
            Grow();
            if (depth != _depth || chunk != _blockLength)
                _ring.Post(_pump); // refill with the larger window
            _core.Reset();
            _core.RunAsynchronously = true; // never resume the consumer inside the ring's lock
            _consumerWaiting = true;
            return new ValueTask<bool>(this, _core.Version);
        }
    }

    private sealed class PumpItem(BlockEnumerator owner) : RingWorkItem
    {
        public override void Execute() => owner.PumpOnRing();
    }

    private void PumpOnRing()
    {
        while (_released.TryDequeue(out IoOp? op))
            Retire(op);
        if (_disposed)
            return;

        try
        {
            lock (_gate)
                Refill();
        }
        catch (Exception e)
        {
            SignalPump(error: e);
        }
    }

    // Ring thread, under _gate or not: wakes the consumer if a block (or the end) is now available.
    private void SignalPump(Exception? error = null)
    {
        bool signal = false;
        Exception? failure = error;
        lock (_gate)
        {
            if (!_consumerWaiting)
            {
                if (error is not null)
                    _pumpError = error;
                return;
            }

            if (failure is null)
            {
                try
                {
                    signal = TryTake(out _result);
                }
                catch (Exception e)
                {
                    failure = e;
                }
            }

            if (signal || failure is not null)
                _consumerWaiting = false;
        }

        if (failure is not null)
            _core.SetException(failure, _carrier);
        else if (signal)
            _core.SetResult(_carrier);
    }

    private ValueTask PumpDispose()
    {
        _consumerDisposing = true;
        if (_current is { } op)
        {
            _current = null;
            _released.Enqueue(op);
        }

        _core.Reset();
        _core.RunAsynchronously = true;
        short version = _core.Version;
        _ring.Post(_disposeItem);
        return new ValueTask(this, version);
    }

    private sealed class DisposeItem(BlockEnumerator owner) : RingWorkItem
    {
        public override void Execute()
        {
            while (owner._released.TryDequeue(out IoOp? op))
                owner.Retire(op);
            bool done;
            lock (owner._gate)
                done = owner.TryDispose();
            if (done)
                owner._core.SetResult(owner._carrier);
            else
                owner._waiting = Waiting.Dispose;
        }
    }

    // =============================================================================================
    // Window (ring thread; under _gate in pump mode)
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
    /// after the first read and keeps its small window. (Ring thread; under _gate in pump mode.)
    /// </summary>
    private void Grow()
    {
        if (!_scan || _waits++ == 0)
            return;
        if (_depth < _window)
            _depth++;
        if (_blockLength < _maxBlockLength)
            _blockLength = Math.Min(_blockLength * 2, _maxBlockLength);
    }

    private void Refill()
    {
        while (_outstanding < _depth && HasMoreRequests)
        {
            int slot = -1;
            if (_scan && !(_scanWindow ??= _file.Pool.RentScanWindow(_window + 1)).TryTake(_blockLength, out slot))
                break; // every chunk is in flight or still with the consumer: its next MoveNext refills

            IoOp op = _ring.RentOp();
            op.Kind = OpKind.Read;
            op.File = _file;
            op.Target = this;
            op.Tag = _issued++;
            if (_scan)
            {
                op.UseChunk(_scanWindow!, slot);
                long remaining = _end - _nextOffset;
                op.Offset = _nextOffset;
                op.Length = remaining >= _blockLength ? _blockLength : (int)((remaining + _file.Alignment - 1) & -(long)_file.Alignment);
                _nextOffset += op.Length;
                Push(op); // issue order
            }
            else
            {
                op.WantsBuffer = true;
                long offset = _offsets.Span[_nextIndex++];
                if (!_file.IsAligned(offset, _blockLength))
                {
                    _ring.Recycle(op);
                    _file.ThrowMisaligned(offset, _blockLength);
                }

                op.Offset = offset;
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
        _head = (_head + 1) % _queue.Length;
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
        _queue[(_head + _count) % _queue.Length] = op;
        _count++;
    }

    void IOpTarget.OnOpCompleted(IoOp op)
    {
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
            {
                lock (_gate)
                    Push(op); // completion order
            }

            SignalPump();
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
                _head = (_head + 1) % _queue.Length;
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
        _core.OnCompleted(_ring, continuation, state, token, flags);

    void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(_ring, continuation, state, token, flags);

    bool IValueTaskSource<bool>.GetResult(short token)
    {
        _core.Validate(token);
        _core.ThrowIfFailed();
        return _result;
    }

    void IValueTaskSource.GetResult(short token)
    {
        _core.Validate(token);
        _core.ThrowIfFailed();
    }
}
