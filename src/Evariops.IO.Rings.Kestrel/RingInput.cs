using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Runtime.Versioning;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// What a connection received, read by Kestrel where the kernel put it. The ring's thread adds to it; one reader at a time,
/// on any thread, takes from it. Neither ever waits for the other: the ring pushes each segment onto a stack with one atomic
/// exchange, the reader takes the whole of it with another, and what it took is its own.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RingInput(RingConnection connection, RingThread ring, long limit) : PipeReader, IValueTaskSource<ReadResult>, IThreadPoolWorkItem
{
    /// <summary>In the place of the stack while the reader waits: whoever takes it out resumes the reader, once.</summary>
    private sealed class Wait(RingInput? input) : InputSegment
    {
        public bool Cancelled; // by the token of the read, which has a mark of its own

        /// <summary>The token's callback: a late one finds another mark, or none, and does nothing.</summary>
        public void Cancel()
        {
            Volatile.Write(ref Cancelled, true);
            if (Interlocked.CompareExchange(ref input!._stack, null, this) == this)
                input.ResumeOnPool();
        }
    }

    private static readonly Wait s_waiting = new(null);
    private static readonly InputSegment s_closed = new(); // the reader is done: nothing is added any more
    private const int MostKept = 16;                       // segments that wait to be given to the ring: those of 1 MiB

    /// <summary>What a piece counts for at least: a peer that sends byte after byte would have a segment, of 88 bytes, for each.</summary>
    private const int LeastPiece = 256;

    private readonly int _mostPieces = (int)Math.Clamp(limit / LeastPiece, 16, int.MaxValue);

    // What the reader has not taken, the last received on top; or one of the marks
    private InputSegment? _stack;

    // The ring's thread
    private long _received;
    private InputSegment? _spare;       // the segments the reader gave back, to fill again

    // The reader (while it waits: whoever took its mark)
    private InputSegment? _head, _tail; // what it took and has not consumed
    private int _headIndex;
    private long _examined;             // up to there, it looked: it wants more (read by the ring's thread)
    private InputSegment? _read;        // segments that were read, chained by Below, for the next receives
    private int _readCount;
    private InputSegment? _given;       // such a chain, from the reader to the ring: one only fills it, the other only empties it

    private int _paused;                // 1: the ring stopped receiving until the reader has caught up
    private volatile bool _ended;       // no more comes
    private Exception? _error;          // why, unless the peer simply finished
    private int _cancelled;             // CancelPendingRead

    // The wait
    private Action<object?>? _continuation;
    private object? _state;
    private ExecutionContext? _context;
    private RingWaiter _waiter;         // who the reader is
    private CancellationToken _token;
    private CancellationTokenRegistration _registration;
    private Wait? _wait;                // the mark of a read whose token can be cancelled
    private Wait? _spareWait;           // the last one, when its token can cancel it no more
    private short _version;

    /// <summary>The bytes received so far (any thread).</summary>
    public long Received => Volatile.Read(ref _received);

    /// <summary>Whether the ring stopped receiving, and is still to be asked to go on (<see cref="Add"/>).</summary>
    public bool IsPaused => Volatile.Read(ref _paused) != 0;

    // ---- The ring's side ------------------------------------------------------------------------------

    /// <summary>Ring thread: a segment to fill.</summary>
    public InputSegment Segment()
    {
        InputSegment? spare = _spare;
        if (spare is null)
        {
            spare = Volatile.Read(ref _given);
            if (spare is null)
                return new InputSegment();
            Volatile.Write(ref _given, null);
        }

        _spare = spare.Below;
        spare.Below = null;
        return spare;
    }

    /// <summary>
    /// Ring thread: bytes came, the reader goes on if it waited for them. False when it is so far behind that the ring
    /// should receive nothing until it asks (<see cref="RingConnection.ReceiveAgain"/>).
    /// </summary>
    public bool Add(InputSegment segment)
    {
        Volatile.Write(ref _received, segment.End);
        while (true)
        {
            InputSegment? seen = Volatile.Read(ref _stack);
            if (seen is Wait)
            {
                if (Interlocked.CompareExchange(ref _stack, null, seen) != seen)
                    continue;
                Hold(segment); // until it is resumed, what the reader holds is ours
                Resume();
                return true;
            }

            if (seen == s_closed)
            {
                segment.Release(ring);
                return true;
            }

            segment.Below = seen;
            segment.Count = seen is null ? 1 : seen.Count + 1;
            if (Interlocked.CompareExchange(ref _stack, segment, seen) == seen)
                break;
        }

        bool many = segment.Count >= _mostPieces;
        if (!many && _received - Volatile.Read(ref _examined) < limit)
            return true;
        Interlocked.Exchange(ref _paused, 1); // said (a full fence) before the reader's count is read again: one side sees the other
        // The reader takes all the pieces at once, with a full fence, then looks at the mark
        many = many && Volatile.Read(ref _stack) == segment;
        return !many && _received - Volatile.Read(ref _examined) < limit && Interlocked.Exchange(ref _paused, 0) != 0;
    }

    /// <summary>Ring thread: nothing more comes, for <paramref name="error"/> or because the peer finished.</summary>
    public void End(Exception? error)
    {
        if (_ended)
            return;
        _error = error;
        _ended = true;
        Interlocked.MemoryBarrier(); // against a reader that marks its wait, then looks at the end: one side sees the other
        if (TakeWait())
            Resume();
    }

    /// <summary>Takes the reader's mark, if it waits: true for the one that must resume it.</summary>
    private bool TakeWait() => Volatile.Read(ref _stack) is Wait wait && Interlocked.CompareExchange(ref _stack, null, wait) == wait;

    /// <summary>Whoever took the reader's mark: the reader goes on, on the ring when it can.</summary>
    private void Resume()
    {
        if (_context is null && connection.ServesOnRing && ring.IsCurrent && ring.TakesStreamCode && connection.Requests.Resumes(_waiter == RingWaiter.Request))
        {
            Action<object?> continuation = _continuation!;
            object? state = _state;
            _continuation = null;
            _state = null;
            ring.RunStreamCode(continuation, state, connection.Requests, request: _waiter == RingWaiter.LostRequest);
            return;
        }

        ResumeOnPool();
    }

    private void ResumeOnPool() => System.Threading.ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);

    void IThreadPoolWorkItem.Execute()
    {
        Action<object?> continuation = _continuation!;
        object? state = _state;
        ExecutionContext? context = _context;
        _continuation = null;
        _state = null;
        _context = null;
        PoolTurn.Begin();
        Resumption.Run(continuation, state, context);
        PoolTurn.End();
    }

    // ---- The reader's side ----------------------------------------------------------------------------

    /// <summary>Adds a segment to what the reader holds.</summary>
    private void Hold(InputSegment segment)
    {
        if (_tail is null)
        {
            _head = segment;
            _headIndex = 0;
        }
        else
        {
            _tail.Append(segment);
        }

        _tail = segment;
    }

    /// <summary>Takes what was received since the last time. Never the mark of a read that waits: it is no segment, and it is shared by all the connections.</summary>
    private void Take()
    {
        InputSegment? top = Volatile.Read(ref _stack);
        while (top is not null)
        {
            if (top is Wait)
                ThrowMisuse();
            if (top == s_closed)
                throw new InvalidOperationException("Reading is not allowed after the reader was completed.");
            InputSegment? seen = Interlocked.CompareExchange(ref _stack, null, top);
            if (seen == top)
                break;
            top = seen; // more came
        }

        InputSegment? first = null;
        while (top is not null) // in the order they came
        {
            InputSegment? below = top.Below;
            top.Below = first;
            first = top;
            top = below;
        }

        while (first is not null)
        {
            InputSegment? next = first.Below;
            first.Below = null;
            Hold(first);
            first = next;
        }
    }

    /// <summary>Whether a read has something to say now: bytes not looked at yet, the end, a cancellation.</summary>
    private bool HasNews => (_tail is { } tail && tail.End > _examined) || _ended || Volatile.Read(ref _cancelled) != 0;

    private ReadResult Result()
    {
        bool ended = _ended; // read before the stack: what came before the end is on it
        Take();
        if (ended && _error is { } error)
            ExceptionDispatchInfo.Throw(error);
        bool cancelled = Volatile.Read(ref _cancelled) != 0 && Interlocked.Exchange(ref _cancelled, 0) != 0;
        ReadOnlySequence<byte> buffer = _head is null ? default : new ReadOnlySequence<byte>(_head, _headIndex, _tail!, _tail!.Length);
        return new ReadResult(buffer, cancelled, ended);
    }

    public override ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<ReadResult>(cancellationToken);
        Take();
        if (HasNews)
            return new ValueTask<ReadResult>(Result());
        _token = cancellationToken;
        return new ValueTask<ReadResult>(this, _version);
    }

    public override bool TryRead(out ReadResult result)
    {
        Take();
        if (HasNews)
        {
            result = Result();
            return true;
        }

        result = default;
        return false;
    }

    ValueTaskSourceStatus IValueTaskSource<ReadResult>.GetStatus(short token)
    {
        if (token != _version)
            ThrowMisuse();
        return HasNews || Volatile.Read(ref _stack) is not (null or Wait) ? ValueTaskSourceStatus.Succeeded : ValueTaskSourceStatus.Pending;
    }

    void IValueTaskSource<ReadResult>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        if (token != _version || _continuation is not null)
            ThrowMisuse();
        if (_tail is { Borrows: true })
            KeepOwnCopy();
        _state = state;
        _context = (flags & ValueTaskSourceOnCompletedFlags.FlowExecutionContext) != 0 ? ExecutionContext.Capture() : null;
        _continuation = continuation;
        _waiter = connection.Waiter;
        Wait wait = s_waiting;
        if (_token.CanBeCanceled)
        {
            wait = _wait = _spareWait ?? new Wait(this);
            _spareWait = null;
            _registration = _token.UnsafeRegister(static s => ((Wait)s!).Cancel(), wait);
        }

        // Taken from here on by whoever resumes it, unless something came meanwhile. Never from here: the reader is still
        // on the stack, it would go deeper with each read
        if (Interlocked.CompareExchange(ref _stack, wait, null) is not null)
        {
            ResumeOnPool();
            return;
        }

        // Marked (a full fence) before the end and the cancellations are looked at again: one side sees the other
        if ((_ended || Volatile.Read(ref _cancelled) != 0 || wait.Cancelled) && Interlocked.CompareExchange(ref _stack, null, wait) == wait)
            ResumeOnPool();
    }

    ReadResult IValueTaskSource<ReadResult>.GetResult(short token)
    {
        if (token != _version)
            ThrowMisuse();
        _version++;
        if (_token.CanBeCanceled)
            EndToken();
        return Result();
    }

    private void EndToken()
    {
        CancellationToken token = _token;
        // Not Dispose, which waits for a callback that runs. One that was taken out never ran and never will: its mark serves
        // the next read. TLS and WebSockets give a token to each of their reads
        bool over = _registration.Unregister();
        bool cancelled = _wait is { } wait && Volatile.Read(ref wait.Cancelled);
        if (over)
            _spareWait = _wait;
        _registration = default;
        _token = default;
        _wait = null;
        if (cancelled)
            throw new OperationCanceledException(token);
    }

    /// <summary>
    /// The reader waits for the rest of something it could not use yet: it keeps those bytes in memory of its own. A
    /// connection that waits holds none of its ring's buffers, however many wait and however slow their peers are.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void KeepOwnCopy()
    {
        InputSegment? kept = null;
        for (InputSegment? segment = _head; segment is not null;)
        {
            InputSegment? next = segment.Following;
            if (!segment.Borrows)
            {
                kept = segment;
            }
            else if (kept is not null && kept.TryAbsorb(segment))
            {
                kept.Append(next);
                Release(segment);
            }
            else
            {
                DoneWithBlock(segment);
                segment.MoveToOwnBlock(segment == _head ? _headIndex : 0, ring);
                if (segment == _head)
                    _headIndex = 0;
                kept = segment;
            }

            segment = next;
        }

        _tail = kept;
    }

    public override void AdvanceTo(SequencePosition consumed) => AdvanceTo(consumed, consumed);

    public override void AdvanceTo(SequencePosition consumed, SequencePosition examined)
    {
        long looked = _examined;
        if (examined.GetObject() is InputSegment upTo)
            looked = Math.Max(looked, upTo.RunningIndex + examined.GetInteger());
        if (consumed.GetObject() is InputSegment to)
        {
            looked = Math.Max(looked, to.RunningIndex + consumed.GetInteger());
            Consume(to, consumed.GetInteger());
        }

        // What counts is what the reader looked at, not what it consumed: one that needs the whole of a message larger than
        // the limit gets it. The count is written, then the mark of a ring that stopped is read; the ring writes the mark,
        // then reads the count. One side sees the other if both cross a full fence in between: paid only by a reader behind
        // enough for the ring to stop. (If more came meanwhile, it has that to read, and looks at the mark again after it.)
        if (Received - _examined >= limit)
            Interlocked.Exchange(ref _examined, looked);
        else
            Volatile.Write(ref _examined, looked);
        if (Volatile.Read(ref _paused) != 0)
            CaughtUp();
    }

    /// <summary>The segments before this place were read: their memory goes back.</summary>
    private void Consume(InputSegment to, int index)
    {
        while (_head is { } head)
        {
            if (head == to && index < head.Length)
            {
                _headIndex = index;
                return;
            }

            _head = head.Following;
            _headIndex = 0;
            Release(head);
            KeepForLater(head);
            if (head == to)
                break;
        }

        if (_head is null)
            _tail = null;
    }

    /// <summary>The bytes of the segment were read, or copied.</summary>
    private void Release(InputSegment segment)
    {
        DoneWithBlock(segment);
        segment.Release(ring);
    }

    private void DoneWithBlock(InputSegment segment)
    {
        if (segment.PieceOf is { } block)
            connection.DoneWith(block);
    }

    /// <summary>
    /// A body comes in more pieces than one: as many segments go back and forth, and no more are made. A connection that
    /// received many small pieces at once does not keep them all.
    /// </summary>
    private void KeepForLater(InputSegment segment)
    {
        if (_readCount < MostKept)
        {
            segment.Below = _read;
            _read = segment;
            _readCount++;
        }

        if (Volatile.Read(ref _given) is not null)
            return;
        Volatile.Write(ref _given, _read);
        _read = null;
        _readCount = 0;
    }

    /// <summary>The ring stopped receiving: it goes on once half of what it allows was read.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void CaughtUp()
    {
        if (Received - _examined <= limit / 2 && Interlocked.Exchange(ref _paused, 0) != 0)
            connection.ReceiveAgain();
    }

    public override void CancelPendingRead()
    {
        Interlocked.Exchange(ref _cancelled, 1);
        if (TakeWait())
            ResumeOnPool();
    }

    public override void Complete(Exception? exception = null)
    {
        InputSegment? unread = Interlocked.Exchange(ref _stack, s_closed);
        if (unread == s_closed)
            return;
        bool waits = unread is Wait;
        for (InputSegment? segment = _head; segment is not null;)
        {
            InputSegment? next = segment.Following;
            segment.Release(ring);
            segment = next;
        }

        _head = _tail = null;
        while (unread is not (null or Wait))
        {
            InputSegment? below = unread.Below;
            unread.Release(ring);
            unread = below;
        }

        Interlocked.Exchange(ref _examined, long.MaxValue / 2); // it holds nothing back any more
        if (Interlocked.Exchange(ref _paused, 0) != 0)
            connection.ReceiveAgain();
        if (waits)
            ResumeOnPool(); // a read that waits fails: whoever awaits it still has its own to put back (the loop of a WebSocket)
    }

    [DoesNotReturn]
    private static void ThrowMisuse() => throw new InvalidOperationException("Concurrent reads or writes are not supported.");
}

internal static class Resumption
{
    /// <summary>Runs an awaiter's continuation, in the context it flows if it flows one.</summary>
    public static void Run(Action<object?> continuation, object? state, ExecutionContext? context)
    {
        if (context is null)
        {
            continuation(state);
            return;
        }

        ExecutionContext.Run(context, static s =>
        {
            var (continuation, state) = ((Action<object?>, object?))s!;
            continuation(state);
        }, (continuation, state));
    }
}
