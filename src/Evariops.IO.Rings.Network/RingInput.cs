using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Runtime.Versioning;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// What a connection received, read by Kestrel where the kernel put it. The ring's thread adds to it; one reader at a time,
/// on any thread, takes from it. Neither ever waits for the other: the ring pushes each segment onto a stack with one atomic
/// exchange, the reader takes the whole of it with another, and what it took is its own.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RingInput(RingConnection connection, long limit) : PipeReader, IValueTaskSource<ReadResult>, IThreadPoolWorkItem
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
    private RingAwaiter _awaiter;
    private RingWaiter _waiter;         // who the reader is
    private CancellationToken _token;
    private CancellationTokenRegistration _registration;
    private Wait? _wait;                // the mark of a read whose token can be cancelled
    private Wait? _spareWait;           // the last one, when its token can cancel it no more
    private short _version;
    private bool _waited;               // the reader left its thread, unless what it asked for came at once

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
        if (_running is { } read)
        {
            Hold(segment);
            Bring(read);
            if (IsOver(read))
                EndRead(read);
            return true;
        }

        while (true)
        {
            InputSegment? seen = Volatile.Read(ref _stack);
            if (seen is Wait)
            {
                if (Interlocked.CompareExchange(ref _stack, null, seen) != seen)
                    continue;
                RaceWindow.At(RaceWindow.ReaderFound);
                Hold(segment); // until it is resumed, what the reader holds is ours
                Resume();
                return true;
            }

            if (seen == s_closed)
            {
                segment.Release();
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
        if (_running is { } read && !connection.ReceivesForRead) // otherwise the kernel's answer ends it (ReadCame)
            EndRead(read);
    }

    /// <summary>Takes the reader's mark, if it waits: true for the one that must resume it.</summary>
    private bool TakeWait() => Volatile.Read(ref _stack) is Wait wait && Interlocked.CompareExchange(ref _stack, null, wait) == wait;

    /// <summary>Whoever took the reader's mark: the reader goes on, on the ring when it can.</summary>
    private void Resume()
    {
        RingThread ring = connection.Ring;
        if (connection.ServesOnRing && _awaiter.MayRunOn(ring) && connection.Requests.Resumes(_waiter == RingWaiter.Request))
        {
            _awaiter.RunOn(ring, connection.Requests, request: _waiter != RingWaiter.Server);
            return;
        }

        ResumeOnPool();
    }

    private void ResumeOnPool() => System.Threading.ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);

    void IThreadPoolWorkItem.Execute() => _awaiter.RunOnPool();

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
        if (_direct is { IsActive: true })
            ThrowMisuse();
        if (!TryTake())
            throw Completed();
    }

    private static InvalidOperationException Completed() => new("Reading is not allowed after the reader was completed.");

    /// <summary>The same, for whoever has what the reader has. False: the reader is done.</summary>
    private bool TryTake()
    {
        InputSegment? top = Volatile.Read(ref _stack);
        while (top is not null)
        {
            if (top is Wait)
                ThrowMisuse();
            if (top == s_closed)
                return false;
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

        return true;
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
            return ValueTaskSourceStatus.Faulted; // GetResult says why: not everybody who asks this can catch it (ValueTask.AsTask)
        return HasNews || Volatile.Read(ref _stack) is not (null or Wait) ? ValueTaskSourceStatus.Succeeded : ValueTaskSourceStatus.Pending;
    }

    void IValueTaskSource<ReadResult>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        if (token != _version || _awaiter.IsSet)
        {
            RingAwaiter.Refuse(this, continuation, state);
            return;
        }

        if (_tail is { Borrows: true })
            KeepOwnCopy();
        _awaiter.Set(continuation, state, flags);
        _waited = true;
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
        if (token != _version || RingAwaiter.IsRefused(this))
            ThrowMisuse();
        _version++;
        if (_waited)
            connection.TookThread();
        _waited = false;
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
                segment.MoveToOwnBlock(segment == _head ? _headIndex : 0);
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
        if (_direct is { IsActive: true })
            ThrowMisuse();
        Advance(consumed, examined);
    }

    private void Advance(SequencePosition consumed, SequencePosition examined)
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
                break;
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
        GiveSegments();
    }

    /// <summary>The bytes of the segment were read, or copied.</summary>
    private void Release(InputSegment segment)
    {
        DoneWithBlock(segment);
        segment.Release();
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
    }

    /// <summary>All those that were read together, and not the first alone: the ring made the others anew, for the pieces that come together next.</summary>
    private void GiveSegments()
    {
        if (_read is null || Volatile.Read(ref _given) is not null)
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
        bool isDirect = _direct is { IsActive: true }; // what is held is not the reader's then: it goes back once the connection is over (LetGo)
        if (!isDirect)
            ReleaseHeld();
        while (unread is not (null or Wait))
        {
            InputSegment? below = unread.Below;
            unread.Release();
            unread = below;
        }

        Interlocked.Exchange(ref _examined, long.MaxValue / 2); // it holds nothing back any more
        if (Interlocked.Exchange(ref _paused, 0) != 0)
            connection.ReceiveAgain();
        if (waits)
            ResumeOnPool(); // a read that waits fails: whoever awaits it still has its own to put back (the loop of a WebSocket)
        if (isDirect)
            connection.AskRead(); // so does that one, once the kernel has let go of its memory
    }

    /// <summary>Whoever has what the reader has, or nobody any more: it goes back, once.</summary>
    private void ReleaseHeld()
    {
        InputSegment? segment = Interlocked.Exchange(ref _head, null);
        _tail = null;
        while (segment is not null)
        {
            InputSegment? next = segment.Following;
            segment.Release();
            segment = next;
        }
    }

    // ---- Reading where the reader wants -------------------------------------------------------------------

    /// <summary>What the kernel is asked for at once. It copies on the ring's thread, and all that has come: a socket may have tens of megabytes, for which the other connections would wait.</summary>
    private const int MostAtOnce = 1 << 20;

    /// <summary>The bytes that had come before a read was asked for, and were copied to where it wanted them (whoever has what was received; tests).</summary>
    internal long Copied;

    private DirectRead? _direct;  // made for the first of these reads
    private DirectRead? _running; // ring thread: the one that it sees to. What the reader has is the ring's until it is over

    /// <summary>Ring thread: whether it sees to such a read.</summary>
    public bool IsReading => _running is not null;

    /// <summary>
    /// Fills <paramref name="destination"/>: with what was received already, then with what comes, that the kernel writes there. Fewer bytes than that: the peer has ended its side. Given up, it takes
    /// nothing: what had come is read again.
    /// </summary>
    public ValueTask<int> ReadIntoAsync(Memory<byte> destination, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<int>(cancellationToken);
        bool ended = _ended; // read before the stack: what came before the end is on it
        Take();
        if (ended && _error is { } error)
            ExceptionDispatchInfo.Throw(error);
        long held = _head is null ? 0 : _tail!.End - _head.RunningIndex - _headIndex;
        if (held >= destination.Length || ended)
            return new ValueTask<int>(CopyTo(destination.Span));
        DirectRead read = _direct ??= new DirectRead(connection, this);
        read.Pin(destination);
        return read.Begin(CopyTo(destination.Span), cancellationToken);
    }

    /// <summary>The reader: copies as much as there is and as fits of what is held, and lets go of it.</summary>
    private int CopyTo(Span<byte> destination)
    {
        int copied = Copy(destination, out SequencePosition to);
        if (copied > 0)
            Advance(to, to);
        return copied;
    }

    private int Copy(Span<byte> destination, out SequencePosition to)
    {
        int copied = 0, index = _headIndex;
        InputSegment? last = null;
        for (InputSegment? segment = _head; segment is not null && copied < destination.Length; segment = segment.Following)
        {
            if (last is not null)
                index = 0;
            last = segment;
            ReadOnlySpan<byte> bytes = segment.Memory.Span[index..];
            if (bytes.Length > destination.Length - copied)
                bytes = bytes[..(destination.Length - copied)];
            bytes.CopyTo(destination[copied..]);
            copied += bytes.Length;
            index += bytes.Length;
        }

        to = new SequencePosition(last, index);
        Copied += copied;
        return copied;
    }

    /// <summary>Ring thread: the reader asked for a read, or gave it up, or is done with the connection. For nothing at times: it may be over.</summary>
    public void SeeToRead()
    {
        DirectRead? read = _running;
        if (read is null)
        {
            if (_direct is not { IsRunning: true })
                return;
            read = _running = _direct;
            if (TryTake()) // what came since the reader looked
                Bring(read);
        }

        if (!IsOver(read))
        {
            connection.ReceiveForRead();
        }
        else if (connection.ReceivesForRead)
        {
            connection.StopReceiving(); // the kernel's answer ends it (ReadCame)
        }
        else
        {
            EndRead(read);
            if (!IsPaused)
                connection.ReceiveAgain(); // it had stopped, perhaps, for the reader was behind (Bring)
        }
    }

    /// <summary>Ring thread: what the kernel is to fill next, if a read waits.</summary>
    public bool HasRoom(out nint address, out int length)
    {
        (address, length) = _running is { } read ? read.Left : default;
        length = Math.Min(length, MostAtOnce);
        return length > 0;
    }

    /// <summary>Ring thread: the kernel has let go of the memory of the read, where it put this many <paramref name="bytes"/>.</summary>
    public void ReadCame(int bytes)
    {
        DirectRead read = _running!;
        read.Filled(bytes);
        Volatile.Write(ref _received, _received + bytes);
        if (IsOver(read))
            EndRead(read);
    }

    /// <summary>
    /// Ring thread: what is held goes to the read. A ring that had stopped receiving, for the reader was behind, may go on, and whoever calls sees to that: from here, it would receive in the middle of this, where what is
    /// copied goes.
    /// </summary>
    private void Bring(DirectRead read)
    {
        int copied = Copy(read.Room, out SequencePosition to);
        if (copied > 0)
        {
            read.Filled(copied);
            var last = (InputSegment)to.GetObject()!;
            Volatile.Write(ref _examined, last.RunningIndex + to.GetInteger());
            Consume(last, to.GetInteger());
            if (IsPaused && _received - _examined <= limit / 2)
                Interlocked.Exchange(ref _paused, 0);
        }

        // The segments that the reader keeps until the ring has used those it gave are the ring's too for now: it made others meanwhile
        while (_read is { } kept)
        {
            _read = kept.Below;
            kept.Below = _spare;
            _spare = kept;
        }

        _readCount = 0;
    }

    private bool IsClosed => Volatile.Read(ref _stack) == s_closed;

    private bool IsOver(DirectRead read) => read.IsFull || _ended || read.IsGivenUp || IsClosed;

    /// <summary>Ring thread, while the kernel has nothing of the read: the reader goes on, and has back what it has.</summary>
    private void EndRead(DirectRead read)
    {
        _running = null;
        bool isClosed = IsClosed, isLost = !read.IsFull && !_ended && !isClosed;
        if (isClosed)
            ReleaseHeld();
        else if (_head is null && !isLost)
            Volatile.Write(ref _examined, _received); // what is left of what came, if something is, was not looked at
        read.End(read.IsFull ? null : isClosed ? Completed() : _error, isLost, _received);
    }

    /// <summary>The reader gave a read up: what had come, from <paramref name="position"/> on, is there to be read again. Nothing else is held: the read had taken it.</summary>
    public void PutBack(ReadOnlySpan<byte> bytes, long position)
    {
        Volatile.Write(ref _examined, position);
        InputSegment? first = null, last = null;
        while (!bytes.IsEmpty)
        {
            int length = Math.Min(bytes.Length, Block.Large);
            Block block = Block.Rent(length);
            bytes[..length].CopyTo(block.FreeSpan);
            var segment = new InputSegment();
            segment.Set(block, length, position, isPiece: false);
            last?.Append(segment);
            last = segment;
            first ??= segment;
            bytes = bytes[length..];
            position += length;
        }

        (_head, _tail, _headIndex) = (first, last, 0);
    }

    /// <summary>Any thread: the ring has stopped, and sees to no read any more.</summary>
    public void RefuseRead(Exception failure) => _direct?.Refuse(failure);

    /// <summary>The connection is over: what a read that nobody awaited had goes back, and what the ring gave a reader that waited as the connection was disposed of (<see cref="Add"/>), behind <see cref="Complete"/>.</summary>
    public void LetGo()
    {
        _direct?.LetGo();
        ReleaseHeld();
    }

    [DoesNotReturn]
    private static void ThrowMisuse() => throw new InvalidOperationException("Concurrent reads or writes are not supported.");
}
