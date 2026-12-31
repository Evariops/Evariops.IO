using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Threading.Tasks.Sources;
using Evariops.IO.Rings.Interop;
using Microsoft.Win32.SafeHandles;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// What Kestrel writes to a connection, sent by whoever may: the thread that flushes, or the connection's ring. One writer
/// at a time, one sender at a time, on any threads, and neither waits for the other: a chain of blocks changes hands with
/// one atomic exchange, and belongs to whoever holds it.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RingOutput(RingConnection connection, long limit)
    : PipeWriter, IValueTaskSource<FlushResult>, IThreadPoolWorkItem, IRingDeferred
{
    /// <summary>What is written before a flush leaves by pieces of this size, while its bytes are in the processor's cache.</summary>
    private const int Piece = 64 * 1024;

    /// <summary>What a flush on the ring leaves for the end of the batch, to leave with what the same code flushes next.</summary>
    private const int DeferredAtMost = 16 * 1024;

    /// <summary>
    /// The same for a connection with TLS: a full record, 16,384 bytes and some 22 around them. The rest of the response comes
    /// one flush later. Without TLS a response of that size is whole, and waiting for the others costs it a tenth of its latency.
    /// </summary>
    private const int DeferredOfRecords = 17 * 1024;

    private const int Vectors = 32; // blocks per call

    // Between the writer and the sender: null, nobody sends; this mark, a sender is at work and nothing waits for it;
    // otherwise a chain that waits for the sender at work. Only the writer puts chains there
    private static readonly Block s_sending = Block.Mark();
    private Block? _waiting;

    // The writer
    private Block? _first, _last;  // the chain being written, not handed over yet
    private Block? _joined;        // the block its first bytes are in, when that one was handed over already (Join)...
    private int _joinedAt;         // ... from there
    private Block? _tail;          // the last block handed over: the last of the chain that waits, if one does
    private long _written;         // handed over so far
    private long _building;        // written since
    private long _unflushed;       // since the last flush
    private int _completed;        // 1: the writer is done, all it wrote is handed over
    private bool _lends;           // the next flush, or the one that waits, ends when all is sent: the application's memory is in it
    private LentMemory? _lent;     // what WriteLentAsync lends, one write after the other: no flush ends before all of it is back
    private MemoryHandle[] _pins = []; // that memory, which the collector leaves where it is...
    private int _pinned;           // ... and in how many pieces: whoever puts 0 back lets go of them, once

    // The sender
    private Block? _toSend;        // the chain it holds, from the block it is at
    private long _sent;
    private bool _ringSends;       // ring thread: the ring is the sender...
    private bool _deferred;        // ... and starts at the end of the batch
    private volatile bool _over;   // nothing is sent any more...
    private volatile bool _finished; // ... and nobody is there to give back what the writer hands over

    // The wait of a flush, when the peer is slower than the application
    private RingAwaiter _awaiter;
    private RingWaiter _waiter;    // who the writer is
    private int _isWaiting;        // the number of the wait, or 0: whoever puts 0 back resumes the writer, once
    private int _waits;
    private int _cancelled;        // CancelPendingFlush
    private CancellationToken _token;
    private CancellationTokenRegistration _registration;
    private TokenOfWait? _tokenOfWait;
    private short _version;
    private bool _waited; // the writer left its thread, unless there was room at once

    private bool _cuts;   // the flush at hand, once given up, has the connection cut: its peer has a part of what it sends (WriteLentAsync)

    /// <summary>What a flush's token cancels: that wait, and no later one.</summary>
    private sealed class TokenOfWait(RingOutput output, int wait, bool cuts)
    {
        private int _cancelled;

        public bool IsCancelled => Volatile.Read(ref _cancelled) != 0;

        public void Cancel()
        {
            Interlocked.Exchange(ref _cancelled, 1); // a full fence before the wait is looked at: if it is over, whoever ended it sees this
            if (cuts)
            {
                if (Volatile.Read(ref output._isWaiting) == wait)
                    output.GiveUp(); // the end of the connection ends the wait, once the kernel has let go of what it sends
            }
            else if (Interlocked.CompareExchange(ref output._isWaiting, 0, wait) == wait)
            {
                output.ResumeOnPool();
            }
        }
    }

    private void GiveUp() => connection.CutFor(GivenUp);

    private const string GivenUp = "A write was given up.";

    /// <summary>The bytes that left without being read (the sender; tests).</summary>
    internal long FromFiles;

    /// <summary>The bytes that the application lent (the writer; tests).</summary>
    internal long FromMemory;

    /// <summary>Whether nothing is left to send, nor will be (any thread).</summary>
    public bool IsFinished => _finished;

    /// <summary>The bytes the socket took so far (any thread).</summary>
    public long Sent => Volatile.Read(ref _sent);

    // ---- Writing ----------------------------------------------------------------------------------------

    public override Memory<byte> GetMemory(int sizeHint = 0)
    {
        Block? last = _last;
        return last is not null && last.Left >= Math.Max(sizeHint, 1) ? last.Free : MoreMemory(sizeHint);
    }

    private Memory<byte> MoreMemory(int sizeHint)
    {
        Block block = Extend(sizeHint);
        return block.IsWritten ? FileMemory.OfLength(block.Left) : block.Free;
    }

    public override Span<byte> GetSpan(int sizeHint = 0)
    {
        Block? last = _last;
        return (last is not null && last.Left >= Math.Max(sizeHint, 1) ? last : Extend(sizeHint)).FreeSpan;
    }

    private Block Extend(int sizeHint)
    {
        ObjectDisposedException.ThrowIf(_completed != 0, this);
        if (_building >= Piece)
            HandOver(now: true); // a large response: this piece leaves while the next is written, in memory just used
        if (_last is null && Join(sizeHint))
            return _last!;

        // The first block of a response is a small one: most need no other
        Block block = sizeHint == ForPiece && _offered is { } offered ? offered
            : Block.Rent(Math.Max(sizeHint, _building == 0 && _unflushed < Piece ? Block.Small : Block.Large));
        Append(block);
        return block;
    }

    private void Append(Block block)
    {
        if (_first is null)
            _first = block;
        else
            _last!.Next = block;
        _last = block;
    }

    // ---- Files, and memory of the application ---------------------------------------------------------------

    /// <summary>The memory asked for by who has such a piece to write: a size that nobody else asks for, and that no block has.</summary>
    private const int ForPiece = Block.Large + 1;
    private Block? _offered;

    /// <summary>
    /// The connection's writer, through <paramref name="writer"/>, the server's own for the response: a piece of a file is
    /// written as if it had been read into memory, and leaves from the system's cache. The server counts its bytes and never
    /// looks at them. False when something else stands between the response and the socket (chunks, TLS, another protocol):
    /// nothing is written, and the bytes must be read.
    /// </summary>
    public bool TryWriteFile(PipeWriter writer, SafeFileHandle file, long position, int length) =>
        TryWrite(writer, Block.OfFile(file, position, length), length);

    /// <summary>
    /// The length from which on a copy of the application's memory costs more than to hold it and to wait for the socket.
    /// Against a copy, at the same number of requests per second: at 128 KiB, 15 % less processor time, median and p99 lower by
    /// 14 and 12 %; at 256 KiB, 22, 13 and 14 %. At 64 KiB, 4 % less processor time, and a p99 up to twice as long once the
    /// client is the slower of the two: not worth it.
    /// </summary>
    public const int WorthLending = 128 * 1024;

    /// <summary>
    /// The writer: sends <paramref name="memory"/> from where it is, and ends once nobody reads it any more, whatever became
    /// of the connection. Null when something stands between it and the socket: nothing is written, and it must be copied.
    /// </summary>
    public async ValueTask<FlushResult?> WriteLent(PipeWriter writer, ReadOnlyMemory<byte> memory, CancellationToken cancellationToken)
    {
        using MemoryHandle pinned = memory.Pin();
        var lent = new LentMemory();
        if (!TryWriteMemory(writer, lent, AddressOf(pinned), memory.Length))
            return null;
        bool isFlushed = false;
        try
        {
            FlushResult flushed = await writer.FlushAsync(cancellationToken).ConfigureAwait(false);
            isFlushed = true;
            return flushed;
        }
        finally
        {
            if (!lent.IsBack)
                await TakeBack(lent, isFlushed).ConfigureAwait(false);
        }
    }

    private static unsafe nint AddressOf(MemoryHandle pinned) => (nint)pinned.Pointer;

    /// <summary>
    /// As a piece of a file, memory of the application, pinned at <paramref name="address"/>. The next flush ends once all is sent, and
    /// <see cref="LentMemory.UntilBack"/> tells when the memory is the application's again. When this is false, it is.
    /// </summary>
    public bool TryWriteMemory(PipeWriter writer, LentMemory lent, nint address, int length)
    {
        if (!TryWrite(writer, Block.OfMemory(lent, address, length), length))
            return false;
        FromMemory += length;
        return _lends = true;
    }

    /// <summary>
    /// The writer, when its flush ended before the kernel took all of <paramref name="lent"/>: the flush was given up, or the
    /// connection ended. Over when nobody can read that memory any more, and not before.
    /// </summary>
    public Task TakeBack(LentMemory lent, bool isFlushed)
    {
        bool isHere = _last?.Lent == lent; // the server, which had cut the connection, flushed nothing: no sender has it
        if (isHere)
            lent.GiveBack();
        if (isHere || !isFlushed) // these bytes will miss; and a peer that takes none would hold them for as long as it wants
            GiveUp();
        return lent.UntilBack();
    }

    /// <summary>Below this many bytes a piece, a call to the kernel for every <see cref="Vectors"/> of them costs more than to copy them side by side.</summary>
    private const int LeastPieces = 4096;

    /// <summary>
    /// The writer: sends <paramref name="pieces"/> from where they are, one behind the other, after what was written and with it. The wait is the connection's own, which nothing ends as long as one of them
    /// may be read: neither the end of the connection, nor the token, which cuts it. Where a copy costs less, they are copied.
    /// </summary>
    public ValueTask<FlushResult> WriteLentAsync(ReadOnlySpan<ReadOnlyMemory<byte>> pieces, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_completed != 0, this);
        if (_awaiter.IsSet || _lent is { IsBack: false })
            ThrowMisuse(); // before anything is written: the memory of the one that waits is the kernel's
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<FlushResult>(cancellationToken);
        LetGo(); // of a write that nobody awaited

        long length = 0;
        foreach (ReadOnlyMemory<byte> piece in pieces)
            length += piece.Length;
        if (_over)
        {
            // The flush says so
        }
        else if (length >= WorthLending && length / pieces.Length >= LeastPieces)
        {
            Lend(pieces);
            FromMemory += length;
        }
        else
        {
            foreach (ReadOnlyMemory<byte> piece in pieces)
                this.Write(piece.Span);
        }

        return Flush(now: length > DeferredAtMost, cuts: true, cancellationToken);
    }

    private void Lend(ReadOnlySpan<ReadOnlyMemory<byte>> pieces)
    {
        LentMemory lent = _lent ??= new LentMemory(0);
        if (_pins.Length < pieces.Length)
            _pins = new MemoryHandle[pieces.Length];
        int pinned = 0;
        try
        {
            for (; pinned < pieces.Length; pinned++)
                _pins[pinned] = pieces[pinned].Pin(); // the application's code, for memory that it manages itself
        }
        finally
        {
            Volatile.Write(ref _pinned, pinned);
            if (pinned < pieces.Length)
                LetGo(); // nothing was written
        }

        lent.Lend(pieces.Length);
        int written = 0;
        try
        {
            for (; written < pieces.Length; written++)
            {
                Block block = Block.OfMemory(lent, AddressOf(_pins[written]), pieces[written].Length);
                block.Written = block.Capacity;
                Append(block);
                _building += block.Written;
            }
        }
        catch
        {
            lent.Lend(written); // no memory for the rest: what is there goes back, and what it was to follow is of no use alone
            Discard();
            LetGo();
            GiveUp();
            throw;
        }
    }

    /// <summary>Any thread, once nobody reads it: the collector may move the memory that was lent.</summary>
    internal void LetGo()
    {
        if (Volatile.Read(ref _pinned) == 0)
            return;
        for (int i = Interlocked.Exchange(ref _pinned, 0) - 1; i >= 0; i--)
        {
            _pins[i].Dispose();
            _pins[i] = default;
        }
    }

    private bool TryWrite(PipeWriter writer, Block piece, int length)
    {
        _offered = piece;
        try
        {
            if (!FileMemory.Is(writer.GetMemory(ForPiece)))
                return false;
            writer.Advance(length); // the server counts it, even if the connection ended meanwhile and it goes no further: not to be written again
            return true;
        }
        finally
        {
            _offered = null;
            piece.Seal();
            if (_last != piece)
                piece.Return(); // nobody took it
        }
    }

    /// <summary>
    /// The last flush still waits for its sender: what comes next is written right after it, in the same block. The
    /// responses to a hundred requests received together leave as one run of bytes, which the kernel copies in one go.
    /// </summary>
    private bool Join(int sizeHint)
    {
        const int Enough = 256; // for the headers of a response in one piece
        if (_tail is not { } tail || !HasWaiting || tail.Left < Math.Max(sizeHint, Enough) || !tail.TryHold())
            return false;
        if (!HasWaiting)
        {
            tail.Return(); // it left meanwhile: the block may be another connection's already
            return false;
        }

        _joinedAt = tail.Written; // ours: only this writer puts chains there, and this is the last one's last block
        _joined = _last = tail;
        return true;
    }

    /// <summary>The writer: whether what it handed over last waits for its sender.</summary>
    private bool HasWaiting => Volatile.Read(ref _waiting) is { } waiting && waiting != s_sending;

    public override void Advance(int bytes)
    {
        if (bytes == 0)
            return;
        Block? last = _last;
        if (last is null || (uint)bytes > (uint)last.Left)
            throw new ArgumentOutOfRangeException(nameof(bytes));
        last.Written += bytes;
        _building += bytes;
        _unflushed += bytes;
    }

    public override bool CanGetUnflushedBytes => true;

    public override long UnflushedBytes => _unflushed;

    /// <summary>Gives what was written to the sender, or sends it when there is none.</summary>
    private void HandOver(bool now)
    {
        if (_building == 0)
            return; // memory asked for, nothing written
        _written += _building;
        _building = 0;
        Block? first = _first, last = _last!;
        for (Block? block = first; block is not null; block = block.Next)
            block.End = block.Written;
        _first = _last = null;
        Block? joined = _joined;
        _joined = null;
        bool onRing = connection.Ring.IsCurrent;

        // What waits is taken back, to leave with this. On the ring, when the ring is the sender, nobody else looks at it
        Block? waiting = Volatile.Read(ref _waiting);
        if (waiting is not null && waiting != s_sending)
        {
            bool stays = onRing && _ringSends;
            if (stays || Interlocked.CompareExchange(ref _waiting, s_sending, waiting) == waiting)
            {
                if (joined is not null)
                {
                    joined.End = joined.Written; // its last block, longer
                    joined.Return();
                }

                if (first is not null)
                {
                    waiting.Last!.Next = first;
                    waiting.Last = _tail = last;
                }

                if (stays)
                    Hurry(now);
                else
                    Put(waiting, onRing, now);
                return;
            }
        }

        if (joined is not null)
        {
            if (joined.Written == _joinedAt)
            {
                joined.Return(); // left before anything was added
            }
            else
            {
                Block part = joined.Part(_joinedAt);
                part.End = part.Written;
                part.Next = first;
                first = part;
                if (last == joined)
                    last = part;
            }
        }

        first!.Last = _tail = last;
        Put(first, onRing, now);
    }

    /// <summary>The writer: a chain waits for the sender at work; without one, this thread chooses who sends it.</summary>
    private void Put(Block chain, bool onRing, bool now)
    {
        RaceWindow.At(RaceWindow.ChainHandedOver);
        if (Interlocked.Exchange(ref _waiting, chain) is null)
            Send(now);
        else if (_finished)
            DropWaiting(); // the connection was cut meanwhile: the mark there was the last sender's, which looked before this chain came
        else if (onRing)
            Hurry(now);
        else if (_burst < Bursts)
            _burst++; // it leaves with another: what a burst is
    }

    /// <summary>Ring thread: what it was to send at the end of the batch leaves now, if that is asked.</summary>
    private void Hurry(bool now)
    {
        if (now && _deferred)
        {
            _deferred = false;
            SendAll(onRing: true);
        }
    }

    // ---- Which thread sends -----------------------------------------------------------------------------
    // The ring, when it can, whichever thread flushes: one submission for all the connections it serves, and one send for
    // the streams of an HTTP/2 connection that answer one after the other. But waking it for one response costs more than
    // to send that response from here: one connection, whose requests end on the thread pool, takes 41 us per request and
    // not 81. RingThread.ShouldServeOthers decides, and Round for a message to many.

    private static readonly long s_together = Stopwatch.Frequency / 50_000; // 20 us: flushes that close arrive while a ring wakes
    private long _lastFlush, _receivedThen;
    private const int Bursts = 8;
    private int _burst;            // 0 to 8: whether the flushes of other threads come close together lately
    private PoolSend? _onPool;

    private sealed class PoolSend(RingOutput output) : IThreadPoolWorkItem
    {
        public void Execute() => output.SendAll(onRing: false);
    }

    /// <summary>The writer's thread, whose chain found no sender: chooses one.</summary>
    private void Send(bool now)
    {
        RingThread ring = connection.Ring;
        if (ring.IsCurrent)
        {
            if (now)
                SendAll(onRing: true);
            else
                SendWithBatch();
            return;
        }

        if (!now && !connection.IsServedByAnotherRing) // it was given for want of time there: it does not wait for that ring
        {
            long time = Stopwatch.GetTimestamp(), received = connection.BytesReceived;
            bool unasked = received == _receivedThen; // a near peer sends its next request in less than 20 us
            _receivedThen = received;
            bool toMany = t_round.IsToMany(this, time, unasked, ring);
            if (IsBurst(time, unasked))
            {
                System.Threading.ThreadPool.UnsafeQueueUserWorkItem(_onPool ??= new PoolSend(this), preferLocal: false);
                return;
            }

            if (toMany || ring.ShouldServeOthers)
            {
                connection.SendOnRing();
                return;
            }
        }

        SendAll(onRing: false);
    }

    /// <summary>
    /// The connections a thread flushed one after the other. When one piece of code writes to many (a message to everyone in a
    /// room), each send made here delays all those behind it, while the rings of these connections sleep: they are woken
    /// instead, and send while the code writes on.
    /// </summary>
    private struct Round
    {
        // Against never waking them: 2 % fewer messages with 20 connections, 27 % more with 50, 84 with 100, 268 with 1,000.
        // With 8 here, 18 % fewer with 20: the round is over before a ring is up. With 32, nothing gained with 50
        private const int Many = 16;

        private int _to, _length;
        private long _last, _notBefore;
        private long _completed; // by the thread pool, noted once the round is long enough; -1 before

        /// <summary>Told of each flush of the thread: whether it is one of many, that <paramref name="ring"/>, asleep, had better be woken for.</summary>
        public bool IsToMany(RingOutput output, long now, bool unasked, RingThread ring)
        {
            int to = RuntimeHelpers.GetHashCode(output); // who it was, without keeping it alive
            bool follows = unasked && to != _to && now - _last < s_together;
            _to = to;
            _last = now;
            if (!follows || now < _notBefore)
            {
                _length = 0;
                _completed = -1;
                return false;
            }

            if (++_length < Many || !ring.IsAsleep)
                return false;

            // The tasks of a thread pool that has many of them to run follow each other as closely (each writes to its own
            // connection), and lose from 9 to 42 % if the rings are woken for them: the pool runs other work meanwhile,
            // and counts it
            long completed = System.Threading.ThreadPool.CompletedWorkItemCount;
            if (_completed < 0)
            {
                _completed = completed;
                return false;
            }

            if (completed == _completed)
                return true;
            _notBefore = now + Stopwatch.Frequency / 1000; // the count is read thread by thread: not at each flush
            return false;
        }
    }

    [ThreadStatic]
    private static Round t_round;

    private bool IsBurst(long now, bool unasked)
    {
        bool close = now - _lastFlush < s_together && unasked;
        _lastFlush = now;
        _burst = close ? Math.Min(_burst + 1, Bursts) : Math.Max(_burst - 1, 0);
        return _burst >= Bursts / 2;
    }

    /// <summary>Ring thread: whether the ring has nothing to send for this connection, now or at the end of the batch.</summary>
    public bool IsLeftToOthers => !_ringSends && !_deferred;

    /// <summary>Ring thread: the ring sends at the end of the batch.</summary>
    public void SendWithBatch()
    {
        _ringSends = true;
        _deferred = true;
        connection.Ring.Defer(this);
    }

    public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<FlushResult>(cancellationToken);
        long unflushed = _unflushed;
        return Flush(now: unflushed > DeferredAtMost && !(unflushed <= DeferredOfRecords && connection.HasRecords && connection.Ring.IsCurrent), cuts: false, cancellationToken);
    }

    private ValueTask<FlushResult> Flush(bool now, bool cuts, CancellationToken cancellationToken)
    {
        _unflushed = 0;
        if (_over)
        {
            Discard();
            return new ValueTask<FlushResult>(new FlushResult(isCanceled: false, isCompleted: true));
        }

        HandOver(now);
        if (IsLentBack && (_written - Volatile.Read(ref _sent) < (_lends ? 1 : limit) || HasNews))
        {
            _lends = false;
            LetGo();
            return new ValueTask<FlushResult>(Result());
        }

        _cuts = cuts;
        _token = cancellationToken;
        return new ValueTask<FlushResult>(this, _version);
    }

    private FlushResult Result() =>
        new(isCanceled: Volatile.Read(ref _cancelled) != 0 && Interlocked.Exchange(ref _cancelled, 0) != 0, isCompleted: _over);

    private bool HasNews => _over || Volatile.Read(ref _cancelled) != 0;

    /// <summary>Whether nobody reads what <see cref="WriteLentAsync"/> lent, nor will. Read before what else a wait is for: who gives the last piece back says the rest after it, then looks for who waits.</summary>
    private bool IsLentBack => _lent is null || _lent.IsBack;

    /// <summary>Whether the flush that waits is over. While memory of the application is lent, nothing but its return ends it.</summary>
    private bool IsFlushed => IsLentBack && (HasNews || HasRoom);

    /// <summary>Whether the peer took enough for the writer to go on.</summary>
    private bool HasRoom => _written - Volatile.Read(ref _sent) <= (_lends ? 0 : limit / 2);

    public override void CancelPendingFlush()
    {
        Interlocked.Exchange(ref _cancelled, 1);
        ResumeWriter();
    }

    public override void Complete(Exception? exception = null)
    {
        if (_completed != 0)
            return;
        _unflushed = 0;
        if (!_over)
            HandOver(now: true);
        Discard(); // memory asked for and never written
        Interlocked.Exchange(ref _completed, 1); // after the last chain: a sender that reads it finds that chain
        if (Interlocked.CompareExchange(ref _waiting, s_sending, null) is null)
            Finish(); // nobody sends, and nothing is left. Otherwise the sender finishes
    }

    /// <summary>Nobody will send what is being written: its blocks go back.</summary>
    private void Discard()
    {
        Block? block = _first;
        _joined?.Return();
        _first = _last = _joined = null;
        _building = 0;
        while (block is not null)
        {
            Block? next = block.Next;
            block.Next = null;
            block.Return();
            block = next;
        }
    }

    // ---- A flush that waits -----------------------------------------------------------------------------

    ValueTaskSourceStatus IValueTaskSource<FlushResult>.GetStatus(short token)
    {
        if (token != _version)
            ThrowMisuse();
        return IsFlushed ? ValueTaskSourceStatus.Succeeded : ValueTaskSourceStatus.Pending;
    }

    void IValueTaskSource<FlushResult>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        if (token != _version || _awaiter.IsSet)
            ThrowMisuse();
        _awaiter.Set(continuation, state, flags);
        _waited = true;
        _waiter = connection.Waiter;
        if (++_waits == 0)
            _waits = 1;
        int wait = _waits;
        TokenOfWait? watched = null;
        if (_token.CanBeCanceled)
        {
            watched = _tokenOfWait = new TokenOfWait(this, wait, _cuts);
            _registration = _token.UnsafeRegister(static s => ((TokenOfWait)s!).Cancel(), watched);
        }

        Interlocked.Exchange(ref _isWaiting, wait); // a full fence before the sender's count is looked at again: one side sees the other
        bool isGivenUp = watched is not null && watched.IsCancelled;
        if (isGivenUp && _cuts)
            GiveUp(); // before it waited, which the token did not see
        if ((IsFlushed || (isGivenUp && !_cuts)) && Interlocked.CompareExchange(ref _isWaiting, 0, wait) == wait)
            ResumeOnPool(); // never from here: the writer is still on the stack
    }

    private void ResumeOnPool() => System.Threading.ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);

    FlushResult IValueTaskSource<FlushResult>.GetResult(short token)
    {
        if (token != _version || !IsLentBack) // asked too early, it would say that the memory is free
            ThrowMisuse();
        _version++;
        if (_waited)
            connection.TookThread();
        _waited = false;
        _lends = false;
        LetGo();
        if (_token.CanBeCanceled)
            EndToken();
        return Result();
    }

    private void EndToken()
    {
        CancellationToken asked = _token;
        bool cancelled = _tokenOfWait is { } wait && wait.IsCancelled;
        _registration.Unregister(); // not Dispose, which waits for a callback that runs
        _registration = default;
        _token = default;
        _tokenOfWait = null;
        if (!cancelled)
            return;
        if (_cuts)
            GiveUp(); // cancelled as it ended: who is told that it was given up finds the connection cut, always
        throw new OperationCanceledException(asked);
    }

    /// <summary>
    /// Any thread: the writer goes on, if it waits, for something that is said already. That wait and no other: the next one may be for memory that is lent. If that is what
    /// this one waits for, whoever gives the last of it back comes here after that.
    /// </summary>
    private void ResumeWriter()
    {
        int wait = Volatile.Read(ref _isWaiting);
        if (wait == 0 || !IsLentBack)
            return;
        RaceWindow.At(RaceWindow.WriterFound);
        if (Interlocked.CompareExchange(ref _isWaiting, 0, wait) == wait)
            Resume();
    }

    private void Resume()
    {
        RingThread ring = connection.Ring;
        if (connection.ServesOnRing && _awaiter.MayRunOn(ring))
        {
            _awaiter.RunOn(ring, connection.Requests, request: _waiter == RingWaiter.LostRequest);
            return;
        }

        ResumeOnPool();
    }

    void IThreadPoolWorkItem.Execute() => _awaiter.RunOnPool();

    // ---- Sending ----------------------------------------------------------------------------------------
    // The sender is whoever put the first chain in _waiting (it was null), until it puts null back.

    /// <summary>Ring thread, at the end of a batch.</summary>
    void IRingDeferred.RunDeferred()
    {
        if (!_deferred)
            return; // it left already
        _deferred = false;
        SubmitNext();
    }

    /// <summary>
    /// The sender takes the next chain; false when there is none, and its part ended. Another may be the sender by then,
    /// with a chain in <see cref="_toSend"/>: the one that leaves writes nothing there.
    /// </summary>
    private bool TakeNext(bool onRing)
    {
        if (NextChain(onRing) is not { } chain)
            return false;
        _toSend = chain;
        return true;
    }

    /// <summary>The next chain to send, or null: there is none, and the sender's part ended.</summary>
    private Block? NextChain(bool onRing)
    {
        while (true)
        {
            bool last = _over || Volatile.Read(ref _completed) != 0; // read before the chain: nothing is handed over after it
            Block chain = Interlocked.Exchange(ref _waiting, s_sending)!;
            if (chain != s_sending)
            {
                if (!_over)
                    return chain;
                Return(chain);
            }
            else if (last)
            {
                if (onRing)
                    _ringSends = false;
                Finish(); // the mark stays: nobody sends any more
                return null;
            }
            else if (Interlocked.CompareExchange(ref _waiting, null, s_sending) == s_sending)
            {
                // Nobody sends from here on. An end that came meanwhile saw a sender at work, and left it the rest
                if ((!_over && Volatile.Read(ref _completed) == 0) || Interlocked.CompareExchange(ref _waiting, s_sending, null) is not null)
                {
                    if (onRing)
                        _ringSends = false; // the ring's thread alone reads it: nobody took it over
                    RaceWindow.At(RaceWindow.SenderLeft);
                    return null;
                }
            }
        }
    }

    /// <summary>The sender, on any thread: sends until nothing is left, or until the socket is full.</summary>
    private void SendAll(bool onRing)
    {
        if (onRing)
            _ringSends = true;
        while (true)
        {
            if (_over)
            {
                Return(_toSend);
                _toSend = null;
            }

            if (_toSend is null && !TakeNext(onRing))
                return;

            int errno = SendChain();
            ResumeWriterIfRoom();
            if (errno == 0)
                continue;
            if (errno == EAGAIN)
            {
                connection.AwaitRoom(onRing); // the peer is slower: the ring goes on from here (OnRoom), and is the sender until then
                return;
            }

            Fail(errno); // over: the next turn of the loop ends the sender's part
        }
    }

    /// <summary>
    /// The sender: the writer goes on, if there is room for what it waits with. That wait and no other: it may have ended by
    /// itself meanwhile, and the next one be for more room, with memory of the application.
    /// </summary>
    private void ResumeWriterIfRoom()
    {
        int wait = Volatile.Read(ref _isWaiting);
        if (wait == 0 || !IsLentBack || !HasRoom)
            return;
        RaceWindow.At(RaceWindow.RoomFound);
        if (Interlocked.CompareExchange(ref _isWaiting, 0, wait) == wait)
            Resume();
    }

    /// <summary>Sends the chain with calls that do not wait: 0, or the error that stopped it.</summary>
    private unsafe int SendChain()
    {
        IoVec* vectors = stackalloc IoVec[Vectors];
        while (_toSend is { } block)
        {
            nint sent;
            long asked = block.End - block.Start;
            if (block.Lent is { IsBack: true })
                return ECANCELED; // taken back: what follows it would come in its place
            if (RaceWindow.CallError() is > 0 and var refused)
                return refused;
            if (block.IsFile)
            {
                sent = SendFile(block, asked);
            }
            else if (block.Next is null)
            {
                sent = send(connection.Descriptor, block.Address + block.Start, (nuint)asked, MSG_DONTWAIT | MSG_NOSIGNAL);
            }
            else
            {
                int count = Describe(block, vectors, out asked, out bool isWhole);
                MsgHdr message = new() { msg_iov = (nint)vectors, msg_iovlen = (nuint)count };
                sent = sendmsg(connection.Descriptor, (nint)(&message), MSG_DONTWAIT | MSG_NOSIGNAL | (isWhole ? 0 : MSG_MORE));
            }

            if (sent < 0)
            {
                int errno = Marshal.GetLastPInvokeError();
                if (errno == EINTR)
                    continue;
                return errno;
            }

            Took(sent);
            if (sent < asked)
                return EAGAIN; // the socket is full: asked again, it would say so
        }

        return 0;
    }

    /// <summary>
    /// The pages of the file go to the socket as they are. This call has no flag for not waiting, and the socket is a
    /// blocking one, without which a receive of the ring would not wait: it is made non-blocking for the time of the call.
    /// A receive submitted meanwhile ends with EAGAIN, and waits for bytes its other way (RingConnection, AwaitBytes).
    /// </summary>
    private unsafe nint SendFile(Block block, long asked)
    {
        if (asked == 0)
            return 0;
        int flags = GetFlags(connection.Descriptor);
        bool blocks = (flags & O_NONBLOCK) == 0;
        if (blocks)
            SetFlags(connection.Descriptor, flags | O_NONBLOCK);
        long position = block.Position, since = Stopwatch.GetTimestamp();
        nint sent = sendfile(connection.Descriptor, block.Descriptor, (nint)(&position), (nuint)asked);
        if (connection.Ring is { IsCurrent: true } ring)
            ring.ExcludeSending(since); // a hundred microseconds and more for 1 MiB
        if (sent > 0)
            FromFiles += sent;
        if (blocks)
            SetFlags(connection.Descriptor, flags);
        if (sent != 0)
            return sent;
        Marshal.SetLastPInvokeError(ENODATA); // the file is shorter than it was
        return -1;
    }

    /// <summary>The blocks of the chain that one call sends; <paramref name="isWhole"/> is false when a piece of a file follows them, or memory that was taken back.</summary>
    private static unsafe int Describe(Block first, IoVec* vectors, out long bytes, out bool isWhole)
    {
        int count = 0;
        bytes = 0;
        isWhole = true;
        for (Block? block = first; block is not null && count < Vectors; block = block.Next)
        {
            if (block.IsFile || block.Lent is { IsBack: true })
            {
                isWhole = false;
                break;
            }

            int length = block.End - block.Start;
            vectors[count++] = new IoVec { iov_base = block.Address + block.Start, iov_len = (nuint)length };
            bytes += length;
        }

        return count;
    }

    /// <summary>The socket took <paramref name="bytes"/> more: the blocks that left go back.</summary>
    private void Took(long bytes)
    {
        long left = bytes;
        while (_toSend is { } block && left >= block.End - block.Start)
        {
            left -= block.End - block.Start;
            _toSend = block.Next;
            block.Next = null;
            block.Return();
        }

        if (left > 0)
            _toSend!.Start += (int)left;
        Interlocked.Exchange(ref _sent, _sent + bytes); // a full fence before the writer's wait is looked at (OnCompleted)
    }

    /// <summary>Ring thread: the next chain goes to the kernel with the ring's next submission.</summary>
    private void SubmitNext()
    {
        if (_toSend is null && !TakeNext(onRing: true))
            return;
        if (!TrySubmit(_toSend!))
            SendAll(onRing: true);
    }

    private unsafe bool TrySubmit(Block first)
    {
        UringEngine uring = connection.Ring.Uring!;
        if (first.IsFile || first.Lent is { IsBack: true })
            return false;
        if (first.Next is null)
            return connection.Sending(uring.Send(connection.Descriptor, connection.Stream, first.Address + first.Start, first.End - first.Start));
        nint scratch = uring.Scratch(sizeof(MsgHdr) + Vectors * sizeof(IoVec));
        if (scratch == 0)
            return false;
        var vectors = (IoVec*)(scratch + sizeof(MsgHdr));
        int count = Describe(first, vectors, out _, out bool isWhole);
        if (!isWhole)
            return false; // a piece of a file leaves by a call of its own: they go together
        *(MsgHdr*)scratch = new MsgHdr { msg_iov = (nint)vectors, msg_iovlen = (nuint)count };
        return connection.Sending(uring.SendMessage(connection.Descriptor, connection.Stream, scratch));
    }

    /// <summary>Ring thread: the kernel's answer to a send it was handed.</summary>
    public void OnSent(int result)
    {
        if (result < 0)
        {
            if (result is not (-EINTR or -EAGAIN or -ECANCELED))
                Fail(-result);
            SendAll(onRing: true);
            return;
        }

        Took(result);
        ResumeWriterIfRoom();
        if (_toSend is null)
            SubmitNext();
        else
            SendAll(onRing: true); // more blocks than one call takes, or a send cut short
    }

    /// <summary>Ring thread: the socket takes bytes again, or the wait for that was cancelled.</summary>
    public void OnRoom(int result)
    {
        if (result < 0 && result != -ECANCELED)
            Fail(-result);
        SendAll(onRing: true);
    }

    /// <summary>The sender: the socket failed. Nothing is sent any more.</summary>
    private void Fail(int errno)
    {
        connection.SendFailed(errno);
        _over = true;
        ResumeWriter(); // it learns it from the flush that waits, or from its next one
    }

    private static void Return(Block? chain)
    {
        while (chain is not null)
        {
            Block? next = chain.Next;
            chain.Next = null;
            chain.Return();
            chain = next;
        }
    }

    /// <summary>
    /// The sender's last act: nobody sends any more. The writer may hand a chain over at this very moment: it writes the chain
    /// then looks at the flag, and this does the contrary, with full fences. One of the two finds the chain, and gives it back.
    /// </summary>
    private void Finish()
    {
        _over = true;
        _finished = true;
        DropWaiting();
        connection.SendingOver();
        ResumeWriter();
    }

    private void DropWaiting()
    {
        Block? chain = Interlocked.Exchange(ref _waiting, s_sending);
        if (chain != s_sending)
            Return(chain);
    }

    /// <summary>Ring thread: the connection is cut. A sender at work sees it as it ends; without one, the output ends here.</summary>
    public void Cut()
    {
        _over = true;
        if (Interlocked.CompareExchange(ref _waiting, s_sending, null) is null)
            Finish();
        else
            ResumeWriter();
    }

    [DoesNotReturn]
    private static void ThrowMisuse() => throw new InvalidOperationException("Concurrent flushes are not supported.");
}
