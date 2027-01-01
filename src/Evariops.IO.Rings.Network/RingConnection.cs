using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Runtime.Versioning;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Network;

/// <summary>Who waits for a connection, to read from it or to write to it.</summary>
internal enum RingWaiter : byte
{
    /// <summary>The server, between two requests: its code runs without a context.</summary>
    Server,

    /// <summary>
    /// A request, or a call it makes, on the ring. It goes on with a context there, which tells the ring if it blocks, whether it waited
    /// with one or not (<c>ConfigureAwait(false)</c>). .NET's own code of a call takes it off for as long as it runs (<see cref="RingRequestContext"/>).
    /// </summary>
    Request,

    /// <summary>
    /// The same, for one that left the ring and its context: it goes on on the ring if its connection is not of those whose requests
    /// begin elsewhere for now.
    /// </summary>
    LostRequest,
}

/// <summary>
/// A connection of a server, Kestrel or another, or one that a request makes (<c>RingDial</c>), on a code ring: for life, unless that ring has more than it can serve
/// while another sleeps (<see cref="MoveTo"/>). The ring receives into its buffers for as long as the reader
/// follows, and resumes Kestrel where the bytes arrive; what Kestrel flushes is sent by the ring, or by the thread that
/// flushes when it is another (<see cref="RingOutput"/>).
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RingConnection : RingWorkItem, IRingConnection, IRingStream, IRingDeferred, IMovesBetweenRings
{
    /// <summary>The one accepted before it, among those Kestrel has not taken yet (<see cref="RingListener"/>).</summary>
    public RingConnection? Below;

    /// <summary>How many those are, with this one.</summary>
    public int CountBelow;

    private volatile RingThread _ring; // whoever sees another than before sees what was written before it (Leave for another ring)
    private readonly RingInput _input;
    private readonly RingOutput _output;
    private readonly RingListener? _listener; // null: this process made the connection
    private readonly ConnectionHost _host;

    // Made for who asks for them: one that waits for its next request needs neither (ClosedForOthers, EndOf)
    private CancellationTokenSource? _closed;
    private TaskCompletionSource? _endedForServer; // ended by Follows alone: Kestrel, which waits for it, goes on from there
    private TaskCompletionSource? _endedForOthers; // the same for the application (IRingConnectionFeature.Ended)
    private int _isClosed, _hasEnded;              // said before whoever asked is told

    // The ring's thread
    private bool _receiving;      // the kernel holds the receive...
    private bool _receivesForRead; // ... which goes where the reader wants it (DirectRead)
    private bool _receivesOnce;   // ... or to the ring's buffers, and no more than once: the reader is one that says where (ReceiveNext)
    private bool _receivesSoon;   // at the end of the batch
    private bool _readsInto;      // what came last went where the reader wanted it, and nothing came since
    private Block? _receivesInto; // the block of a receive without the ring's buffers
    private bool _hasBytes;       // the socket has something to read: bytes, or its end
    private bool _sending;        // the kernel holds a send
    private bool _awaitsRoom;     // the kernel watches for room in the socket
    private bool _awaitsBytes;    // the kernel watches for bytes: what holds the receive is that
    private bool _noMore;         // nothing more is to be received
    private bool _lingers;        // its socket is to be left to a Lingering, once the kernel has let go of the memory that it receives into...
    private Lingering? _lingering; // ... and was, with its place on the ring: neither is this one's any more
    private bool _cut;
    private bool _shut;           // written by any thread, before SendingOver shuts the socket: what is received from then on, nobody reads
    private bool _wasReset;       // by its peer: written by the ring, a hint for the sender
    private bool _isLost;         // its peer answers no more: written by whoever is told first, the other sees an end
    private bool _isBounded;      // the kernel gives up a peer that takes nothing (BoundSending): what it says then is this side's doing
    private int _doubted;         // the look at the ring's sockets that this one waits for (RingThread.Look)

    // The last block received into, if it has room, held for the next receive: that hold belongs to whoever takes the block out of here,
    // the ring for that receive, or the reader that has read what is in it
    private Block? _hasRoom;

    private Exception? _reason;   // why the connection was cut, for the server's reads
    private Exception? _reset;    // that reason, when it is that the peer has left: it needs no reset
    private int _directions = 2;  // not over yet: the last to be closes the socket
    private int _receivingOver;   // of the two halves of that direction's end (EndReceiving)

    public RingConnection(RingListener listener, RingThread ring, int descriptor)
        : this(ring, descriptor, listener.MaxReadBufferSize, listener.MaxWriteBufferSize, listener.ServesOnRing, listener.Host) =>
        (_listener, _closeTimeout) = (listener, listener.CloseTimeout);

    public RingConnection(RingThread ring, int descriptor, long maxReadBufferSize, long maxWriteBufferSize, bool servesOnRing, ConnectionHost host)
    {
        _host = host;
        _endsOnReset = host.EndsOnReset;
        _countsThreadTime = host.CountsThreadTime;
        _ring = ring;
        Descriptor = descriptor;
        ServesOnRing = servesOnRing;
        _input = new RingInput(this, maxReadBufferSize);
        _output = new RingOutput(this, maxWriteBufferSize);
    }

    public int Descriptor { get; }

    private int _stream = -1;

    /// <summary>Its id on its ring (ring thread). Whoever needs it first takes the connection in: code of that ring may write to it before its start comes.</summary>
    public int Stream => _stream >= 0 ? _stream : _stream = _ring.AddStream(this);

    /// <summary>Whether the server's code may run on the ring (<see cref="RingConnectionOptions.ResumeOnThreadPool"/>).</summary>
    public bool ServesOnRing { get; }

    private RingRequestContext? _requests;

    /// <summary>
    /// Where the code of its requests runs (<c>RingRequests</c>): made when it is first asked for, by whoever serves the
    /// connection then. One that a request made carries what that request waits for: its ring asks.
    /// </summary>
    internal RingRequestContext Requests => _requests ??= _listener is null ? _ring.RequestContext : new RingRequestContext(_ring, ofConnection: true) { Connection = this };

    private long _cameBefore; // as it came: the ring that serves the connection now may have taken nothing in since (MoveTo)

    public long CameBefore => Math.Max(Volatile.Read(ref _cameBefore), _ring.TookInAt);

    /// <summary>Who is about to wait for the connection, on this thread.</summary>
    internal RingWaiter Waiter =>
        _listener is not null && !(_requests is { } requests && requests.IsServing()) ? RingWaiter.Server
        : _ring.IsCurrent || SynchronizationContext.Current is RingRequestContext ? RingWaiter.Request : RingWaiter.LostRequest;

    // ---- What the server sees --------------------------------------------------------------------------------

    public PipeReader Input => _input;

    // ---- How long it has kept its thread ----------------------------------------------------------------
    // For a server whose connections take turns on the thread pool. Whoever waited for the peer took its thread from the pool's queue, behind the others: the count begins there. The server's
    // code takes it over for as long as it runs, and gives it back only if it never left its thread: one that awaits goes on elsewhere, perhaps before the server knows

    private readonly bool _countsThreadTime;
    private long _threadSince; // since when, or 0...
    private long _threadTime;  // ... and for how long it had kept it when the server's code last ended (milliseconds)

    /// <summary>Its reader, or its writer, waited and goes on, on the thread that calls.</summary>
    internal void TookThread()
    {
        if (_countsThreadTime)
            (_threadSince, _threadTime) = (RingThread.Current is null ? Environment.TickCount64 : 0, 0);
    }

    /// <summary>The server's code begins, on the thread that calls: since when the connection has kept it, less what the server did in between. Nothing is counted from here to <see cref="KeptThread"/>.</summary>
    internal long ThreadSince()
    {
        long since = _threadSince != 0 ? _threadSince : Environment.TickCount64 - _threadTime;
        (_threadSince, _threadTime) = (0, 0);
        return since;
    }

    /// <summary>That code ended without having left its thread, whatever it waited for there.</summary>
    internal void KeptThread(long since) => (_threadSince, _threadTime) = (0, Environment.TickCount64 - since);

    /// <summary>The bytes received so far (any thread).</summary>
    public long BytesReceived => _input.Received;

    public PipeWriter Output => _output;

    /// <summary>Where it lives: it may change between two reads (<see cref="MoveTo"/>).</summary>
    internal RingThread Ring => _ring;

    /// <summary>Whether this thread is a ring that serves it in the place of its own.</summary>
    internal bool IsServedByAnotherRing => _requests is { } requests && RingThread.Current is { } here && here.Serving == requests && here != _ring;

    /// <summary>Why it was cut, or failed; null, it was not.</summary>
    internal Exception? Reason => Volatile.Read(ref _reason);

    /// <summary>The bytes the socket took so far (any thread).</summary>
    public long BytesSent => _output.Sent;

    /// <summary>Those that the peer's kernel has said it has (any thread). Null, as the addresses are, once the descriptor may be another's.</summary>
    public long? BytesAcknowledged => AskKernel(120);

    /// <summary>Those that came to this machine (any thread), of which <see cref="BytesReceived"/> are what the ring has seen: not yet what the kernel is putting where a reader wants it.</summary>
    long? IRingConnection.BytesReceived => AskKernel(128);

    /// <summary>A count of 64 bits, <paramref name="at"/> that place of a tcp_info, which later kernels have more of (linux/tcp.h).</summary>
    private unsafe long? AskKernel(int at)
    {
        if (!TryHold())
            return null;
        int length = at + sizeof(long), asked = length;
        byte* info = stackalloc byte[length];
        int failed = getsockopt(Descriptor, IPPROTO_TCP, TCP_INFO, (nint)info, (nint)(&length));
        DirectionOver();
        return failed == 0 && length == asked ? *(long*)(info + at) : null;
    }

    /// <summary>The sender: whether the kernel still has the connection, as far as it knows.</summary>
    public unsafe bool IsThere
    {
        get
        {
            const byte TCP_CLOSE = 7;
            byte state = TCP_CLOSE; // the first of a tcp_info
            int length = 1;
            return getsockopt(Descriptor, IPPROTO_TCP, TCP_INFO, (nint)(&state), (nint)(&length)) == 0 && state != TCP_CLOSE;
        }
    }

    public CancellationToken Closed => Volatile.Read(ref _isClosed) == 0 ? ClosedForOthers() : new CancellationToken(canceled: true);

    private CancellationToken ClosedForOthers()
    {
        CancellationTokenSource? closed = Volatile.Read(ref _closed);
        if (closed is null)
        {
            RaceWindow.At(RaceWindow.EndAsked);
            var made = new CancellationTokenSource();
            closed = Interlocked.CompareExchange(ref _closed, made, null) ?? made; // a full fence, before it looks once more
            if (Volatile.Read(ref _isClosed) != 0)
                CancelClosed(); // TellClosed may have looked before this was there, and another may have taken it since
        }

        return closed.Token;
    }

    private bool _endsOnReset;

    /// <summary>Whether a peer that resets the connection is read as one that closes it. Said by the reader on any thread, and read as the reset comes: one that came first throws.</summary>
    public bool EndsOnReset
    {
        get => Volatile.Read(ref _endsOnReset);
        set => Volatile.Write(ref _endsOnReset, value);
    }

    /// <summary>What is received and sent are records of TLS: said by the server, once it knows.</summary>
    internal bool HasRecords { get; set; }

    private IPEndPoint? _remote;

    public IPEndPoint? LocalAddress => ReadEndPoint(remote: false);

    public IPEndPoint? RemoteAddress => _remote ??= ReadEndPoint(remote: true);

    /// <summary>The address of every connection of its listener; null when each has its own.</summary>
    internal EndPoint? SharedLocalAddress => _listener?.SharedLocalEndPoint;

    /// <summary>What its writer writes to, for who has a piece of a file to write there.</summary>
    public RingOutput Direct => _output;

    public ValueTask<int> ReadIntoAsync(Memory<byte> destination, CancellationToken cancellationToken = default) => _input.ReadIntoAsync(destination, cancellationToken);

    public ValueTask<FlushResult> WriteLentAsync(ReadOnlyMemory<byte> memory, CancellationToken cancellationToken = default) => _output.WriteLentAsync(new ReadOnlySpan<ReadOnlyMemory<byte>>(in memory), cancellationToken);

    public ValueTask<FlushResult> WriteLentAsync(ReadOnlySpan<ReadOnlyMemory<byte>> pieces, CancellationToken cancellationToken = default) => _output.WriteLentAsync(pieces, cancellationToken);

    /// <summary>
    /// Any thread: cuts the connection. Its peer sees a reset, not the end of a response that would be short. Without a reason,
    /// it still gets what the kernel took, then the end: Kestrel gives none, whatever the signature says, once the peer has
    /// finished sending. It may well be reading its response, which a reset would cut.
    /// </summary>
    internal void CutFor(Exception? abortReason)
    {
        if (abortReason is not null) // Kestrel's answer to a connection cut for a reason has none either: that one stays
            Volatile.Write(ref _reason, abortReason);
        Ask(Asked.Cut);
    }

    /// <summary>The same, for a reason of this library's.</summary>
    internal void CutFor(string reason) => CutFor(_host.Cut(reason));

    void IRingConnection.Abort(string reason) => CutFor(reason);

    /// <summary>The server is done with the connection: what it wrote is sent, then the socket closes.</summary>
    public async ValueTask DisposeAsync()
    {
        _input.Complete();
        _output.Complete();
        if (Interlocked.Exchange(ref _receivesOn, Over) == Alone && TryHold())
        {
            StopReading(); // it had ended its side, and reads no more: the end does not wait for that of the peer
            DirectionOver();
        }

        BoundSending(_closeTimeout);
        await EndedForServer.ConfigureAwait(false);
        _output.LetGo(); // of what a write that nobody awaited had lent
        _input.LetGo();
    }

    private readonly int _closeTimeout; // milliseconds; 0: none

    /// <summary>
    /// What is left waits for the peer, which may never take it. The kernel, which asks a peer without room again and again, is told when to give up: the send that waits then fails. One
    /// that takes something, however little, is asked anew. Nothing of ours looks at the clock, and only what is left costs a call. A peer that still sends is seen to as it does (<see cref="SeeThatItTakes"/>).
    /// </summary>
    /// <param name="most">How long it may take nothing, in milliseconds; 0: as long as it likes.</param>
    internal unsafe void BoundSending(int most)
    {
        const int TCP_USER_TIMEOUT = 18;
        if (most == 0 || _output.IsFinished || !TryHold())
            return;
        _longestStill = most * (Stopwatch.Frequency / 1000);
        Volatile.Write(ref _isBounded, true);
        _ = setsockopt(Descriptor, IPPROTO_TCP, TCP_USER_TIMEOUT, (nint)(&most), sizeof(int));
        DirectionOver();
    }

    private long _longestStill;                            // in ticks
    private long _taken = -1, _takenAt, _seenToAt;          // what the peer had acknowledged, since when, and the next look (the ring's thread)

    /// <summary>
    /// Ring thread: something came from a peer that is to take what is left. Each packet of its own puts the question of the kernel off by a fifth of a second, and one that sent more often than that was never asked: it kept its connection
    /// for as long as it liked. But whoever does this wakes the ring: it is looked at then.
    /// </summary>
    private void SeeThatItTakes()
    {
        long now = Stopwatch.GetTimestamp();
        if (now < _seenToAt || _output.IsFinished || BytesAcknowledged is not { } taken)
            return;
        if (taken != _taken)
            (_taken, _takenAt) = (taken, now);
        else if (now - _takenAt >= _longestStill)
            CutFor("The peer still sends, and takes nothing of what was left for it.");
        _seenToAt = now + _longestStill / 8;
    }

    /// <summary>
    /// The kernel asks a peer that says nothing for <paramref name="seconds"/> whether it is there, three times, and ends the connection of one that does not answer. What is on its way to a peer keeps it from asking: what it sends
    /// again and again then is the question, and it gives up after fifteen of them. With ten seconds between two at most, and not two minutes, that is as long, and a network that comes back is found sooner. The connections that a
    /// socket accepts are born with its settings.
    /// </summary>
    /// <param name="descriptor">A socket that listens, or is not connected yet.</param>
    /// <param name="seconds">0: nothing is asked.</param>
    internal static unsafe void AskWhetherItIsThere(int descriptor, int seconds)
    {
        const int SO_KEEPALIVE = 9, TCP_KEEPIDLE = 4, TCP_KEEPINTVL = 5, TCP_KEEPCNT = 6, TCP_RTO_MAX_MS = 44; // the last since Linux 6.15
        if (seconds == 0)
            return;
        Set(SOL_SOCKET, SO_KEEPALIVE, 1);
        Set(IPPROTO_TCP, TCP_KEEPIDLE, seconds);
        Set(IPPROTO_TCP, TCP_KEEPINTVL, Math.Max(1, seconds / 3));
        Set(IPPROTO_TCP, TCP_KEEPCNT, 3);
        Set(IPPROTO_TCP, TCP_RTO_MAX_MS, Math.Clamp(seconds * 1000 / 6, 1_000, 120_000));

        void Set(int level, int name, int value) => _ = setsockopt(descriptor, level, name, (nint)(&value), sizeof(int));
    }

    /// <summary>Whoever holds the descriptor: ends one side, or both. What is received from then on nobody reads, once both are.</summary>
    private void Shut(int how)
    {
        if (how == SHUT_RDWR)
            Volatile.Write(ref _shut, true);
        if (!Volatile.Read(ref _wasReset))
            _ = shutdown(Descriptor, how); // refused once the peer reset it: over already
    }

    // Whether the peer is read once nothing more is sent. The server says so before it ends its side (EndSending); the sender's end, and the server's, then come in any order
    private const int NotAsked = 0, Asks = 1, Alone = 2, Over = 3;
    private int _receivesOn;

    /// <summary>
    /// The server has written its last: that is sent, then the end, and what the peer still sends can be read. It is to be, up to its end: a socket
    /// closed on bytes that nobody read resets the connection, and its peer may lose a response that it has not read yet. Or the connection is cut.
    /// </summary>
    public void EndSending()
    {
        Interlocked.CompareExchange(ref _receivesOn, Asks, NotAsked);
        _output.Complete();
    }

    // ---- What other threads ask of the ring ---------------------------------------------------------------

    [Flags]
    private enum Asked
    {
        Start = 1,
        Receive = 2,
        Room = 4,
        Cut = 8,
        Leave = 16,
        Send = 32,
        Move = 64,
        Arrive = 128,
        Read = 256,
        Linger = 512,
        Now = 1 << 30, // the ring is to be woken for it
    }

    private int _asked;

    /// <summary>The connection is itself the item for whatever is asked of it: posted by the first who asks, it does all that was asked when it runs.</summary>
    public override void Execute()
    {
        if (!_ring.IsCurrent)
        {
            // It lives on another ring since this was posted. What was asked stays asked until it is there: taken out first, it let whoever asked meanwhile post the connection by himself, to a ring that did not know it yet
            RaceWindow.At(RaceWindow.ConnectionSentOn);
            if (!_ring.TryPost(this))
                EndWithoutRing();
            return;
        }

        var asked = (Asked)Interlocked.Exchange(ref _asked, 0);
        if ((asked & Asked.Arrive) != 0) // before all else: the ring does not know it yet
            Start();
        if ((asked & Asked.Start) != 0)
            BeginHere();
        if ((asked & Asked.Cut) != 0)
            Cut();
        if ((asked & Asked.Send) != 0)
            _output.SendWithBatch();
        if ((asked & Asked.Room) != 0)
            AwaitRoom(onRing: true);
        if ((asked & Asked.Read) != 0)
            _input.SeeToRead();
        if ((asked & Asked.Receive) != 0)
            Receive();
        if ((asked & Asked.Linger) != 0)
            Linger();
        if ((asked & Asked.Leave) != 0)
            Leave();
        else if ((asked & Asked.Move) != 0) // after all else, which may keep it here
            Move();
    }

    private void Ask(Asked what, bool wake = true)
    {
        var before = (Asked)Interlocked.Or(ref _asked, (int)(wake ? what | Asked.Now : what));
        if (before != 0 && Volatile.Read(ref _hasNoRing) == 0)
        {
            if (wake && (before & Asked.Now) == 0)
                _ring.Wake(); // it was posted without waking the ring, or is about to be: who does that looks at what was asked meanwhile
            return;
        }

        if (!wake)
            RaceWindow.At(RaceWindow.AskedQuietly);
        if (wake ? _ring.TryPost(this) : _ring.TryPostWithoutWaking(this))
        {
            if (!wake && ((Asked)Volatile.Read(ref _asked) & Asked.Now) != 0)
                _ring.Wake();
            return;
        }

        EndWithoutRing();
    }

    /// <summary>
    /// Any thread: the ring has stopped, and told the connections it knew. This one may have been on its way to it: it ends here, and what was asked of the ring is answered in its place. Whoever asks from then on comes here too.
    /// </summary>
    private void EndWithoutRing()
    {
        Interlocked.Exchange(ref _hasNoRing, 1); // before what was asked is looked at: who asks meanwhile sees it, or is seen
        const Asked Begins = Asked.Start | Asked.Arrive, Sends = Asked.Room | Asked.Send;
        var asked = (Asked)Volatile.Read(ref _asked);
        if ((asked & (Begins | Sends)) != 0)
            Interlocked.CompareExchange(ref _reason, _host.Cut(PoolDisposed), null);
        if ((asked & Begins) != 0 && Interlocked.Exchange(ref _isAbandoned, 1) == 0)
            Abandoned();
        if ((asked & Asked.Read) != 0)
            _input.RefuseRead(_host.Cut(PoolDisposed));
        if ((asked & Sends) != 0 && ((Asked)Interlocked.And(ref _asked, (int)~Sends) & Sends) != 0)
            _output.EndWithoutRing(); // the sender had left the rest to the ring: once
    }

    private int _hasNoRing, _isAbandoned;

    /// <summary>The ring stopped before the connection reached it: it ends here, on the thread that accepted it or the ring it left, whose alone it is still.</summary>
    private void Abandoned()
    {
        _cut = true;
        EndReceiving(null);
        _output.Cut();
    }

    /// <summary>Any thread: nobody will serve the connection. Its peer sees a reset.</summary>
    public void TurnAway()
    {
        Volatile.Write(ref _reason, _host.Cut("The server stopped listening."));
        Ask(_hasBegun ? Asked.Cut : Asked.Start | Asked.Cut); // its ring does not know one that nobody took
        _ = DisposeAsync();
    }

    private bool _hasBegun; // whoever has the connection

    /// <summary>Any thread, once: the connection goes to live on its ring, and receives from then on.</summary>
    public void Begin()
    {
        _hasBegun = true;
        if (_ring.IsCurrent)
            BeginHere();
        else
            Ask(Asked.Start);
    }

    // ---- What the metrics tell of it (the ring's thread) ----------------------------------------------------

    private bool _isCounted;

    private int Kind => _listener is not null ? 0 : 1; // RingThread.ConnectionKinds

    private void BeginHere()
    {
        _isCounted = true;
        _ring.ConnectionsBegun[Kind]++;
        Start();
    }

    private void CountEnd()
    {
        if (!_isCounted)
            return;
        Exception? reason = Volatile.Read(ref _reason);
        int how = Volatile.Read(ref _isLost) ? Volatile.Read(ref _isBounded) ? 2 : 3
            : Volatile.Read(ref _wasReset) || (reason is not null && reason == _reset) ? 1 : reason is not null ? 2 : 0; // RingThread.ConnectionEnds
        _ring.ConnectionsEnded[Kind * RingThread.ConnectionEnds.Length + how]++;
    }

    // ---- Receiving (the ring's thread) --------------------------------------------------------------------

    private void Start()
    {
        _ = Stream;
        if (_ring.StreamsStopped)
            ((IRingStream)this).RingStopping();
        else if (!_input.IsPaused) // it is asked again once the reader has caught up
            Receive();
    }

    // ---- Going to live on another ring --------------------------------------------------------------------
    // The ring it leaves decides, on its own thread, once the kernel holds nothing of it there: whatever is under way keeps it, and it is given
    // again if need be. Whoever still asks something of that ring is sent on to the next (Asks).

    private RingThread? _moveTo; // from who asks for it until the ring answers
    private bool _moving;        // the receive is being cancelled for that

    public void MoveTo(RingThread ring)
    {
        if (_listener is not null && Interlocked.CompareExchange(ref _moveTo, ring, null) is null)
            Ask(Asked.Move, wake: false);
    }

    private bool MayMove => _moveTo is { } to && to != _ring && !to.StreamsStopped && !_ring.StreamsStopped && !_ring.IsBlocked // code of it may be waiting there
        && !_input.IsReading && !_cut && !_noMore && !_lingers && !Volatile.Read(ref _shut) && !_sending && !_awaitsRoom && !_awaitsBytes && _receivesInto is null && !_receivesSoon && _output.IsLeftToOthers;

    private void Move()
    {
        if (_moving)
            return;
        if (!MayMove)
        {
            Volatile.Write(ref _moveTo, null);
        }
        else if (_receiving)
        {
            _moving = true;
            _ring.Uring!.Cancel(Stream, StreamOp.Receive); // what comes until then is served here (Received)
        }
        else
        {
            LeaveForAnother();
        }
    }

    private void LeaveForAnother()
    {
        RingThread from = _ring, to = _moveTo!;
        RaceWindow.At(RaceWindow.ConnectionLeaving);
        from.RemoveStream(_stream);
        _stream = -1;
        _doubted = -1;
        if (_requests is { } requests)
            requests.Ring = to;
        _listener!.Moved(from, to);
        // Said before the other ring is named: what others ask of it from then on comes after, or with it
        bool asked = Interlocked.Or(ref _asked, (int)Asked.Arrive) != 0;
        Volatile.Write(ref _moveTo, null);
        _ring = to;
        if (!asked && !to.TryPost(this)) // otherwise it is on its way already, to this ring, which sends it on
            EndWithoutRing();
    }

    /// <summary>Any thread: the reader has caught up.</summary>
    public void ReceiveAgain()
    {
        if (_ring.IsCurrent)
            Receive();
        else
            Ask(Asked.Receive);
    }

    // ---- Receiving where the reader wants ---------------------------------------------------------------------

    /// <summary>Ring thread: whether the kernel has the memory of a reader.</summary>
    public bool ReceivesForRead => _receivesForRead;

    /// <summary>Any thread: the ring is to see to the read that the reader asked for, or gave up.</summary>
    public void AskRead()
    {
        if (_ring.IsCurrent)
        {
            _readsInto = ServesOnRing;
            _input.SeeToRead();
        }
        else
        {
            Ask(Asked.Read);
        }
    }

    /// <summary>Ring thread: what comes next goes to that read. The receive that puts it into the ring's buffers ends first, if there is one: what comes until then is copied.</summary>
    public void ReceiveForRead()
    {
        if (!_receiving)
            Receive();
        else if (!_receivesForRead && !_awaitsBytes && _input.HasRoom(out _, out _))
            StopReceiving();
    }

    /// <summary>
    /// Ring thread: something came, and nothing is received any more. A reader that says where its bytes go is about to say it again, in the code that runs before the batch ends: what would be received until then
    /// would be copied, and its receive cancelled. So such a connection receives once at a time, until something comes that no such read follows. Against a receive that stays, and is cancelled for each of these
    /// reads, an exchange with a body of 2 KB costs 15 % less.
    /// </summary>
    private void ReceiveNext(bool waits)
    {
        if (!waits || _input.IsReading)
        {
            Receive();
        }
        else if (!_receivesSoon)
        {
            _receivesSoon = true;
            _ring.Defer(this);
        }
    }

    /// <summary>Ring thread, at the end of the batch.</summary>
    void IRingDeferred.RunDeferred()
    {
        _receivesSoon = false;
        if (!_input.IsPaused)
            Receive();
    }

    public void StopReceiving() => _ring.Uring!.Cancel(Stream, StreamOp.Receive);

    private void Receive()
    {
        if (_receiving || _noMore)
            return;
        if (_input.HasRoom(out nint address, out int length))
        {
            _receiving = _receivesForRead = _ring.Uring!.ReceiveInto(Descriptor, Stream, address, length, isEmpty: !_hasBytes);
            if (!_receiving)
                ReceivingFailed(ENOMEM);
            return;
        }

        if (_ring.ReceiveBuffers is null)
        {
            ReceiveWithoutBuffers();
            return;
        }

        _receivesOnce = _readsInto;
        _receiving = _receivesOnce ? _ring.Uring!.ReceiveOnce(Descriptor, Stream, isEmpty: !_hasBytes) : _ring.Uring!.ReceiveAlways(Descriptor, Stream);
        if (!_receiving)
            ReceivingFailed(ENOMEM);
    }

    /// <summary>
    /// The ring has no buffer to lend: the connection receives into memory of its own, once there is something to receive. One that waits
    /// holds none, then neither.
    /// </summary>
    private void ReceiveWithoutBuffers()
    {
        if (_hasBytes)
        {
            // Behind what the last one received, unless it was read: a peer that sends byte after byte to a reader that does not follow
            // took 64 KiB for each
            Block block = _receivesInto = Interlocked.Exchange(ref _hasRoom, null) ?? Block.Rent(Block.Large);
            _receiving = _ring.Uring!.Receive(Descriptor, Stream, block.Address + block.Written, block.Left);
        }
        else
        {
            _receiving = _awaitsBytes = _ring.Uring!.AwaitBytes(Descriptor, Stream);
        }

        if (!_receiving)
            ReceivingFailed(ENOMEM);
    }

    /// <summary>What a receive put into <see cref="_receivesInto"/>.</summary>
    private void SetPiece(InputSegment segment, int length)
    {
        Block block = _receivesInto!;
        _receivesInto = null;
        segment.Set(block, length, _input.Received, isPiece: true); // the receive's hold is the segment's from here on
        if (block.Left >= Block.Small && block.TryHold())
            Volatile.Write(ref _hasRoom, block);
    }

    /// <summary>
    /// The reader: it has read a piece of this block. What is received next goes into another, for a connection that waits holds no memory.
    /// </summary>
    public void DoneWith(Block block)
    {
        if (Volatile.Read(ref _hasRoom) == block && Interlocked.CompareExchange(ref _hasRoom, null, block) == block)
            block.Return();
    }

    void IRingStream.Completed(StreamOp op, int result, uint flags)
    {
        switch (op)
        {
            case StreamOp.Receive:
                Received(result, flags);
                break;
            case StreamOp.Send:
                _sending = false;
                _output.OnSent(result);
                break;
            case StreamOp.Room:
                _awaitsRoom = false;
                _output.OnRoom(result);
                break;
            case StreamOp.Bytes:
                _awaitsBytes = false;
                _hasBytes = result >= 0;
                Received(result < 0 ? result : -EINTR, 0); // received again, there is something now
                break;
        }
    }

    private void Received(int result, uint flags)
    {
        bool follows = true; // the reader does
        bool waits = _receivesForRead || _receivesOnce; // what is received next, for the reader to say where
        if (result > 0)
        {
            Volatile.Write(ref _cameBefore, _ring.TookInAt);
            if (Volatile.Read(ref _isBounded))
                SeeThatItTakes();
        }

        if (_receivesForRead)
        {
            _receivesForRead = _receiving = false;
            _hasBytes = (flags & IORING_CQE_F_SOCK_NONEMPTY) != 0;
            if (result > 0 && Volatile.Read(ref _shut))
                ResetAtClose();
            _input.ReadCame(Math.Max(result, 0));
        }
        else if (result > 0)
        {
            if (Volatile.Read(ref _shut))
                ResetAtClose(); // the descriptor is open: this direction is not over
            InputSegment segment = _input.Segment();
            if ((flags & IORING_CQE_F_BUFFER) != 0)
            {
                ReceiveBuffers buffers = _ring.ReceiveBuffers!;
                segment.Set(buffers.Take(flags, result, out int buffer), _input.Received, buffers, buffer);
            }
            else
            {
                SetPiece(segment, result);
            }

            _hasBytes = (flags & IORING_CQE_F_SOCK_NONEMPTY) != 0;
            if ((flags & IORING_CQE_F_MORE) == 0)
                _receiving = _receivesOnce = false;
            _readsInto = false;
            follows = _input.Add(segment); // Kestrel goes on from here: it serves the request
        }
        else if ((flags & IORING_CQE_F_MORE) == 0)
        {
            _receiving = _receivesOnce = false;
        }

        if (_receiving)
        {
            if (!follows)
            {
                _ring.Uring!.Cancel(Stream, StreamOp.Receive); // what comes until it is cancelled is taken all the same
            }
            else if ((flags & IORING_CQE_F_SOCK_NONEMPTY) == 0 && _doubted != _ring.Look)
            {
                _doubted = _ring.Look;
                _ring.MayHaveHungUp(Stream, Descriptor); // what came behind the last bytes may never be told
            }

            return;
        }

        if (_receivesInto is { } unused)
        {
            _receivesInto = null;
            unused.Return();
        }

        if (_noMore)
        {
            ReceivingOver(); // cut while the kernel held the receive
            return;
        }

        if (_lingers && result is > 0 or -ECANCELED or -ENOBUFS or -EINTR or -EAGAIN)
        {
            Linger();
            return;
        }

        if (_moving)
        {
            _moving = false;
            if ((result > 0 || result == -ECANCELED) && MayMove)
            {
                LeaveForAnother();
                return;
            }

            Volatile.Write(ref _moveTo, null);
        }

        switch (-result)
        {
            case 0:
                EndReceiving(null);
                break;
            case ENOBUFS when !_ring.ReceiveBuffers!.RanOut():
                ReceiveWithoutBuffers(); // every buffer is being read
                break;
            case EAGAIN: // the application made the socket non-blocking (IConnectionSocketFeature): the kernel does not wait by itself
                _receiving = _awaitsBytes = _ring.Uring!.AwaitBytes(Descriptor, Stream);
                if (!_receiving)
                    ReceivingFailed(ENOMEM);
                break;
            case < 0 or ENOBUFS or EINTR or ECANCELED: // for the kernel's own reasons, or because the reader was behind
                if (follows && !_input.IsPaused)
                    ReceiveNext(waits && result > 0);
                break;
            default:
                ReceivingFailed(-result);
                break;
        }
    }

    void IRingStream.Approaching()
    {
        Prefetch.Lines(_input, 0, 4);
        Prefetch.Lines(_output, 0, 4);
        Prefetch.Lines(_requests, 0, 1);
    }

    void IRingStream.HungUp()
    {
        if (_receiving && !_awaitsBytes)
            _ring.Uring!.Cancel(Stream, StreamOp.Receive); // it receives anew (Received), and is told the end at once
    }

    private void ReceivingFailed(int errno)
    {
        string? how = HowItLeft(errno);
        if (how is not null)
        {
            Volatile.Write(ref _wasReset, true); // the kernel has ended the connection
            if (EndsOnReset)
            {
                EndReceiving(null);
                return;
            }
        }

        var failure = new IOException(ErrorMessage(errno), StatusFromErrno(errno));
        EndReceiving(how is not null ? _host.Left(how, failure) : failure);
    }

    /// <summary>
    /// The ring, or the sender: how the peer has left, or null: it has not, and something failed here. For one that answers no more, the kernel says the last that the network told it of the way there, if it told something.
    /// </summary>
    private string? HowItLeft(int errno)
    {
        if (errno is ECONNRESET or EPIPE)
            return ConnectionHost.WasReset;
        if (errno is not (ETIMEDOUT or EHOSTUNREACH or ENETUNREACH or EHOSTDOWN or ENONET or ECONNREFUSED))
            return null;
        Volatile.Write(ref _isLost, true);
        return ConnectionHost.IsLost;
    }

    /// <summary>
    /// Nothing more is received: Kestrel's reader learns it, then whoever watches the connection. The direction is over once
    /// the application's callbacks have run and the kernel holds no receive.
    /// </summary>
    private void EndReceiving(Exception? error)
    {
        if (_noMore)
            return;
        _noMore = true;
        bool held = _receiving;
        Exception? reason = Volatile.Read(ref _reason);
        if (reason is not null && reason == _reset && EndsOnReset)
            reason = null; // a send was told of it first: it is read as it is when the receive is
        _input.End(reason ?? error);
        Follows(static c => ((RingConnection)c!).TellClosed(), isApplication: true);
        if (!held)
            ReceivingOver();
    }

    /// <summary>
    /// Any thread: code of the server or of the application that the end of the connection calls for. On the ring like its requests, once the batch is
    /// handled: a connection of one request went through the thread pool twice more to end.
    /// </summary>
    private void Follows(Action<object?> code, bool isApplication)
    {
        if (ServesOnRing && _ring.IsCurrent && _ring.TakesStreamCode)
            _ring.RunSoon(code, this, _requests, request: isApplication);
        else
            System.Threading.ThreadPool.UnsafeQueueUserWorkItem(code, this, preferLocal: false);
    }

    private void TellClosed()
    {
        Interlocked.Exchange(ref _isClosed, 1); // a full fence, before it looks who asked
        CancelClosed();
        ReceivingOver();
    }

    private void CancelClosed()
    {
        try
        {
            Volatile.Read(ref _closed)?.Cancel();
        }
        catch (AggregateException e)
        {
            _host.CallbackFailed(e); // the application's own affair: the connection still ends
        }
    }

    private void ReceivingOver()
    {
        Interlocked.Exchange(ref _hasRoom, null)?.Return();
        if (Interlocked.Increment(ref _receivingOver) == 2)
            DirectionOver();
    }

    // ---- Sending ------------------------------------------------------------------------------------------

    /// <summary>Ring thread: a send was handed to the ring, or refused.</summary>
    public bool Sending(bool taken) => _sending = taken;

    /// <summary>The sender, on another thread than the ring's: the ring sends from here on.</summary>
    public void SendOnRing() => Ask(Asked.Send);

    /// <summary>The sender, on any thread: the socket is full. The ring waits until it takes bytes again, and sends from then on.</summary>
    public void AwaitRoom(bool onRing)
    {
        if (!onRing)
        {
            Ask(Asked.Room);
            return;
        }

        _awaitsRoom = !_cut && _ring.Uring!.AwaitRoom(Descriptor, Stream);
        if (!_awaitsRoom)
            _output.OnRoom(_cut ? -ECANCELED : -ENOMEM);
    }

    /// <summary>The sender: the socket refused the bytes, or the file that they are in did not give them.</summary>
    public void SendFailed(int errno, bool isOfFile)
    {
        Exception failure = new IOException(ErrorMessage(errno), StatusFromErrno(errno));
        string? how = isOfFile ? null : HowItLeft(errno);
        if (how is not null)
            _reset = failure = _host.Left(how, failure);
        Interlocked.CompareExchange(ref _reason, failure, null);
        if (how is null)
            Ask(Asked.Cut); // a file became shorter, for one: the peer waits for what will not come, and may never say a word. The receive that waits for one would keep the socket open
    }

    /// <summary>
    /// The sender's last act, on any thread: nothing more leaves. The peer reads to the end, and the connection is over for its server, whatever the peer still does (<see cref="StopReading"/>).
    /// </summary>
    public void SendingOver()
    {
        if (Volatile.Read(ref _reason) is { } reason && reason != _reset)
        {
            ResetAtClose(); // aborted, or a file became shorter: what the peer got is not the whole of it, and it must see that
        }
        else
        {
            // One the server reads on: the other direction ends when the peer ends it, when the server is done, or when it is cut
            bool isRead = Interlocked.CompareExchange(ref _receivesOn, Alone, Asks) == Asks;
            if (isRead || _listener is not null)
                Shut(SHUT_WR);
            if (!isRead)
                StopReading();
        }

        DirectionOver();
    }

    // ---- What a peer still sends ------------------------------------------------------------------------------

    /// <summary>Whoever holds the descriptor: nobody reads any more, and nothing more is sent. The end is not that of the peer.</summary>
    private void StopReading()
    {
        if (_listener is null)
            Shut(SHUT_RDWR); // this side asked, and has what it wanted of the answer
        else if (_ring.IsCurrent)
            Linger();
        else
            Ask(Asked.Linger);
    }

    /// <summary>Ring thread: the connection is over, and its socket stays for a peer that has not finished (<see cref="Lingering"/>).</summary>
    private void Linger()
    {
        const int Usual = 60_000;
        if (_noMore)
            return; // it has: what it did not read yet, nothing can take from it
        if (_receivesForRead || _receivesInto is not null)
        {
            _lingers = true; // the kernel lets go of that memory first (Received)
            if (_receivesForRead)
                StopReceiving();
            return;
        }

        StreamOp? waitsBy = !_receiving ? null : _awaitsBytes ? StreamOp.Bytes : StreamOp.Receive;
        _lingering = Lingering.TryTake(_ring, Descriptor, Stream, waitsBy, _closeTimeout > 0 ? _closeTimeout : Usual);
        if (_lingering is null)
        {
            // The kernel resets the connection of a peer that still sends, at once or as the socket is closed with bytes in it. But a receive that is armed takes those after the shutdown, when a full socket has told the peer that
            // there is no room: the close found nothing to say, and the peer waited for room for up to a minute. Such a receive asks for the reset (Received)
            Shut(SHUT_RDWR);
            if (!_receiving)
                Receive();
            return;
        }

        _receiving = _awaitsBytes = false;
        EndReceiving(null);
    }

    // ---- Its addresses ------------------------------------------------------------------------------------

    /// <summary>Null once the peer is gone: the kernel no longer knows.</summary>
    private unsafe IPEndPoint? ReadEndPoint(bool remote)
    {
        if (!TryHold())
            return null;
        byte* address = stackalloc byte[128]; // sockaddr_storage
        int length = 128;
        int failed = remote ? getpeername(Descriptor, (nint)address, (nint)(&length)) : getsockname(Descriptor, (nint)address, (nint)(&length));
        DirectionOver();
        if (failed != 0)
            return null;
        int port = (address[2] << 8) | address[3];
        return *(ushort*)address switch
        {
            2 => new IPEndPoint(new IPAddress(new ReadOnlySpan<byte>(address + 4, 4)), port),                               // AF_INET
            10 => new IPEndPoint(new IPAddress(new ReadOnlySpan<byte>(address + 8, 16), *(uint*)(address + 24)), port), // AF_INET6
            _ => null,
        };
    }

    // ---- The end ------------------------------------------------------------------------------------------

    /// <summary>Ring thread: ends both directions now, with a reset if there is a reason (<see cref="CutFor(Exception)"/>).</summary>
    private void Cut()
    {
        if (_cut || !TryHold())
            return; // closed already, or about to be: its descriptor may be another's
        _cut = true;
        UringEngine uring = _ring.Uring!;
        if (Volatile.Read(ref _reason) is not null)
            ResetAtClose();
        if (_receiving)
            uring.Cancel(Stream, _awaitsBytes ? StreamOp.Bytes : StreamOp.Receive);
        if (_sending)
            uring.Cancel(Stream, StreamOp.Send);
        if (_awaitsRoom)
            uring.Cancel(Stream, StreamOp.Room);
        EndReceiving(null);
        _output.Cut();
        DirectionOver();
    }

    /// <summary>Counts one more use of the descriptor, unless it was closed: <see cref="DirectionOver"/> ends it.</summary>
    private bool TryHold()
    {
        int count = Volatile.Read(ref _directions);
        while (count > 0)
        {
            int seen = Interlocked.CompareExchange(ref _directions, count + 1, count);
            if (seen == count)
                return true;
            count = seen;
        }

        return false;
    }

    /// <summary>The close of the descriptor resets the connection, and drops what its peer has not received.</summary>
    private unsafe void ResetAtClose()
    {
        int* linger = stackalloc int[2] { 1, 0 }; // struct linger: on, for no time
        _ = setsockopt(Descriptor, SOL_SOCKET, SO_LINGER, (nint)linger, 2 * sizeof(int));
    }

    void IRingStream.RingStopping()
    {
        Interlocked.CompareExchange(ref _reason, _host.Cut(PoolDisposed), null);
        Cut();
    }

    private const string PoolDisposed = "The pool of rings was disposed.";

    private sealed class Nothing : IDisposable
    {
        public void Dispose()
        {
        }
    }

    private static readonly Nothing s_isClosed = new();
    private IDisposable? _closesToo; // what goes with the socket; s_isClosed once that is closed

    /// <summary>Any thread, once: what is to be closed with the socket. False when the socket is closed, or about to be.</summary>
    internal bool TryCloseWith(IDisposable other) => Interlocked.CompareExchange(ref _closesToo, other, null) is null;

    /// <summary>A descriptor of the caller's own, over the same socket.</summary>
    internal int Duplicate()
    {
        ObjectDisposedException.ThrowIf(!TryHold(), this);
        int descriptor = Interop.Linux.Duplicate(Descriptor);
        int errno = System.Runtime.InteropServices.Marshal.GetLastPInvokeError();
        DirectionOver();
        return descriptor >= 0 ? descriptor : throw new IOException(ErrorMessage(errno), StatusFromErrno(errno));
    }

    /// <summary>Any thread: one of the two directions is over. The last closes the socket, which nothing names any more.</summary>
    private void DirectionOver()
    {
        if (Interlocked.Decrement(ref _directions) != 0)
            return;
        Interlocked.Exchange(ref _closesToo, s_isClosed)?.Dispose();
        if (_lingering is null)
            _ = close(Descriptor);
        _listener?.Left(_ring);
        if (_ring.IsCurrent)
            Leave();
        else
            Ask(Asked.Leave, wake: false);
        Follows(static c => ((RingConnection)c!).SetEnded(), isApplication: false);
    }

    /// <summary>
    /// Kestrel goes on from here, where the connection ended: on the ring, without a context. Whoever else waits goes on on the thread
    /// pool. The application's code would hold the ring there for good, with all its connections, should it wait for something that the
    /// ring is to receive: nobody would tell the ring of that wait (RingWaiter.LostRequest).
    /// </summary>
    private void SetEnded()
    {
        Interlocked.Exchange(ref _hasEnded, 1); // a full fence, before it looks who waits
        Volatile.Read(ref _endedForServer)?.TrySetResult();
        Volatile.Read(ref _endedForOthers)?.TrySetResult();
    }

    /// <summary>The end as the server waits for it (<see cref="DisposeAsync"/>): who waits for it goes on where the connection ended.</summary>
    internal Task EndedForServer => EndOf(ref _endedForServer, TaskCreationOptions.None);

    /// <summary>
    /// The end as others wait for it: they go on on the thread pool. Once it ended, nothing waits that would go on on the ring: no task need be made.
    /// </summary>
    internal Task Ended => EndOf(ref _endedForOthers, TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Any thread: made the first time it is asked for, while the connection lives.</summary>
    private Task EndOf(ref TaskCompletionSource? place, TaskCreationOptions goesOn)
    {
        if (Volatile.Read(ref _hasEnded) != 0)
            return Task.CompletedTask;
        if (Volatile.Read(ref place) is { } seen)
            return seen.Task;
        RaceWindow.At(RaceWindow.EndAsked);
        var made = new TaskCompletionSource(goesOn);
        TaskCompletionSource its = Interlocked.CompareExchange(ref place, made, null) ?? made;
        if (Volatile.Read(ref _hasEnded) != 0)
            its.TrySetResult(); // SetEnded may have looked before this was there, and another may wait for it since
        return its.Task;
    }

    private void Leave()
    {
        CountEnd();
        if (_lingering is { } rest)
            rest.LetGo(); // it closes the socket, and leaves the ring
        else
            _ring.RemoveStream(_stream);
    }
}
