using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.Versioning;
using System.Threading.Tasks.Sources;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// An address that a server listens on: one operation, on one ring, accepts its connections for as long as it is bound, and others join it on
/// other rings when they come faster than it sleeps (<see cref="Acceptor"/>). Each goes to live on a ring that carries no more than its share.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RingListener : IRingListener, IValueTaskSource<IRingConnection?>, IThreadPoolWorkItem
{
    // In the place of the accepted connections: Kestrel waits for one; or there will be no more
    private static readonly object s_waiting = new(), s_closed = new();

    private readonly RingLoads _loads;
    private readonly TaskCompletionSource _unbound = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Those that accept, each in its place once it is there. The first is from the start, and tells the address
    private readonly Acceptor?[] _acceptors;
    private readonly RingConnectionOptions _options;
    private int _joined = 1; // the places taken: written by whoever has _joining
    private int _joining;    // 1: a ring is making one more
    private bool _saidWhy;   // that one could not join, and why: said once, for it is tried again every 64 connections. Written as _joined
    private int _left = 1;   // acceptors not over yet
    private int _ending;     // 1: no more joins

    // Between the rings and Kestrel's loop: the connections it has not taken, the last on top, or one of the marks
    private object? _box;

    // As many as the kernel is told to keep (Backlog): the rings accept no more until the loop takes these, and the kernel keeps the next ones, then
    // refuses. None of them receives before it is taken. A server that takes none for a while is not made to hold what every client sends:
    // two hundred of them cost one 191 MB, with a backlog of 16
    private readonly int _most;
    private int _full; // 1: the rings wait for the loop

    // Kestrel's loop
    private RingConnection? _taken; // the oldest first
    private RingAwaiter _awaiter;
    private short _version;

    public RingListener(RingLoads loads, Socket socket, RingConnectionOptions options, ConnectionHost host)
    {
        _loads = loads;
        _options = options;
        Host = host;
        ServesOnRing = !options.ResumeOnThreadPool;
        _most = options.Backlog > 0 ? options.Backlog : 1;
        CloseTimeout = options.CloseTimeout is { } time && time > TimeSpan.Zero ? (int)Math.Clamp(time.TotalMilliseconds, 1, int.MaxValue) : 0;
        MaxReadBufferSize = options.MaxReadBufferSize is { } read and > 0 ? read : long.MaxValue / 4;
        MaxWriteBufferSize = options.MaxWriteBufferSize is { } write and > 0 ? write : long.MaxValue / 4;
        EndPoint = socket.LocalEndPoint!;
        SharedLocalEndPoint = EndPoint is IPEndPoint bound && (bound.Address.Equals(IPAddress.Any) || bound.Address.Equals(IPAddress.IPv6Any)) ? null : EndPoint;
        _acceptors = new Acceptor?[Math.Max(1, loads.Pool.CodeRingCount / RingsPerAcceptor)];
        LookAtTheLimit();
        _acceptors[0] = new Acceptor(this, loads.Pool.NextStreamRing(), socket);
        if (!_acceptors[0]!.TryBegin())
            throw new ObjectDisposedException(nameof(RingPool), "The pool was disposed.");
    }

    /// <summary>The connections of each ring, then those of all of them (tests).</summary>
    internal int[] Carried => _loads.Carried;

    /// <summary>Those that were accepted, and that nobody took (tests).</summary>
    internal int WaitingCount => (Volatile.Read(ref _box) as RingConnection)?.CountBelow ?? 0;

    /// <summary>The ring that accepted first (tests).</summary>
    internal RingThread FirstRing => _acceptors[0]!.Ring;

    /// <summary>The rings that were made to accept (tests).</summary>
    internal int AcceptorCount => Volatile.Read(ref _joined);

    // ---- More rings that accept -----------------------------------------------------------------------------
    // At 180,000 connections a second, the only ring that accepted worked 82 % of the time, and the fifteen others 57 %. The kernel deals the
    // connections of an address out between all the sockets that listen on it: with four of them, 66 % and 60 %.

    /// <summary>One acceptor for as many rings, at most.</summary>
    private const int RingsPerAcceptor = 4;

    /// <summary>The connections a ring accepts without a sleep before another one joins it: a count, not a time.</summary>
    private const int Rush = 64;

    /// <summary>The socket of an address: the first is alone there, and any other program is refused, until one of this listener's joins it (<see cref="JoinAt"/>).</summary>
    public static Socket Bind(IPEndPoint address, RingConnectionOptions options, bool joins)
    {
        var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
        try
        {
            if (address.Address.Equals(IPAddress.IPv6Any))
                socket.DualMode = true; // as Kestrel's sockets: "any" is any
            socket.NoDelay = options.NoDelay; // the connections it accepts are born with it
            if (options.MaxUnsentSize is { } unsent and > 0)
                socket.SetRawSocketOption(IPPROTO_TCP, TCP_NOTSENT_LOWAT, BitConverter.GetBytes(unsent));
            RingConnection.AskWhetherItIsThere((int)socket.Handle, options.KeepAliveSeconds);
            if (joins)
                Share(socket);
            socket.Bind(address);
            socket.Listen(options.Backlog);
            return socket;
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    private const int TCP_NOTSENT_LOWAT = 25;

    private static void Share(Socket socket)
    {
        const int SO_REUSEPORT = 15;
        socket.SetRawSocketOption(SOL_SOCKET, SO_REUSEPORT, [1, 0, 0, 0]);
    }

    /// <summary>The thread of a ring that accepts without a sleep, and so is not over: one more joins it, if there may be.</summary>
    private void Join()
    {
        if (Volatile.Read(ref _joined) == _acceptors.Length || Volatile.Read(ref _ending) != 0 || Interlocked.CompareExchange(ref _joining, 1, 0) != 0)
            return;
        int place = _joined;
        if (place < _acceptors.Length) // no other took the last one meanwhile
            JoinAt(place);
        Volatile.Write(ref _joining, 0);
    }

    private void JoinAt(int place)
    {
        Acceptor acceptor;
        try
        {
            RingPool pool = _loads.Pool;
            int at = _acceptors[0]!.Ring.Index - pool.RingCount + place * RingsPerAcceptor;
            RingThread? ring = pool.TryCodeRing(at % pool.CodeRingCount);
            for (int next = 1; ring is not { OnThreads: false } && next < RingsPerAcceptor; next++) // it carries no socket: one of those behind it does, or none
                ring = pool.TryCodeRing((at + next) % pool.CodeRingCount);
            if (ring is not { OnThreads: false })
                return;
            RaceWindow.At(RaceWindow.AcceptorBinding);
            _acceptors[0]!.Share();
            acceptor = new Acceptor(this, ring, Bind((IPEndPoint)EndPoint, _options, joins: true));
        }
        catch (ObjectDisposedException) // the pool stops, and those there are with it
        {
            return;
        }
        catch (Exception e) // no descriptor, no thread, no memory left; or a system that shares no address: those there are go on
        {
            if (!_saidWhy)
                Host.NotJoined(EndPoint, e);
            _saidWhy = true;
            return;
        }

        // Counted first: it may begin and end before this goes on, and the address would be said to be free
        Interlocked.Increment(ref _left);
        RaceWindow.At(RaceWindow.AcceptorJoining);
        if (!acceptor.TryBegin())
        {
            acceptor.NeverBegan();
            return;
        }

        Volatile.Write(ref _acceptors[place], acceptor);
        Volatile.Write(ref _joined, place + 1);
        Interlocked.MemoryBarrier(); // against who ends them all, which says so, then looks at the places: one side sees the other
        if (Volatile.Read(ref _ending) != 0)
            acceptor.AskEnd();
        else
            acceptor.AskAccept(); // the loop may have asked them all to go on just before this one had its place
    }

    // ---- When few descriptors are left ------------------------------------------------------------------------
    // .NET opens a file for each thread that it makes, and ends the process when it cannot: a thousand clients that stayed were the end of a server that could have 1,024 files. So the last descriptors are not for connections: the kernel
    // keeps those that come then, until others have left. Nothing is counted: the number of a descriptor is the lowest that is free, and says it all. Asked to accept for ever, the kernel would take all that waits before anybody
    // sees the first of them: near the end it is asked for one at a time.
    private int _fewAreLeftFrom, _oneByOneFrom; // numbers of descriptors

    /// <summary>As if the process could have no more (tests); 0: as it is.</summary>
    internal static int MostDescriptors;

    /// <summary>Any thread: how many the process may have, which may change while it runs.</summary>
    private void LookAtTheLimit()
    {
        int limit = MostDescriptors > 0 ? MostDescriptors : getrlimit(RLIMIT_NOFILE, out Interop.RLimit its) == 0 && its.rlim_cur < int.MaxValue ? (int)its.rlim_cur : int.MaxValue;
        int few = limit - Math.Clamp(limit / 16, 32, 1024);
        Volatile.Write(ref _oneByOneFrom, (int)Math.Max(0, few - (long)_most * _acceptors.Length));
        Volatile.Write(ref _fewAreLeftFrom, few);
    }

    // ---- When nobody takes the connections --------------------------------------------------------------------

    /// <summary>Whether the rings are to wait until Kestrel's loop takes what they accepted.</summary>
    private bool IsFull => Volatile.Read(ref _full) != 0;

    /// <summary>A ring's thread, whose connection was one too many. Said with a full fence before the box is looked at again; the loop empties it with one, then looks at what is said.</summary>
    private void Fill()
    {
        Interlocked.Exchange(ref _full, 1);
        if (Volatile.Read(ref _box) is not RingConnection)
            GoOn();
    }

    /// <summary>Whoever emptied the box: the rings go on.</summary>
    private void GoOn()
    {
        if (!IsFull || Interlocked.Exchange(ref _full, 0) == 0)
            return;
        for (int i = 0; i < _acceptors.Length; i++)
            Volatile.Read(ref _acceptors[i])?.AskAccept();
    }

    public EndPoint EndPoint { get; }

    IPEndPoint IRingListener.Address => (IPEndPoint)EndPoint;

    /// <summary>The address of every connection it accepts; null when it listens on all of the machine's.</summary>
    public EndPoint? SharedLocalEndPoint { get; }

    /// <summary>What the server gave the listener: who is told of what goes wrong, for one.</summary>
    public ConnectionHost Host { get; }

    public bool ServesOnRing { get; }

    public long MaxReadBufferSize { get; }

    public long MaxWriteBufferSize { get; }

    /// <summary>In milliseconds; 0: none.</summary>
    public int CloseTimeout { get; }

    /// <summary>Any thread: a connection ended.</summary>
    public void Left(RingThread ring) => _loads.Remove(ring);

    /// <summary>A connection went to live on another ring.</summary>
    public void Moved(RingThread from, RingThread to) => _loads.Move(from, to);

    /// <summary>One operation that accepts connections, on a ring, for as long as the address is bound.</summary>
    private sealed class Acceptor : IRingStream, IWatched
    {
        private static readonly TimeSpan s_afterRefusal = TimeSpan.FromMilliseconds(100);

        private readonly RingListener _listener;
        private readonly RingThread _ring;
        private readonly Socket _socket;
        private readonly int _descriptor;
        private readonly Request _begin, _again, _end;
        private int _over;

        // The ring's thread
        private int _stream;
        private bool _accepting; // the kernel holds the operation
        private bool _pausing;   // it was asked to end, for the listener is full
        private bool _ending;
        private bool _waits;     // it is to accept again a little later
        private int _last;       // the number of the descriptor that came last, or of the next one
        private int _accepted;   // since the ring last slept
        private long _sleeps;

        public Acceptor(RingListener listener, RingThread ring, Socket socket)
        {
            _listener = listener;
            _ring = ring;
            _socket = socket;
            _descriptor = _last = (int)socket.Handle;
            _begin = new Request(static a => a.Start(), this);
            _again = new Request(static a => a.Accept(), this);
            _end = new Request(static a => a.End(), this);
        }

        public RingThread Ring => _ring;

        /// <summary>Any thread: others may listen beside it from here on. One that is over throws.</summary>
        public void Share() => RingListener.Share(_socket);

        /// <summary>False when its ring has stopped meanwhile.</summary>
        public bool TryBegin() => _begin.TryPost(_ring);

        /// <summary>Whoever made it, as its ring had stopped.</summary>
        public void NeverBegan()
        {
            _socket.Dispose();
            Over();
        }

        // ---- Accepting (the ring's thread) ----------------------------------------------------------------------

        private sealed class Request(Action<Acceptor> does, Acceptor acceptor) : RingWorkItem
        {
            private int _posted;

            /// <summary>Any thread. False when the ring stopped; true when it is on its way, already perhaps.</summary>
            public bool TryPost(RingThread ring) => Interlocked.Exchange(ref _posted, 1) != 0 || ring.TryPost(this);

            public override void Execute()
            {
                Interlocked.Exchange(ref _posted, 0); // first: whoever asks from here on is to be heard
                does(acceptor);
            }
        }

        private void Start()
        {
            _stream = _ring.AddStream(this);
            if (_ring.StreamsStopped)
            {
                End();
                return;
            }

            _listener._loads.Pool.AddWatched(this);
            Accept();
        }

        private void Accept()
        {
            if (_accepting || _ending || _waits || _listener.IsFull)
                return;
            if (FewAreLeft())
            {
                AcceptLater(EMFILE);
                return;
            }

            _accepting = _last >= _listener._oneByOneFrom ? _ring.Uring!.AcceptOnce(_descriptor, _stream) : _ring.Uring!.AcceptAlways(_descriptor, _stream);
            if (!_accepting)
                AcceptLater(ENOMEM);
        }

        /// <summary>Whether the descriptors that are left are for the rest of the process. Asked of the kernel only if the last one said so.</summary>
        private bool FewAreLeft()
        {
            if (_last < Volatile.Read(ref _listener._fewAreLeftFrom))
                return false;
            _listener.LookAtTheLimit();
            int next = Interop.Linux.Duplicate(_descriptor);
            if (next < 0)
                return true;
            _ = close(next);
            _last = next;
            return next >= _listener._fewAreLeftFrom;
        }

        void IRingStream.Completed(StreamOp op, int result, uint flags)
        {
            if (result >= 0)
            {
                _last = result;
                _listener.Accepted(result, _ring);
                CountRush();
            }

            if ((flags & IORING_CQE_F_MORE) != 0)
            {
                if ((_listener.IsFull || _last >= _listener._oneByOneFrom) && !_pausing)
                    _pausing = _ring.Uring!.Cancel(_stream, StreamOp.Accept); // those that come until then are taken all the same
                return;
            }

            _accepting = _pausing = false;
            if (_ending)
                Ended();
            else if (result >= 0 || result is -EINTR or -ECONNABORTED or -EAGAIN or -ECANCELED)
                Accept(); // unless the listener is full: it is asked again then
            else
                AcceptLater(-result);
        }

        private void CountRush()
        {
            if (_ring.Sleeps != _sleeps)
            {
                _sleeps = _ring.Sleeps;
                _accepted = 0;
            }

            if (++_accepted % Rush == 0)
                _listener.Join();
        }

        // ---- While its ring is held ------------------------------------------------------------------------------
        // Code that computes or sleeps for long on that ring kept the whole server from accepting anyone, though the other rings
        // had nothing to do. The one that watches (RingPool.WatchCodeRings) accepts in its place, every 10 ms while that lasts.

        private static readonly TimeSpan s_standsInEvery = TimeSpan.FromMilliseconds(10);
        private int _stoodIn;

        void IWatched.Watch(long now)
        {
            if (_ring.IsStuck(now) && Interlocked.Exchange(ref _stoodIn, 1) == 0)
                StandIn();
        }

        bool IWatched.SayHeld(int ring, TimeSpan held, string? code, object? request, bool isOver)
        {
            _listener.Host.RingHeld(ring, held, code, request, isOver);
            return true;
        }

        private void StandIn()
        {
            if (!_ring.IsStuck(Stopwatch.GetTimestamp()) || !TakeWaiting())
            {
                Volatile.Write(ref _stoodIn, 0);
                return;
            }

            if (RingAlarm.TrySetHere(s_standsInEvery, static s => ((Acceptor)s!).StandIn(), this) is { } next)
                next.OfTheLibrary = true;
        }

        /// <summary>
        /// Accepts the connections that wait; false when the address is bound no more. The socket blocks, and its ring may take
        /// the last one first: it does not block for that long.
        /// </summary>
        private bool TakeWaiting()
        {
            bool held = false;
            try
            {
                _socket.SafeHandle.DangerousAddRef(ref held);
            }
            catch (ObjectDisposedException)
            {
                return false;
            }

            try
            {
                int flags = GetFlags(_descriptor);
                SetFlags(_descriptor, flags | O_NONBLOCK);
                int next = Interop.Linux.Duplicate(_descriptor); // the number that the next one would have
                if (next >= 0)
                    _ = close(next);
                while (next >= 0 && next < Volatile.Read(ref _listener._fewAreLeftFrom) && !_listener.IsFull && accept4(_descriptor, 0, 0, SOCK_CLOEXEC) is var accepted and >= 0)
                {
                    _listener.Accepted(accepted, _ring);
                    next = accepted + 1;
                }

                SetFlags(_descriptor, flags);
                return true;
            }
            finally
            {
                _socket.SafeHandle.DangerousRelease();
            }
        }

        /// <summary>Out of descriptors, or of memory: those it has are served, and it goes on accepting a little later.</summary>
        private void AcceptLater(int errno)
        {
            _ring.AcceptFailures++;
            _listener.Host.Refused(_listener.EndPoint, ErrorMessage(errno), s_afterRefusal.TotalMilliseconds);
            _waits = true;
            if (_later is null)
                (_later = RingAlarm.TrySetHere(s_afterRefusal, static s => ((Acceptor)s!).AcceptNow(), this)!).OfTheLibrary = true;
            else
                _later.TrySetAgain(s_afterRefusal);
        }

        private RingAlarm? _later;

        private void AcceptNow()
        {
            _waits = false;
            Accept();
        }

        void IRingStream.RingStopping() => End();

        private void End()
        {
            if (_ending)
                return;
            _ending = true;
            if (_accepting)
                _ring.Uring!.Cancel(_stream, StreamOp.Accept);
            else
                Ended();
        }

        /// <summary>The kernel holds the address no more, for this one: the socket closes.</summary>
        private void Ended()
        {
            _listener._loads.Pool.RemoveWatched(this);
            _ring.RemoveStream(_stream);
            _socket.Dispose();
            Over();
        }

        /// <summary>Any thread: has it end on its ring.</summary>
        public void AskEnd()
        {
            if (!_end.TryPost(_ring))
                Over(); // the ring stopped: it told this one, which ended
        }

        /// <summary>Any thread: has it go on.</summary>
        public void AskAccept() => _again.TryPost(_ring);

        private void Over()
        {
            if (Interlocked.Exchange(ref _over, 1) == 0 && Interlocked.Decrement(ref _listener._left) == 0)
                _listener.Ended();
        }
    }

    /// <summary>The thread of a ring: its own, or the one that stands in for it.</summary>
    private void Accepted(int descriptor, RingThread of)
    {
        RingThread ring = _loads.Add(RingThread.Current ?? of, of);
        var connection = new RingConnection(this, ring, descriptor);
        object? seen = Volatile.Read(ref _box);
        while (true)
        {
            if (seen == s_waiting)
            {
                seen = Interlocked.CompareExchange(ref _box, null, s_waiting);
                if (seen != s_waiting)
                    continue;
                connection.Below = null;
                _taken = connection; // Kestrel's loop waits: this is ours until it is resumed
                Resume(of);
                return;
            }

            if (seen == s_closed)
            {
                connection.TurnAway();
                return;
            }

            connection.Below = (RingConnection?)seen;
            int count = connection.CountBelow = connection.Below is { } below ? below.CountBelow + 1 : 1;
            object? now = Interlocked.CompareExchange(ref _box, connection, seen);
            if (now == seen)
            {
                if (count >= _most)
                    Fill();
                return;
            }

            seen = now;
        }
    }

    /// <summary>No ring accepts any more: Kestrel's loop is told.</summary>
    private void Ended()
    {
        object? seen = Interlocked.Exchange(ref _box, s_closed);
        if (seen == s_waiting)
            Resume(null);
        for (var refused = seen as RingConnection; refused is not null; refused = refused.Below)
            refused.TurnAway();
        _unbound.TrySetResult();
    }

    // ---- Kestrel's loop --------------------------------------------------------------------------------------

    ValueTask<IRingConnection?> IRingListener.AcceptAsync() => AcceptAsync(CancellationToken.None);

    /// <summary>Which of its waits an incomplete accept is: for who waits for it in the place of its caller, by this <see cref="IValueTaskSource{T}"/>.</summary>
    internal short Version => _version;

    public ValueTask<IRingConnection?> AcceptAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.CanBeCanceled)
            return AcceptCancellable(cancellationToken);
        return TryTake(out RingConnection? connection) ? new(connection) : new(this, _version);
    }

    /// <summary>Kestrel gives no token. For another caller, a cancelled accept leaves the listener as it was only once it ended: it unbinds.</summary>
    private async ValueTask<IRingConnection?> AcceptCancellable(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        using CancellationTokenRegistration registration = cancellationToken.UnsafeRegister(static s => ((RingListener)s!).AskEnd(), this);
        IRingConnection? connection = await AcceptAsync(CancellationToken.None).ConfigureAwait(false);
        if (connection is null)
            cancellationToken.ThrowIfCancellationRequested();
        return connection;
    }

    /// <summary>The oldest connection not taken yet, which receives from then on; or none, for good (true) or for now (false).</summary>
    private bool TryTake(out RingConnection? connection)
    {
        while (_taken is null && Volatile.Read(ref _box) is RingConnection top)
        {
            // Never the mark of the end, put back after: one that a ring accepted in between was neither served nor refused
            if (Interlocked.CompareExchange(ref _box, null, top) != top)
                continue; // one more came, or the end, which refused them
            GoOn();
            while (top is not null) // in the order they came
            {
                RingConnection? below = top.Below;
                top.Below = _taken;
                _taken = top;
                top = below!;
            }
        }

        connection = _taken;
        if (connection is null)
            return Volatile.Read(ref _box) == s_closed;
        _taken = connection.Below;
        connection.Below = null;
        connection.Begin();
        return true;
    }

    ValueTaskSourceStatus IValueTaskSource<IRingConnection?>.GetStatus(short token) =>
        _taken is not null || Volatile.Read(ref _box) is { } seen && seen != s_waiting ? ValueTaskSourceStatus.Succeeded : ValueTaskSourceStatus.Pending;

    void IValueTaskSource<IRingConnection?>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        if (token != _version || _awaiter.IsSet)
        {
            RingAwaiter.Refuse(this, continuation, state);
            return;
        }

        _awaiter.Set(continuation, state, flags);
        if (Interlocked.CompareExchange(ref _box, s_waiting, null) is not null)
            System.Threading.ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
    }

    IRingConnection? IValueTaskSource<IRingConnection?>.GetResult(short token)
    {
        if (token != _version || RingAwaiter.IsRefused(this))
            throw new InvalidOperationException("Concurrent accepts are not supported.");
        _version++;
        TryTake(out RingConnection? connection);
        return connection;
    }

    /// <summary>
    /// Kestrel's loop goes on, on the ring that accepted when it can (it hands the connection to the thread pool, and comes back): not on one that
    /// stands in for that one.
    /// </summary>
    private void Resume(RingThread? ring)
    {
        if (ServesOnRing && ring is not null && _awaiter.MayRunOn(ring))
        {
            _awaiter.RunOn(ring, null, request: false);
            return;
        }

        System.Threading.ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
    }

    void IThreadPoolWorkItem.Execute() => _awaiter.RunOnPool();

    // ---- The end ----------------------------------------------------------------------------------------------

    private void AskEnd()
    {
        Interlocked.Exchange(ref _ending, 1);
        for (int i = 0; i < _acceptors.Length; i++)
            Volatile.Read(ref _acceptors[i])?.AskEnd();
    }

    /// <summary>
    /// Stops accepting; ends once the address is free, or <paramref name="cancellationToken"/> says not to wait for that. It never
    /// throws: Kestrel, which gives it no time after a start that failed, would neither say why it failed nor close the rest.
    /// </summary>
    public async ValueTask UnbindAsync(CancellationToken cancellationToken)
    {
        AskEnd();
        await _unbound.Task.WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    ValueTask IRingListener.UnbindAsync() => UnbindAsync(CancellationToken.None);

    public async ValueTask DisposeAsync()
    {
        await UnbindAsync(CancellationToken.None).ConfigureAwait(false);
        while (TryTake(out RingConnection? connection) && connection is not null)
            connection.TurnAway();
        Host.Dispose(); // the server closes its connections before
    }
}
