using System.Buffers;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
using System.Runtime.Versioning;
using System.Threading.Tasks.Sources;
using Evariops.IO.Rings.Interop;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.Logging;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// An address Kestrel listens on: one operation, on one ring, accepts its connections for as long as it is bound. Each goes
/// to live on the ring that carries the fewest.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed partial class RingListener : IConnectionListener, IRingStream, IValueTaskSource<ConnectionContext?>, IThreadPoolWorkItem, IWatched
{
    private static readonly TimeSpan s_afterRefusal = TimeSpan.FromMilliseconds(100);

    // In the place of the accepted connections: Kestrel waits for one; or there will be no more
    private static readonly object s_waiting = new(), s_closed = new();

    private readonly RingLoads _loads;
    private readonly RingThread _ring;
    private readonly Socket _socket;
    private readonly int _descriptor;
    private readonly ILogger _log;
    private readonly TaskCompletionSource _unbound = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Request _begin, _end;

    // The ring's thread
    private int _stream;
    private bool _accepting; // the kernel holds the operation
    private bool _ending;

    // Between the ring and Kestrel's loop: the connections it has not taken, the last on top, or one of the marks
    private object? _box;

    // Kestrel's loop
    private RingConnection? _taken; // the oldest first
    private Action<object?>? _continuation;
    private object? _state;
    private ExecutionContext? _context;
    private short _version;

    public RingListener(RingLoads loads, Socket socket, RingTransportOptions options, MemoryPool<byte> memory, ILogger log)
    {
        _loads = loads;
        _ring = loads.Pool.NextCodeRing();
        _socket = socket;
        _descriptor = (int)socket.Handle;
        _log = log;
        Memory = memory;
        ServesOnRing = !options.ResumeOnThreadPool;
        MaxReadBufferSize = options.MaxReadBufferSize is { } read and > 0 ? read : long.MaxValue / 4;
        MaxWriteBufferSize = options.MaxWriteBufferSize is { } write and > 0 ? write : long.MaxValue / 4;
        EndPoint = socket.LocalEndPoint!;
        SharedLocalEndPoint = EndPoint is IPEndPoint bound && (bound.Address.Equals(IPAddress.Any) || bound.Address.Equals(IPAddress.IPv6Any)) ? null : EndPoint;
        _begin = new Request(this, begin: true);
        _end = new Request(this, begin: false);
        _ring.Post(_begin);
    }

    public EndPoint EndPoint { get; }

    /// <summary>The address of every connection it accepts; null when it listens on all of the machine's.</summary>
    public EndPoint? SharedLocalEndPoint { get; }

    public MemoryPool<byte> Memory { get; }

    public bool ServesOnRing { get; }

    public long MaxReadBufferSize { get; }

    public long MaxWriteBufferSize { get; }

    /// <summary>Any thread: a connection ended.</summary>
    public void Left(RingThread ring) => _loads.Remove(ring);

    // ---- Accepting (the ring's thread) ----------------------------------------------------------------------

    private sealed class Request(RingListener listener, bool begin) : RingWorkItem
    {
        public int Posted;

        public override void Execute()
        {
            if (begin)
                listener.Begin();
            else
                listener.End();
        }
    }

    private void Begin()
    {
        _stream = _ring.AddStream(this);
        if (_ring.StreamsStopped)
        {
            End();
            return;
        }

        _loads.Pool.AddWatched(this);
        Accept();
    }

    private void Accept()
    {
        if (_accepting || _ending)
            return;
        _accepting = _ring.Uring!.AcceptAlways(_descriptor, _stream);
        if (!_accepting)
            AcceptLater(ENOMEM);
    }

    void IRingStream.Completed(StreamOp op, int result, uint flags)
    {
        if (result >= 0)
            Accepted(result);
        if ((flags & IORING_CQE_F_MORE) != 0)
            return;
        _accepting = false;
        if (_ending)
            Ended();
        else if (result >= 0 || result is -EINTR or -ECONNABORTED or -EAGAIN)
            Accept();
        else
            AcceptLater(-result);
    }

    /// <summary>The thread of a ring: its own, or the one that stands in for it.</summary>
    private void Accepted(int descriptor)
    {
        RingThread ring = _loads.Add(RingThread.Current ?? _ring);
        var connection = new RingConnection(this, ring, descriptor);
        connection.Begin();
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
                Resume();
                return;
            }

            if (seen == s_closed)
            {
                connection.Refuse();
                return;
            }

            connection.Below = (RingConnection?)seen;
            object? now = Interlocked.CompareExchange(ref _box, connection, seen);
            if (now == seen)
                return;
            seen = now;
        }
    }

    // ---- While its ring is held ------------------------------------------------------------------------------
    // Code that computes or sleeps for long on that ring kept the whole server from accepting anyone, though the other rings
    // had nothing to do. The one that watches (RingPool.WatchCodeRings) accepts in its place, every 10 ms while that lasts.

    private static readonly TimeSpan s_standsInEvery = TimeSpan.FromMilliseconds(10);
    private int _stoodIn;

    /// <summary>The connections that another ring accepted (tests).</summary>
    internal long AcceptedForIt;

    void IWatched.Watch(long now)
    {
        if (_ring.IsStuck(now) && Interlocked.Exchange(ref _stoodIn, 1) == 0)
            StandIn();
    }

    private void StandIn()
    {
        if (!_ring.IsStuck(Stopwatch.GetTimestamp()) || !TakeWaiting())
        {
            Volatile.Write(ref _stoodIn, 0);
            return;
        }

        if (RingAlarm.TrySetHere(s_standsInEvery, static s => ((RingListener)s!).StandIn(), this) is { } next)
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
            while (accept4(_descriptor, 0, 0, SOCK_CLOEXEC) is var accepted and >= 0)
            {
                AcceptedForIt++;
                Accepted(accepted);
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
        Refused(_log, EndPoint, ErrorMessage(errno), s_afterRefusal.TotalMilliseconds);
        RingAlarm.TrySetHere(s_afterRefusal, static s => ((RingListener)s!).Accept(), this)!.OfTheLibrary = true;
    }

    [LoggerMessage(1, LogLevel.Warning, "A connection to {EndPoint} could not be accepted: {Reason}. Trying again in {Milliseconds} ms.")]
    private static partial void Refused(ILogger log, EndPoint endPoint, string reason, double milliseconds);

    /// <summary>A callback of the application on the end of a connection threw. The connection ends all the same.</summary>
    internal void CallbackFailed(Exception failure) => ClosedCallbackFailed(_log, failure);

    [LoggerMessage(2, LogLevel.Error, "A callback registered on ConnectionClosed threw.")]
    private static partial void ClosedCallbackFailed(ILogger log, Exception failure);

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

    /// <summary>The kernel holds the address no more: Kestrel's loop is told, and the socket closes.</summary>
    private void Ended()
    {
        _loads.Pool.RemoveWatched(this);
        _ring.RemoveStream(_stream);
        _socket.Dispose();
        object? seen = Interlocked.Exchange(ref _box, s_closed);
        if (seen == s_waiting)
            Resume();
        for (var refused = seen as RingConnection; refused is not null; refused = refused.Below)
            refused.Refuse();
        _unbound.TrySetResult();
    }

    // ---- Kestrel's loop --------------------------------------------------------------------------------------

    public ValueTask<ConnectionContext?> AcceptAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.CanBeCanceled)
            return AcceptCancellable(cancellationToken);
        return TryTake(out RingConnection? connection) ? new(connection) : new(this, _version);
    }

    /// <summary>Kestrel gives no token. For another caller, a cancelled accept leaves the listener as it was only once it ended: it unbinds.</summary>
    private async ValueTask<ConnectionContext?> AcceptCancellable(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        using CancellationTokenRegistration registration = cancellationToken.UnsafeRegister(static s => ((RingListener)s!).AskEnd(), this);
        ConnectionContext? connection = await AcceptAsync(CancellationToken.None).ConfigureAwait(false);
        if (connection is null)
            cancellationToken.ThrowIfCancellationRequested();
        return connection;
    }

    /// <summary>The oldest connection not taken yet; or none, for good (true) or for now (false).</summary>
    private bool TryTake(out RingConnection? connection)
    {
        while (_taken is null && Volatile.Read(ref _box) is RingConnection top)
        {
            // Never the mark of the end, put back after: one that a ring accepted in between was neither served nor refused
            if (Interlocked.CompareExchange(ref _box, null, top) != top)
                continue; // one more came, or the end, which refused them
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
        _ = connection.RemoteEndPoint; // the kernel forgets it once the peer is gone, and whoever logs the connection asks later
        return true;
    }

    ValueTaskSourceStatus IValueTaskSource<ConnectionContext?>.GetStatus(short token) =>
        _taken is not null || Volatile.Read(ref _box) is { } seen && seen != s_waiting ? ValueTaskSourceStatus.Succeeded : ValueTaskSourceStatus.Pending;

    void IValueTaskSource<ConnectionContext?>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        if (token != _version || _continuation is not null)
            throw new InvalidOperationException("Concurrent accepts are not supported.");
        _state = state;
        _context = (flags & ValueTaskSourceOnCompletedFlags.FlowExecutionContext) != 0 ? ExecutionContext.Capture() : null;
        _continuation = continuation;
        if (Interlocked.CompareExchange(ref _box, s_waiting, null) is not null)
            System.Threading.ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
    }

    ConnectionContext? IValueTaskSource<ConnectionContext?>.GetResult(short token)
    {
        if (token != _version)
            throw new InvalidOperationException("Concurrent accepts are not supported.");
        _version++;
        TryTake(out RingConnection? connection);
        return connection;
    }

    /// <summary>Kestrel's loop goes on, here when it can (it hands the connection to the thread pool, and comes back): not on a ring that stands in for this one.</summary>
    private void Resume()
    {
        if (_context is null && ServesOnRing && _ring.IsCurrent && _ring.TakesStreamCode)
        {
            Action<object?> continuation = _continuation!;
            object? state = _state;
            _continuation = null;
            _state = null;
            _ring.RunStreamCode(continuation, state, null, request: false);
            return;
        }

        System.Threading.ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);
    }

    void IThreadPoolWorkItem.Execute()
    {
        Action<object?> continuation = _continuation!;
        object? state = _state;
        ExecutionContext? context = _context;
        _continuation = null;
        _state = null;
        _context = null;
        Resumption.Run(continuation, state, context);
    }

    // ---- The end ----------------------------------------------------------------------------------------------

    private void AskEnd()
    {
        if (Interlocked.Exchange(ref _end.Posted, 1) == 0 && !_ring.TryPost(_end))
            _unbound.TrySetResult(); // the ring stopped: it told this listener, which ended
    }

    /// <summary>
    /// Stops accepting; ends once the address is free, or <paramref name="cancellationToken"/> says not to wait for that. It never
    /// throws: Kestrel, which gives it no time after a start that failed, would neither say why it failed nor close the rest.
    /// </summary>
    public async ValueTask UnbindAsync(CancellationToken cancellationToken = default)
    {
        AskEnd();
        await _unbound.Task.WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    public async ValueTask DisposeAsync()
    {
        await UnbindAsync().ConfigureAwait(false);
        while (TryTake(out RingConnection? connection) && connection is not null)
            connection.Refuse();
        Memory.Dispose(); // Kestrel closes its connections before
    }
}
