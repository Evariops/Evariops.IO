using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// A connection being made by the ring it will live on: the addresses of a host are tried one after the other, as .NET's
/// sockets try them. .NET never knows the socket: it would watch it with its epoll for as long as it lives.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RingDial : RingWorkItem, IRingStream
{
    private readonly RingThread _ring;
    private readonly IPAddress[] _addresses;
    private readonly int _port;
    private readonly bool _servesOnRing;
    private readonly int _keepAlive; // seconds; 0: none
    private readonly TaskCompletionSource<RingConnection> _made = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // The ring's thread
    private int _next;            // the address to try
    private int _stream = -1;
    private int _descriptor = -1; // the kernel connects it, unless -1
    private bool _givenUp;
    private int _errno;           // of the last address

    private RingDial(RingThread ring, IPAddress[] addresses, int port, bool servesOnRing, int keepAlive) =>
        (_ring, _addresses, _port, _servesOnRing, _keepAlive) = (ring, addresses, port, servesOnRing, keepAlive);

    /// <summary>
    /// Any thread. Fails as .NET's sockets do, with a <see cref="SocketException"/>. <paramref name="servesOnRing"/>: whether what
    /// waits for the connection goes on on the ring, or on the thread pool. <paramref name="keepAlive"/>: <see cref="RingConnectionOptions.KeepAlive"/>, in seconds.
    /// </summary>
    public static async Task<RingConnection> Connect(RingThread ring, DnsEndPoint to, bool servesOnRing, int keepAlive, CancellationToken cancellationToken)
    {
        IPAddress[] addresses = IPAddress.TryParse(to.Host, out IPAddress? address) ? [address]
            : await Dns.GetHostAddressesAsync(to.Host, to.AddressFamily, cancellationToken).ConfigureAwait(false);
        var dial = new RingDial(ring, addresses, to.Port, servesOnRing, keepAlive);
        if (!ring.TryPost(dial))
            throw Stopped();
        using (cancellationToken.UnsafeRegister(static s => ((RingDial)s!).GiveUp(), dial)) // after the dial itself in the ring's inbox
        {
            try
            {
                return await dial._made.Task.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                cancellationToken.ThrowIfCancellationRequested();
                throw Stopped();
            }
        }
    }

    private static IOException Stopped() => new("The pool of rings was disposed.");

    private sealed class GivingUp(RingDial dial) : RingWorkItem
    {
        public override void Execute() => dial.Cancel();
    }

    private void GiveUp() => _ring.TryPost(new GivingUp(this)); // a ring that stopped told the dial itself

    // ---- The ring's thread --------------------------------------------------------------------------------

    public override void Execute()
    {
        _stream = _ring.AddStream(this);
        _givenUp = _ring.StreamsStopped;
        TryNext();
    }

    private void TryNext()
    {
        while (!_givenUp && _next < _addresses.Length)
        {
            _errno = Try(new IPEndPoint(_addresses[_next++], _port).Serialize());
            if (_errno == 0)
                return;
            CloseDescriptor();
        }

        _ring.RemoveStream(_stream);
        if (_givenUp)
            _made.TrySetCanceled();
        else
            _made.TrySetException(new SocketException((int)ErrorOf(_errno), ErrorMessage(_errno)));
    }

    /// <summary>Asks the kernel for a connection: 0, or the error that prevents it.</summary>
    private unsafe int Try(SocketAddress to)
    {
        ReadOnlySpan<byte> address = to.Buffer.Span[..to.Size]; // as the kernel wants it: its family first, in the machine's order
        _descriptor = socket(MemoryMarshal.Read<ushort>(address), SOCK_STREAM | SOCK_CLOEXEC, IPPROTO_TCP);
        if (_descriptor < 0)
            return Marshal.GetLastPInvokeError();
        int on = 1;
        _ = setsockopt(_descriptor, IPPROTO_TCP, TCP_NODELAY, (nint)(&on), sizeof(int)); // as HttpClient's own connections
        RingConnection.AskWhetherItIsThere(_descriptor, _keepAlive);
        UringEngine uring = _ring.Uring!;
        nint kept = uring.Scratch(address.Length);
        if (kept == 0)
            return ENOMEM;
        address.CopyTo(new Span<byte>((void*)kept, address.Length));
        return uring.Connect(_descriptor, _stream, kept, address.Length) ? 0 : ENOMEM;
    }

    void IRingStream.Completed(StreamOp op, int result, uint flags)
    {
        if (result < 0)
        {
            _errno = -result;
            CloseDescriptor();
            TryNext();
            return;
        }

        _ring.RemoveStream(_stream);
        var connection = new RingConnection(_ring, _descriptor, RingHttpHandler.MaxReadBufferSize, RingHttpHandler.MaxWriteBufferSize, _servesOnRing, KestrelHost.OfCalls);
        _descriptor = -1;
        connection.Begin();
        _made.TrySetResult(connection);
    }

    private void Cancel()
    {
        _givenUp = true;
        if (_descriptor >= 0)
            _ring.Uring!.Cancel(_stream, StreamOp.Connect); // its completion comes, whichever way
    }

    void IRingStream.RingStopping() => Cancel();

    private void CloseDescriptor()
    {
        if (_descriptor >= 0)
            _ = close(_descriptor);
        _descriptor = -1;
    }

    private static SocketError ErrorOf(int errno) => errno switch
    {
        ECONNREFUSED => SocketError.ConnectionRefused,
        ETIMEDOUT => SocketError.TimedOut,
        EHOSTUNREACH => SocketError.HostUnreachable,
        ENETUNREACH => SocketError.NetworkUnreachable,
        EADDRNOTAVAIL => SocketError.AddressNotAvailable,
        ECONNRESET => SocketError.ConnectionReset,
        EACCES or EPERM => SocketError.AccessDenied,
        EMFILE or ENFILE => SocketError.TooManyOpenSockets,
        ENOMEM or ENOBUFS => SocketError.NoBufferSpaceAvailable,
        _ => SocketError.SocketError,
    };
}
