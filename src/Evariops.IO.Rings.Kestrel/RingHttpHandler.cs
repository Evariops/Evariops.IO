using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Runtime.Versioning;
using System.Security.Cryptography.X509Certificates;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// <see cref="HttpClient"/> on io_uring: a gateway, a service that calls another. The handler is .NET's own
/// (<see cref="SocketsHttpHandler"/>), over connections that rings carry. A request that a ring serves
/// (<see cref="Microsoft.AspNetCore.Hosting.RingWebHostBuilderExtensions.UseRings"/>) calls over a connection of that ring: the answer
/// arrives where the request goes on, without a thread hop. All other code calls over connections of a ring apart, and goes
/// on on the thread pool. Where io_uring is not available, and for the calls without await
/// (<see cref="HttpClient.Send(HttpRequestMessage)"/>), the connections are .NET's sockets.
/// </summary>
/// <remarks>
/// It is for what makes its own <see cref="HttpMessageInvoker"/>, or its own chain of handlers. Prefer <see cref="RingHttpClient"/>, or with IHttpClientFactory
/// <c>services.AddHttpClient("name").UseRings()</c>: they know what calls this handler, and spare a request some hops to the thread pool. Each ring that serves
/// requests has connections of its own, and so has all other code: <see cref="SocketsHttpHandler.MaxConnectionsPerServer"/> and
/// the idle connections count for each of them. The cookies are common to all. A content that the application writes, or that is made from its objects (JSON), leaves in another
/// one, which stays in the request after the call and reads as it does.
/// </remarks>
public sealed class RingHttpHandler : HttpMessageHandler
{
    internal const long MaxReadBufferSize = 1024 * 1024; // of an answer that nobody reads: then its server waits
    internal const long MaxWriteBufferSize = 64 * 1024;

    /// <summary>
    /// How long a server may be silent before its machine is asked whether it is there, as <see cref="RingConnectionOptions.KeepAlive"/>: 60 s by default, and a connection whose server is lost ends two minutes after it was heard
    /// last, with the call that waits for it. Null: nobody asks. For the connections that are made from then on.
    /// </summary>
    public TimeSpan? KeepAlive { get; set; } = TimeSpan.FromSeconds(60);

    private readonly Action<SocketsHttpHandler>? _configure;
    private readonly SocketsHttpHandler _ordinary;
    private readonly HttpMessageInvoker _onSockets;
    private HttpMessageInvoker? _apart; // made for the first call that comes from no request of a ring
    private readonly OfRing?[] _ofRings = new OfRing?[64]; // by the ring's index, modulo; those of several pools may meet there
    private readonly bool _callsBack; // its settings have .NET run code of the application in the middle of a call
    private int _disposed;

    /// <summary>The connections of one ring. Added by that ring's thread, and taken away once it has stopped, by the next ring that comes to its place.</summary>
    private sealed record OfRing(RingThread Ring, HttpMessageInvoker Connections, OfRing? Next);

    /// <summary>Tests: the rings it has connections for.</summary>
    internal int RingsKept
    {
        get
        {
            int count = 0;
            foreach (OfRing? first in _ofRings)
            {
                for (OfRing? of = first; of is not null; of = of.Next)
                    count++;
            }

            return count;
        }
    }

    /// <summary>Tests: whether a call of its own left by a ring apart. The connections there are those of all the handlers of the process.</summary>
    internal bool HasCalledFromApart => Volatile.Read(ref _apart) is not null;

    /// <summary>A handler whose connections live on the rings.</summary>
    /// <param name="configure">
    /// The settings of its connections. Called now, then again for the connections of each ring that serves requests, at its first
    /// call and on its thread, and for those of all other code. <see cref="SocketsHttpHandler.ConnectCallback"/> cannot be set: the rings connect.
    /// </param>
    public RingHttpHandler(Action<SocketsHttpHandler>? configure = null)
    {
        _configure = configure;
        _ordinary = new SocketsHttpHandler();
        configure?.Invoke(_ordinary);
        if (_ordinary.ConnectCallback is not null)
        {
            _ordinary.Dispose();
            throw new ArgumentException("The rings make the connections: ConnectCallback cannot be set.", nameof(configure));
        }

        _callsBack = CallsBack(_ordinary);
        _onSockets = new HttpMessageInvoker(_ordinary);
    }

    /// <summary>
    /// Whether a call runs code that the application gave with the settings, other than the check of a certificate (<see cref="Make"/>). All of the call then keeps the context of its request,
    /// for that code may block: it is slower by about a third.
    /// </summary>
    private static bool CallsBack(SocketsHttpHandler handler)
    {
        IWebProxy? proxy = handler.UseProxy ? handler.Proxy ?? HttpClient.DefaultProxy : null;
        return handler.PlaintextStreamFilter is not null || handler.RequestHeaderEncodingSelector is not null || handler.ResponseHeaderEncodingSelector is not null
#if NET11_0_OR_GREATER
#pragma warning disable SYSLIB5008 // for evaluation: an application may have chosen to use it
            || handler.ShouldEvictConnection is not null
#pragma warning restore SYSLIB5008
#endif
            || !IsDotNets(handler.Credentials) || !IsDotNets(handler.DefaultProxyCredentials) || !IsDotNets(proxy) || !IsDotNets(proxy?.Credentials)
            || !IsDotNets(handler.ActivityHeadersPropagator);

        static bool IsDotNets(object? given) => given?.GetType().Assembly is not { } of
            || of == typeof(NetworkCredential).Assembly || of == typeof(WebProxy).Assembly || of == typeof(SocketsHttpHandler).Assembly || of == typeof(DistributedContextPropagator).Assembly;
    }

    /// <summary>
    /// The rings of the calls that come from no request of a ring. They run no code of the application, so that none can hold them:
    /// whatever waits for a call, on any thread, the call goes on.
    /// </summary>
    [SupportedOSPlatform("linux")]
    internal static class Apart
    {
        // One was better than two on two processors: 60 % more requests than on the sockets, against 20. It receives for a crowd
        // each time it wakes. A larger machine was not measured. They read no file: hence no more than one buffer for that
        public static readonly RingPool? Rings = RingPool.IsSupported
            ? new RingPool(new RingPoolOptions { Rings = Math.Max(1, Environment.ProcessorCount / 8), Depth = 1, Buffers = 1, BufferSize = 4096 }) : null;

        public static readonly bool Available = Rings?.TryCarryStreams() ?? false;
    }

    private HttpMessageInvoker MakeApart()
    {
        HttpMessageInvoker made = OperatingSystem.IsLinux() && Apart.Available ? Make(null) : _onSockets;
        if (Interlocked.CompareExchange(ref _apart, made, null) is { } first)
        {
            if (made != _onSockets)
                made.Dispose();
            return first;
        }

        if (Volatile.Read(ref _disposed) != 0) // as in On
            made.Dispose();
        return made;
    }

    [SupportedOSPlatform("linux")]
    private HttpMessageInvoker On(RingThread ring)
    {
        ref OfRing? place = ref _ofRings[ring.Index & (_ofRings.Length - 1)];
        OfRing? first = Volatile.Read(ref place);
        for (OfRing? of = first; of is not null; of = of.Next)
        {
            if (of.Ring == ring)
                return of.Connections;
        }

        HttpMessageInvoker connections = Make(ring);
        while (Interlocked.CompareExchange(ref place, new OfRing(ring, connections, Living(first)), first) is var seen && seen != first)
            first = seen; // of another pool's ring: this one's own thread is here
        for (; first is not null; first = first.Next)
        {
            if (first.Ring.Exited.IsCompleted && !Holds(place, first.Connections))
                first.Connections.Dispose(); // of a pool that is no more: a handler that outlives many of them kept them all
        }

        if (Volatile.Read(ref _disposed) != 0) // said before the places are looked at (full fences on both sides)
            connections.Dispose();
        return connections;

        static OfRing? Living(OfRing? of) =>
            of is null ? null
            : of.Ring.Exited.IsCompleted ? Living(of.Next)
            : Living(of.Next) is var next && next == of.Next ? of : of with { Next = next };

        static bool Holds(OfRing? of, HttpMessageInvoker connections)
        {
            for (; of is not null; of = of.Next)
            {
                if (of.Connections == connections)
                    return true;
            }

            return false;
        }
    }

    /// <summary>For the requests of a ring; or, without one, for all other code.</summary>
    [SupportedOSPlatform("linux")]
    private HttpMessageInvoker Make(RingThread? ring)
    {
        var handler = new SocketsHttpHandler();
        if (_configure is not null)
        {
            RingRequestContext.InTheApplication(static s =>
            {
                s._configure(s.handler);
                return true;
            }, (_configure, handler));
        }

        CheckInTheApplication(handler.SslOptions);
        if (handler.UseCookies)
            handler.CookieContainer = _ordinary.CookieContainer; // a cookie got on one ring is sent from the others
        handler.ConnectCallback = async (context, cancellationToken) => new RingStream(
            await RingDial.Connect(ring ?? Apart.Rings!.NextStreamRing(), context.DnsEndPoint, servesOnRing: ring is not null, RingConnectionOptions.SecondsOf(KeepAlive), cancellationToken).ConfigureAwait(false));
        return new HttpMessageInvoker(handler);
    }

    // ---- What checks and chooses certificates --------------------------------------------------------------
    // .NET makes a connection in the flow of the call that needs it first: these are called in the middle of its code

    /// <summary>The application may give the same options to each of its handlers: once is enough.</summary>
    [SupportedOSPlatform("linux")]
    private static void CheckInTheApplication(SslClientAuthenticationOptions options)
    {
        if (options.RemoteCertificateValidationCallback is { Target: not Checks } validates)
            options.RemoteCertificateValidationCallback = new Checks(validates, null).Validate;
        if (options.LocalCertificateSelectionCallback is { Target: not Checks } chooses)
            options.LocalCertificateSelectionCallback = new Checks(null, chooses).Choose;
    }

    [SupportedOSPlatform("linux")]
    private sealed class Checks(RemoteCertificateValidationCallback? validates, LocalCertificateSelectionCallback? chooses)
    {
        public bool Validate(object sender, X509Certificate? certificate, X509Chain? chain, SslPolicyErrors errors) =>
            RingRequestContext.InTheApplication(static s => s.validates(s.sender, s.certificate, s.chain, s.errors), (validates: validates!, sender, certificate, chain, errors));

        public X509Certificate Choose(object sender, string targetHost, X509CertificateCollection localCertificates, X509Certificate? remoteCertificate, string[] acceptableIssuers) =>
            RingRequestContext.InTheApplication(static s => s.chooses(s.sender, s.targetHost, s.localCertificates, s.remoteCertificate, s.acceptableIssuers),
                (chooses: chooses!, sender, targetHost, localCertificates, remoteCertificate, acceptableIssuers))!;
    }

    // ---- Calls -----------------------------------------------------------------------------------------------

    /// <inheritdoc/>
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        // The connections of this ring, provided that it is told if the caller blocks: it would otherwise wait for good for an answer that it has to receive. The code
        // of a request says so by its context. .NET's own has none in a call, and does not block: it comes from HttpClient, or from a handler that the library knows (CallChain)
        if (OperatingSystem.IsLinux() && (SynchronizationContext.Current is { } current ? current as RingRequestContext : RingRequestContext.OfCall) is { Ring.IsCurrent: true } context)
            return SendOnRing(context, request, cancellationToken);
        return (Volatile.Read(ref _apart) ?? MakeApart()).SendAsync(request, cancellationToken);
    }

    [SupportedOSPlatform("linux")]
    private Task<HttpResponseMessage> SendOnRing(RingRequestContext context, HttpRequestMessage request, CancellationToken cancellationToken)
    {
        HttpMessageInvoker connections = On(context.Ring);
        if (_callsBack)
            return RingRequestContext.InTheApplication(static call => call.connections.SendAsync(call.request, call.cancellationToken), (connections, request, cancellationToken));
        if (SynchronizationContext.Current is not null)
            return context.InDotNet(static call => Send(call.connections, call.request, call.cancellationToken), (connections, request, cancellationToken));
        return Send(connections, request, cancellationToken);
    }

    // The call is the last thing its method does: .NET 11 makes no task for a method that only passes one on
    [SupportedOSPlatform("linux")]
    private static Task<HttpResponseMessage> Send(HttpMessageInvoker connections, HttpRequestMessage request, CancellationToken cancellationToken)
    {
        if (!WrittenContent.IsDotNets(request.Content))
            request.Content = WrittenContent.Around(request.Content!); // and stays so: a method that puts it back waits for the answer, and costs 4 % of the calls that send JSON
        return connections.SendAsync(request, cancellationToken);
    }

    /// <inheritdoc/>
    protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken) =>
        _onSockets.Send(request, cancellationToken);

    /// <inheritdoc/>
    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _onSockets.Dispose();
            Interlocked.CompareExchange(ref _apart, null, null)?.Dispose();
            foreach (ref OfRing? place in _ofRings.AsSpan())
            {
                for (OfRing? of = Interlocked.CompareExchange(ref place, null, null); of is not null; of = of.Next)
                    of.Connections.Dispose();
            }
        }

        base.Dispose(disposing);
    }
}
