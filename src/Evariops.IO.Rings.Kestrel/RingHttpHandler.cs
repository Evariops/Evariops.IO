using System.Net;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// The calls that the requests of a server on the rings (<see cref="Microsoft.AspNetCore.Hosting.RingWebHostBuilderExtensions.UseRings"/>)
/// make to other servers: a gateway, a service that calls another. A request that calls from its ring gets a connection
/// that lives there too: the answer arrives where the request goes on, without a thread hop. Any other call goes through
/// the connections of an ordinary <see cref="SocketsHttpHandler"/>: from the thread pool, from code that left its request's
/// context (<c>ConfigureAwait(false)</c>), without io_uring, or without await (<see cref="HttpClient.Send(HttpRequestMessage)"/>).
/// </summary>
/// <remarks>
/// It is the innermost handler of a client: <c>new HttpClient(new RingHttpHandler())</c>, or with IHttpClientFactory
/// <c>services.AddHttpClient("name").ConfigurePrimaryHttpMessageHandler(() =&gt; new RingHttpHandler())</c>. Each ring has
/// connections of its own, and so have the other threads: <see cref="SocketsHttpHandler.MaxConnectionsPerServer"/> and the idle
/// connections count for each of them. The cookies are common to all.
/// </remarks>
public sealed class RingHttpHandler : HttpMessageHandler
{
    internal const long MaxReadBufferSize = 1024 * 1024; // of an answer that nobody reads: then its server waits
    internal const long MaxWriteBufferSize = 64 * 1024;

    private readonly Action<SocketsHttpHandler>? _configure;
    private readonly SocketsHttpHandler _ordinary;
    private readonly HttpMessageInvoker _elsewhere;
    private readonly OfRing?[] _ofRings = new OfRing?[64]; // by the ring's index, modulo; those of several pools may meet there
    private int _disposed;

    /// <summary>The connections of one ring. Added by that ring's thread, never taken away.</summary>
    private sealed class OfRing(RingThread ring, HttpMessageInvoker connections, OfRing? next)
    {
        public readonly RingThread Ring = ring;
        public readonly HttpMessageInvoker Connections = connections;
        public OfRing? Next = next;
    }

    /// <summary>A handler whose connections live on the ring that calls.</summary>
    /// <param name="configure">
    /// The settings of its connections. Called now, for those of the calls that come from no ring, then at the first call of
    /// each ring, on that ring, for its own. <see cref="SocketsHttpHandler.ConnectCallback"/> cannot be set: the rings connect.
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

        _elsewhere = new HttpMessageInvoker(_ordinary);
    }

    /// <summary>The connections to call from here: where the caller goes on, provided that it may block there (RingRequestContext).</summary>
    private HttpMessageInvoker Here =>
        OperatingSystem.IsLinux() && SynchronizationContext.Current is RingRequestContext { Ring: { IsCurrent: true } ring } ? On(ring) : _elsewhere;

    [System.Runtime.Versioning.SupportedOSPlatform("linux")]
    private HttpMessageInvoker On(RingThread ring)
    {
        ref OfRing? place = ref _ofRings[ring.Index & (_ofRings.Length - 1)];
        OfRing? first = Volatile.Read(ref place);
        for (OfRing? of = first; of is not null; of = of.Next)
        {
            if (of.Ring == ring)
                return of.Connections;
        }

        var added = new OfRing(ring, Make(ring), first);
        while (Interlocked.CompareExchange(ref place, added, first) is var seen && seen != first)
            added.Next = first = seen; // of another pool's ring: this one's own thread is here
        if (Volatile.Read(ref _disposed) != 0) // said before the places are looked at (full fences on both sides)
            added.Connections.Dispose();
        return added.Connections;
    }

    [System.Runtime.Versioning.SupportedOSPlatform("linux")]
    private HttpMessageInvoker Make(RingThread ring)
    {
        var handler = new SocketsHttpHandler();
        _configure?.Invoke(handler);
        if (handler.UseCookies)
            handler.CookieContainer = _ordinary.CookieContainer; // a cookie got on one ring is sent from the others
        handler.ConnectCallback = async (context, cancellationToken) =>
            new RingStream(await RingDial.Connect(ring, context.DnsEndPoint, cancellationToken).ConfigureAwait(false));
        return new HttpMessageInvoker(handler);
    }

    /// <inheritdoc/>
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
        Here.SendAsync(request, cancellationToken);

    /// <inheritdoc/>
    protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken) =>
        _elsewhere.Send(request, cancellationToken);

    /// <inheritdoc/>
    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _elsewhere.Dispose();
            foreach (ref OfRing? place in _ofRings.AsSpan())
            {
                for (OfRing? of = Interlocked.CompareExchange(ref place, null, null); of is not null; of = of.Next)
                    of.Connections.Dispose();
            }
        }

        base.Dispose(disposing);
    }
}
