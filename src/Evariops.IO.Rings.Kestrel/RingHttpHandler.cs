using System.Net;
using System.Runtime.Versioning;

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
/// It is the innermost handler of a client: <c>new HttpClient(new RingHttpHandler())</c>, or with IHttpClientFactory
/// <c>services.AddHttpClient("name").ConfigurePrimaryHttpMessageHandler(() =&gt; new RingHttpHandler())</c>. Each ring that serves
/// requests has connections of its own, and so has all other code: <see cref="SocketsHttpHandler.MaxConnectionsPerServer"/> and
/// the idle connections count for each of them. The cookies are common to all.
/// </remarks>
public sealed class RingHttpHandler : HttpMessageHandler
{
    internal const long MaxReadBufferSize = 1024 * 1024; // of an answer that nobody reads: then its server waits
    internal const long MaxWriteBufferSize = 64 * 1024;

    private readonly Action<SocketsHttpHandler>? _configure;
    private readonly SocketsHttpHandler _ordinary;
    private readonly HttpMessageInvoker _onSockets;
    private HttpMessageInvoker? _apart; // made for the first call that comes from no request of a ring
    private readonly OfRing?[] _ofRings = new OfRing?[64]; // by the ring's index, modulo; those of several pools may meet there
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

        _onSockets = new HttpMessageInvoker(_ordinary);
    }

    /// <summary>
    /// The connections to call from here: those of this ring, provided that the ring is told if the caller blocks
    /// (<see cref="RingRequestContext"/>); it would otherwise wait for good for an answer that it has to receive.
    /// </summary>
    private HttpMessageInvoker Here =>
        OperatingSystem.IsLinux() && SynchronizationContext.Current is RingRequestContext { Ring: { IsCurrent: true } ring } ? On(ring)
        : Volatile.Read(ref _apart) ?? MakeApart();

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
        _configure?.Invoke(handler);
        if (handler.UseCookies)
            handler.CookieContainer = _ordinary.CookieContainer; // a cookie got on one ring is sent from the others
        handler.ConnectCallback = async (context, cancellationToken) => new RingStream(
            await RingDial.Connect(ring ?? Apart.Rings!.NextCodeRing(), context.DnsEndPoint, servesOnRing: ring is not null, cancellationToken).ConfigureAwait(false));
        return new HttpMessageInvoker(handler);
    }

    /// <inheritdoc/>
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
        Here.SendAsync(request, cancellationToken);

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
