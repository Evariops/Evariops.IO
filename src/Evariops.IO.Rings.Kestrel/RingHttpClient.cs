using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// An <see cref="HttpClient"/> on io_uring, for the life of the application: the shortest way to call another server from a request that a ring serves. Its connections are those of a
/// <see cref="RingHttpHandler"/>, and so are its rules. With IHttpClientFactory:
/// <see cref="Microsoft.Extensions.DependencyInjection.RingHttpClientBuilderExtensions.UseRings"/>.
/// </summary>
/// <remarks>
/// A plain <see cref="HttpClient"/> over a <see cref="RingHttpHandler"/> does the same work. But that handler does not know what calls it, and code that awaits the client with
/// <c>ConfigureAwait(false)</c>, as libraries do, then goes on on the thread pool: up to a third fewer requests per second. Here it goes on on the ring.
/// </remarks>
public sealed class RingHttpClient : HttpClient
{
    /// <summary>A client whose connections live on the rings.</summary>
    /// <param name="configure">The settings of its connections, as for a <see cref="RingHttpHandler"/>.</param>
    /// <param name="handlers">What each call goes through first, the outermost before the others. The client gives each its <see cref="DelegatingHandler.InnerHandler"/>, and disposes them.</param>
    public RingHttpClient(Action<SocketsHttpHandler>? configure = null, params IEnumerable<DelegatingHandler> handlers)
        : this(Chain(new RingHttpHandler(configure), handlers), disposeHandler: true)
    {
    }

    private RingHttpClient(HttpMessageHandler handler, bool disposeHandler)
        : base(handler, disposeHandler)
    {
    }

    /// <summary>For a client of IHttpClientFactory, whose handlers are all .NET's own and serve other clients too.</summary>
    [SupportedOSPlatform("linux")]
    internal static RingHttpClient Over(HttpMessageHandler shared) => new(new CallChain.FromHttpClient { InnerHandler = shared }, disposeHandler: false);

    private static HttpMessageHandler Chain(HttpMessageHandler rings, IEnumerable<DelegatingHandler> handlers)
    {
        ArgumentNullException.ThrowIfNull(handlers);
        List<DelegatingHandler> chain = [.. handlers];
        foreach (DelegatingHandler handler in chain)
        {
            ArgumentNullException.ThrowIfNull(handler, nameof(handlers));
            if (handler.InnerHandler is not null)
                throw new ArgumentException($"{handler.GetType()} already has an inner handler: the client gives each its own.", nameof(handlers));
        }

        if (OperatingSystem.IsLinux())
        {
            if (chain.Count == 0)
                chain.Add(new CallChain.FromHttpClient());
            else
                CallChain.Weave(chain);
        }

        HttpMessageHandler inner = rings;
        for (int i = chain.Count - 1; i >= 0; i--)
        {
            chain[i].InnerHandler = inner;
            inner = chain[i];
        }

        return inner;
    }
}
