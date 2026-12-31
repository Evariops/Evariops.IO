using Microsoft.Extensions.Http;
using Microsoft.Extensions.Options;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>The clients of IHttpClientFactory on io_uring.</summary>
public static class RingHttpClientBuilderExtensions
{
    /// <summary>
    /// The connections of this client live on the rings: a call that a request makes arrives where the request goes on. See <see cref="RingHttpHandler"/>, which is its
    /// primary handler from now on, for what it does elsewhere and where io_uring is not available.
    /// </summary>
    /// <param name="builder">The client, as <c>AddHttpClient</c> returns it.</param>
    /// <param name="configure">The settings of its connections, as for a <see cref="RingHttpHandler"/>.</param>
    public static IHttpClientBuilder UseRings(this IHttpClientBuilder builder, Action<SocketsHttpHandler>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        IServiceCollection services = builder.Services;
        if (!services.Any(static s => s.ImplementationType == typeof(HandlersOnRings)))
        {
            services.Insert(0, ServiceDescriptor.Singleton<IHttpMessageHandlerBuilderFilter, HandlersOnRings>()); // the first sees what all the others did
            Decorate(services);
        }

        return builder.ConfigurePrimaryHttpMessageHandler(() => new RingHttpHandler(configure));
    }

    private static void Decorate(IServiceCollection services)
    {
        int at = services.Count - 1;
        while (at >= 0 && (services[at].ServiceType != typeof(IHttpClientFactory) || services[at].IsKeyedService))
            at--;
        if (at < 0 || services[at] is not { ImplementationFactory: { } make, Lifetime: ServiceLifetime.Singleton })
            return; // a factory of the application's own: its clients are not known here
        services[at] = ServiceDescriptor.Singleton<IHttpClientFactory>(provider => new Clients((IHttpClientFactory)make(provider), provider));
    }

    /// <summary>Between the handlers of a client whose primary one is of the rings: <see cref="CallChain"/>.</summary>
    private sealed class HandlersOnRings : IHttpMessageHandlerBuilderFilter
    {
        public Action<HttpMessageHandlerBuilder> Configure(Action<HttpMessageHandlerBuilder> next) => builder =>
        {
            next(builder);
            if (OperatingSystem.IsLinux() && builder.PrimaryHandler is RingHttpHandler)
                CallChain.Weave(builder.AdditionalHandlers);
        };
    }

    /// <summary>The factory's clients. Those whose handlers are all .NET's own, over connections of the rings, are a <see cref="RingHttpClient"/>.</summary>
    private sealed class Clients(IHttpClientFactory factory, IServiceProvider provider) : IHttpClientFactory
    {
        private readonly IHttpMessageHandlerFactory? _handlers = provider.GetService<IHttpMessageHandlerFactory>();
        private readonly IOptionsMonitor<HttpClientFactoryOptions>? _options = provider.GetService<IOptionsMonitor<HttpClientFactoryOptions>>();

        public HttpClient CreateClient(string name)
        {
            ArgumentNullException.ThrowIfNull(name);
            if (!OperatingSystem.IsLinux() || _handlers is null || _options is null || _handlers.CreateHandler(name) is not { } handler || !CallChain.IsAllDotNets(handler))
                return factory.CreateClient(name);
            HttpClient client = RingHttpClient.Over(handler);
            foreach (Action<HttpClient> configure in _options.Get(name).HttpClientActions)
                configure(client);
            return client;
        }
    }
}
