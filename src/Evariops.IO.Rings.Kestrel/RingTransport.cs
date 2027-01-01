using Microsoft.AspNetCore.Server.Kestrel.Transport.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Evariops.IO.Rings.Kestrel
{
    /// <summary>A connection on the rings, as the application sees it (<c>context.Features.Get&lt;IRingConnectionFeature&gt;()</c>).</summary>
    public interface IRingConnectionFeature
    {
        /// <summary>The bytes received from the socket so far.</summary>
        long BytesReceived { get; }

        /// <summary>The bytes the socket took so far.</summary>
        long BytesSent { get; }

        /// <summary>
        /// Completes once the connection neither receives nor sends any more: its counts are final. Whoever waits for it goes on on the
        /// thread pool, or with the context it awaited it in; never on the connection's ring without one.
        /// </summary>
        Task Ended { get; }

        /// <summary>
        /// Whether a peer that resets the connection ends it for whoever reads it as one that closes it does: its read is over, and throws nothing.
        /// False, the default: the read throws a <see cref="Microsoft.AspNetCore.Connections.ConnectionResetException"/>, as Kestrel expects of a
        /// transport. For a protocol of one's own, to which both are the same end: an exception for each connection is a cost where they are short.
        /// </summary>
        bool EndsOnReset { get; set; }
    }

    /// <summary>The settings of Kestrel's connections on the rings (<see cref="Microsoft.AspNetCore.Hosting.RingWebHostBuilderExtensions.UseRings"/>).</summary>
    public sealed class RingKestrelOptions : RingConnectionOptions;
}

namespace Microsoft.AspNetCore.Hosting
{
    /// <summary>Kestrel on io_uring.</summary>
    public static class RingWebHostBuilderExtensions
    {
        /// <summary>
        /// Kestrel's connections are accepted, received and sent by the rings of a <see cref="Evariops.IO.Rings.RingPool"/> (Linux, io_uring), and
        /// its requests are served where their bytes arrive. Where io_uring is not available, and for the addresses that are
        /// not of TCP/IP, Kestrel's own sockets serve as before, and the log says why.
        /// </summary>
        /// <param name="builder">The host of the application (<c>builder.WebHost</c>).</param>
        /// <param name="configure">Changes the settings, if they are to be changed.</param>
        public static IWebHostBuilder UseRings(this IWebHostBuilder builder, Action<Evariops.IO.Rings.Kestrel.RingKestrelOptions>? configure = null)
        {
            ArgumentNullException.ThrowIfNull(builder);
            return builder.ConfigureServices(services =>
            {
                // Kestrel asks the factories in turn, the last registered first, whether they take an address
                services.TryAddEnumerable(ServiceDescriptor.Singleton<IConnectionListenerFactory, SocketTransportFactory>());
                services.TryAddEnumerable(ServiceDescriptor.Singleton<IConnectionListenerFactory, RingTransportFactory>());
                services.TryAddEnumerable(ServiceDescriptor.Singleton<IStartupFilter, RingRequests>());
                if (configure is not null)
                    services.Configure(configure);
            });
        }
    }
}
