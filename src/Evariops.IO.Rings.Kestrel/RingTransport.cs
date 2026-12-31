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
    public sealed class RingKestrelOptions
    {
        /// <summary>
        /// The pool whose rings carry the connections; null, <see cref="RingPool.Shared"/>. The files the application reads
        /// with the same pool while it serves a request are then read by the ring that serves it.
        /// </summary>
        public RingPool? Pool { get; set; }

        /// <summary>
        /// Whether Kestrel goes on on the thread pool when bytes arrive. False, the default: on the ring that received them,
        /// without a thread hop. An application that blocks or computes there for long, more than once in a while, is then served
        /// on the thread pool for a hundred times as long. True: always on the thread pool.
        /// </summary>
        public bool ResumeOnThreadPool { get; set; }

        /// <summary>
        /// The bytes received and not read yet by the application past which a connection stops receiving, until half of them
        /// are read; null, no bound. 1 MiB by default, as with Kestrel's sockets.
        /// </summary>
        public long? MaxReadBufferSize { get; set; } = 1024 * 1024;

        /// <summary>
        /// The bytes written by the application and not sent yet past which its flushes wait, until half of them are sent;
        /// null, no bound. 64 KiB by default, as with Kestrel's sockets.
        /// </summary>
        public long? MaxWriteBufferSize { get; set; } = 64 * 1024;

        /// <summary>
        /// The bytes that the kernel holds of a connection without having sent them, past which it takes no more (TCP_NOTSENT_LOWAT). What is on its way does
        /// not count. Null, the default: as many as it likes, some megabytes for a client that does not read.
        /// </summary>
        public int? MaxUnsentSize { get; set; }

        /// <summary>
        /// How long a connection that Kestrel is done with goes on with a client that takes nothing of what is left to send, before it is cut. One that is slow
        /// takes all the time that it needs. 60 s by default; null, no limit, as with Kestrel's sockets.
        /// </summary>
        public TimeSpan? CloseTimeout { get; set; } = TimeSpan.FromSeconds(60);

        /// <summary>The connections that wait to be accepted, for each address: the kernel keeps that many, and the rings as many. 512 by default, as with Kestrel's sockets.</summary>
        public int Backlog { get; set; } = 512;

        /// <summary>Whether what is written leaves at once rather than wait for more (TCP_NODELAY). True by default, as with Kestrel's sockets.</summary>
        public bool NoDelay { get; set; } = true;
    }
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
