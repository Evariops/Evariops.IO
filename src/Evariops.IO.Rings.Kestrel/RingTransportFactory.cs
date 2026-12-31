using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>What Kestrel asks for its listeners. It takes the IP addresses of a machine that has io_uring, and leaves the rest to the sockets.</summary>
internal sealed partial class RingTransportFactory(IOptions<RingKestrelOptions> options, IMemoryPoolFactory<byte> memory, ILoggerFactory logs)
    : IConnectionListenerFactory, IConnectionListenerFactorySelector
{
    private readonly ILogger _log = logs.CreateLogger("Evariops.IO.Rings.Kestrel");
    private RingLoads? _loads;
    private int _saidWhy;

    public bool CanBind(EndPoint endpoint)
    {
        if (endpoint is not IPEndPoint || !OperatingSystem.IsLinux())
            return false;
        RingPool pool = options.Value.Pool ?? RingPool.Shared;
        if (pool.TryCarryStreams())
            return true;
        if (Interlocked.Exchange(ref _saidWhy, 1) == 0)
            NotOnRings(_log, pool.BackendWithoutStreams);
        return false;
    }

    [LoggerMessage(2, LogLevel.Warning, "Kestrel serves with its own sockets: the pool of rings does not run on io_uring ({Backend}).")]
    private static partial void NotOnRings(ILogger log, string backend);

    [LoggerMessage(4, LogLevel.Warning, "Some of the rings carry no connection, and leave them to the others: they do not run on io_uring ({Backend}).")]
    private static partial void CarriesNone(ILogger log, string backend);

    [LoggerMessage(3, LogLevel.Debug, "Kestrel listens on {EndPoint} with {Rings} rings.")]
    private static partial void Listens(ILogger log, EndPoint endPoint, int rings);

    public ValueTask<IConnectionListener> BindAsync(EndPoint endpoint, CancellationToken cancellationToken = default)
    {
        if (endpoint is not IPEndPoint address)
            throw new NotSupportedException($"The rings listen on an IP address, not on {endpoint}.");
        if (!OperatingSystem.IsLinux())
            throw new PlatformNotSupportedException("Kestrel's connections need io_uring, which is Linux's.");
        RingKestrelOptions settings = options.Value;
        RingPool pool = settings.Pool ?? RingPool.Shared;
        if (!pool.TryCarryStreams())
            throw new PlatformNotSupportedException($"Kestrel's connections need io_uring: the pool of rings runs on {pool.BackendWithoutStreams}.");
        RingLoads loads = Volatile.Read(ref _loads) ?? Interlocked.CompareExchange(ref _loads, new RingLoads(pool, backend => CarriesNone(_log, backend)), null) ?? _loads!;

        Socket? socket = null;
        try
        {
            var ofRings = new RingTransportOptions
            {
                ResumeOnThreadPool = settings.ResumeOnThreadPool,
                MaxReadBufferSize = settings.MaxReadBufferSize,
                MaxWriteBufferSize = settings.MaxWriteBufferSize,
                Backlog = settings.Backlog,
                NoDelay = settings.NoDelay,
                MaxUnsentSize = settings.MaxUnsentSize,
                CloseTimeout = settings.CloseTimeout,
            };
            socket = RingListener.Bind(address, ofRings, joins: false);
            var host = new KestrelListenerHost(memory.Create(new MemoryPoolOptions { Owner = "kestrel" }), _log);
            var listener = new KestrelListener(new RingListener(loads, socket, ofRings, host), host);
            Listens(_log, listener.EndPoint, pool.CodeRingCount);
            return new(listener);
        }
        catch (SocketException e) when (e.SocketErrorCode == SocketError.AddressAlreadyInUse)
        {
            throw new AddressInUseException(e.Message, e);
        }
        catch
        {
            socket?.Dispose();
            throw;
        }
    }
}
