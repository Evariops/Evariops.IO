using System.Net;
using System.Net.Sockets;
using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// Connections of TCP on the rings of a pool, for a server of one's own: accepted, received and sent by io_uring, each on one ring, which resumes
/// the code that waits for them. The same as those of Evariops.IO.Rings.Kestrel, without Kestrel nor ASP.NET Core.
/// </summary>
[SupportedOSPlatform("linux")]
public sealed class RingTransport
{
    private readonly RingTransportOptions _options;
    private readonly RingLoads _loads;

    /// <summary>Makes a transport. All that listens through it shares the rings evenly.</summary>
    /// <param name="options">Its settings, when the defaults will not do. Not to be changed afterwards.</param>
    /// <exception cref="PlatformNotSupportedException">The pool does not run on io_uring (<see cref="IsAvailable"/>).</exception>
    public RingTransport(RingTransportOptions? options = null)
    {
        _options = options ?? new RingTransportOptions();
        RingPool pool = _options.Pool ?? RingPool.Shared;
        if (!pool.TryCarryStreams())
            throw new PlatformNotSupportedException($"These connections need io_uring: the pool of rings runs on {pool.BackendWithoutStreams}.");
        _loads = new RingLoads(pool);
    }

    /// <summary>Whether a pool can carry connections: it runs on io_uring, which a container may refuse, or an old kernel lack.</summary>
    /// <param name="pool">The pool; null, <see cref="RingPool.Shared"/>.</param>
    public static bool IsAvailable(RingPool? pool = null) => OperatingSystem.IsLinux() && (pool ?? RingPool.Shared).TryCarryStreams();

    /// <summary>Listens on an address. IPv6's "any" address takes IPv4 too.</summary>
    /// <param name="address">The address. Port 0 takes a free one, that <see cref="IRingListener.Address"/> tells.</param>
    /// <exception cref="SocketException">The address cannot be listened to.</exception>
    public IRingListener Listen(IPEndPoint address)
    {
        ArgumentNullException.ThrowIfNull(address);
        Socket socket = RingListener.Bind(address, _options, joins: false);
        try
        {
            return new RingListener(_loads, socket, _options, new ConnectionHost(_options.Failed));
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    /// <summary>Receives datagrams at an address of UDP: each ring that runs code has a port there (<see cref="RingTransportOptions.MaxDatagramPorts"/>), and the kernel shares the clients among them. IPv6's "any" address takes IPv4 too.</summary>
    /// <param name="address">The address. Port 0 takes a free one, that <see cref="IRingDatagramEndpoint.Address"/> tells.</param>
    /// <param name="receiver">Who takes them, on the rings.</param>
    /// <exception cref="SocketException">The address cannot be received from: another has it, for one.</exception>
    public IRingDatagramEndpoint Bind(IPEndPoint address, IRingDatagramReceiver receiver)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(receiver);
        return new RingDatagramEndpoint(_loads.Pool, address, receiver, new ConnectionHost(_options.Failed), _options.MaxDatagramPorts is { } most and > 0 ? most : int.MaxValue);
    }
}

/// <summary>An address that is listened to.</summary>
public interface IRingListener : IAsyncDisposable
{
    /// <summary>The address.</summary>
    IPEndPoint Address { get; }

    /// <summary>
    /// The next connection; null once the address is no longer listened to. One caller at a time, which may go on on a ring: it hands the connection
    /// over, and comes back at once.
    /// </summary>
    ValueTask<IRingConnection?> AcceptAsync();

    /// <summary>Accepts no more, and ends once the address is free. The connections that were accepted go on.</summary>
    ValueTask UnbindAsync();
}
