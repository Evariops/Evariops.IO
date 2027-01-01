using System.Net;
using System.Net.Sockets;
using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Network;

/// <summary>The ports of an address, each on a ring of its own.</summary>
[SupportedOSPlatform("linux")]
internal sealed class RingDatagramEndpoint : IRingDatagramEndpoint
{
    private readonly RingDatagramPort[] _ports = [];

    /// <exception cref="SocketException">The address cannot be received from.</exception>
    public RingDatagramEndpoint(RingPool pool, IPEndPoint address, IRingDatagramReceiver receiver, ConnectionHost host, int mostPorts = int.MaxValue)
    {
        var sockets = new List<Socket>();
        try
        {
            // A ring that was refused its io_uring runs on worker threads, and carries no socket
            RingThread[] rings = [.. Enumerable.Range(0, pool.CodeRingCount).Select(pool.TryCodeRing).OfType<RingThread>().Where(static r => !r.OnThreads).Take(mostPorts)];
            for (int i = 0; i < rings.Length; i++)
            {
                sockets.Add(RingDatagramPort.Open(address, joins: i > 0));
                address = (IPEndPoint)sockets[0].LocalEndPoint!;
            }

            Address = address;
            _ports = [.. sockets.Select((socket, i) => new RingDatagramPort(rings[i], socket, receiver, host))];
            foreach (RingDatagramPort port in _ports)
                port.Begin();
        }
        catch
        {
            foreach (RingDatagramPort port in _ports) // the pool stops meanwhile: some have begun, perhaps
                _ = port.EndAsync();
            sockets.ForEach(static s => s.Dispose());
            throw;
        }
    }

    public IPEndPoint Address { get; }

    /// <summary>Tests: those that receive.</summary>
    internal int PortCount => _ports.Length;

    public async ValueTask DisposeAsync() => await Task.WhenAll(_ports.Select(static p => p.EndAsync())).ConfigureAwait(false);
}
