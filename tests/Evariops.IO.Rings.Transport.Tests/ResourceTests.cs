using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Transport.Tests;

[CollectionDefinition("Alone", DisableParallelization = true)]
public sealed class Alone;

/// <summary>What a server that runs for months uses: what a connection or a datagram took comes back, and none costs more than the one before.</summary>
[Collection("Alone")] // the whole process is measured
public sealed class ResourceTests
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);

    private static async Task Until(Func<bool> condition, Func<string> otherwise)
    {
        for (long end = Environment.TickCount64 + (long)s_guard.TotalMilliseconds; !condition(); await Task.Delay(5))
            Assert.True(Environment.TickCount64 < end, otherwise());
    }

    /// <summary>However a connection ends, its ring counts it no more, and its descriptor is closed: rings that seem full get no more connections.</summary>
    [UringTheory]
    [InlineData("client")]
    [InlineData("server")]
    [InlineData("reset")]
    [InlineData("abort")]
    [InlineData("one side")]
    public async Task What_a_connection_took_comes_back_however_it_ends(string how)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 3 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        var carried = (RingListener)listener;
        await Rounds(20); // what is made once is made
        int descriptors = Descriptors();
        await Rounds(200);
        await Until(() => carried.Carried.All(static n => n == 0), () => $"The rings still count {string.Join(", ", carried.Carried)}");
        await Until(() => Descriptors() <= descriptors + 5, () => $"{Descriptors()} descriptors, and {descriptors} before");

        static int Descriptors() => Directory.GetFiles("/proc/self/fd").Length;

        async Task Rounds(int count)
        {
            for (int i = 0; i < count; i++)
            {
                using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                await client.ConnectAsync(listener.Address);
                IRingConnection server = (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
                await client.SendAsync(new byte[10]);
                ReadResult read = await server.Input.ReadAsync().AsTask().WaitAsync(s_guard);
                server.Input.AdvanceTo(read.Buffer.End);
                server.Output.Write(new byte[10]);
                await server.Output.FlushAsync();
                switch (how)
                {
                    case "client":
                        client.Shutdown(SocketShutdown.Both);
                        break;
                    case "reset":
                        client.Close(0);
                        break;
                    case "abort":
                        server.Abort("enough");
                        break;
                    case "one side":
                        server.EndSending();
                        break;
                }

                await server.DisposeAsync().AsTask().WaitAsync(s_guard);
            }
        }
    }

    /// <summary>
    /// The room that a datagram leaves from serves the next one: more on their way at once than a port kept rooms for made it 64 KiB anew for each, and one by one, none came back.
    /// </summary>
    [UringTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_datagram_allocates_nothing(bool isTogether)
    {
        const int Rounds = 100;
        await using IRingDatagramEndpoint endpoint = new RingTransport(new RingTransportOptions { MaxDatagramPorts = 1 }).Bind(new IPEndPoint(IPAddress.Loopback, 0), new Echo(isTogether));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp) { ReceiveBufferSize = 4 << 20, SendBufferSize = 4 << 20, ReceiveTimeout = 5_000 };
        client.Connect(endpoint.Address);
        var bytes = new byte[2000];
        long before = 0;
        int came = 0;
        for (int round = -20; round < Rounds; round++)
        {
            if (round == 0)
                (before, came) = (GC.GetTotalAllocatedBytes(precise: true), 0);
            client.Send(bytes.AsSpan(0, 1));
            for (int i = 0; i < Echo.AtOnce; i++, came++)
                client.Receive(bytes);
        }

        long each = (GC.GetTotalAllocatedBytes(precise: true) - before) / came;
        Assert.InRange(each, 0, 100); // a room is 65,792
    }

    private sealed class Echo(bool isTogether) : IRingDatagramReceiver
    {
        public const int AtOnce = 200; // none has left when the last one is sent

        private readonly byte[] _answer = new byte[200];

        public void Receive(RingDatagramPort port, Span<byte> datagrams, int size, RingDatagramMark mark, in RingDatagramPath from)
        {
            port.SendsTogether = isTogether;
            for (int i = 0; i < AtOnce; i += 2)
                port.Send(_answer, 100, from);
        }

        public void EndReceive(RingDatagramPort port)
        {
        }
    }

    /// <summary>A datagram that is too long for the path is refused, and not cut in pieces, whatever its address is: who sends them looks for the longest that passes.</summary>
    [UringTheory]
    [InlineData("127.0.0.1")]
    [InlineData("::1")]
    [InlineData("::")]
    public void A_datagram_is_never_cut_on_its_way(string address)
    {
        const int IPPROTO_IP = 0, IPPROTO_IPV6 = 41, IP_MTU_DISCOVER = 10, IPV6_MTU_DISCOVER = 23, Probe = 3;
        using Socket socket = RingDatagramPort.Open(new IPEndPoint(IPAddress.Parse(address), 0), joins: false);
        Assert.Equal(Probe, Option(IPPROTO_IP, IP_MTU_DISCOVER)); // an address of IPv6 may take IPv4 too
        if (address.Contains(':'))
            Assert.Equal(Probe, Option(IPPROTO_IPV6, IPV6_MTU_DISCOVER));

        int Option(int level, int name)
        {
            Span<byte> value = stackalloc byte[sizeof(int)];
            socket.GetRawSocketOption(level, name, value);
            return BitConverter.ToInt32(value);
        }
    }
}
