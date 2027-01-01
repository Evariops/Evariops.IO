using System.Diagnostics.Metrics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>What whoever runs a server sees of it without asking it: its connections, how they end, and the datagrams that are lost.</summary>
[Collection("Alone")] // some have the kernel refuse, which it then does to everybody
public sealed class MetricsTests : IAsyncLifetime
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);
    private readonly RingPool _pool = new(new RingPoolOptions { Rings = 2 });

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        RaceWindow.CallHook = null;
        RaceWindow.AnswerHook = null;
        RaceWindow.RefusesHook = null;
        await _pool.DisposeAsync();
    }

    /// <summary>The metrics of the pool now, by name and tags. What is zero is left out.</summary>
    private Dictionary<string, long> Collect()
    {
        string id = _pool.Id.ToString(CultureInfo.InvariantCulture);
        var seen = new Dictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = static (instrument, l) =>
        {
            if (instrument.Meter.Name == "Evariops.IO.Rings" && (instrument.Name.Contains("connections", StringComparison.Ordinal) || instrument.Name.Contains("accept", StringComparison.Ordinal) || instrument.Name.Contains("datagrams", StringComparison.Ordinal)))
                l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            bool mine = false;
            string key = instrument.Name["evariops.io.rings.".Length..];
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == "evariops.io.rings.pool")
                    mine = Convert.ToString(tag.Value, CultureInfo.InvariantCulture) == id;
                else
                    key += $" {tag.Value}";
            }

            if (mine && value != 0)
                seen[key] = value;
        });
        listener.Start();
        listener.RecordObservableInstruments();
        return seen;
    }

    private async Task Are(params (string Name, long Value)[] expected)
    {
        Dictionary<string, long> seen = [];
        for (long end = Environment.TickCount64 + (long)s_guard.TotalMilliseconds; Environment.TickCount64 < end; await Task.Delay(5)) // a ring may still be about to count
        {
            seen = Collect();
            if (seen.Count == expected.Length && expected.All(e => seen.GetValueOrDefault(e.Name) == e.Value))
                return;
        }

        Assert.Equal(expected.Select(static e => $"{e.Name}: {e.Value}").Order(), seen.Select(static s => $"{s.Key}: {s.Value}").Order());
    }

    /// <summary>Each connection is counted once as it comes and once as it ends, by how it did, on whichever ring that is.</summary>
    [UringFact]
    public async Task Connections_are_counted_by_how_they_end()
    {
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = _pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        await Are();
        var open = new List<(Socket Client, IRingConnection Server)>();
        for (int i = 0; i < 9; i++)
        {
            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await client.ConnectAsync(listener.Address);
            open.Add((client, (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!));
        }

        await Are(("connections accepted", 9));
        RingThread[] rings = [.. _pool.CodeRings];
        foreach ((Socket client, IRingConnection server) in open) // some go to live elsewhere, which begins nothing and ends nothing
        {
            var its = (RingConnection)server;
            its.MoveTo(rings.First(r => r != its.Ring));
            await client.SendAsync(new byte[1]);
            server.Input.AdvanceTo((await server.Input.ReadAsync().AsTask().WaitAsync(s_guard)).Buffer.End);
        }

        await Are(("connections accepted", 9));
        for (int i = 0; i < 9; i++)
        {
            (Socket client, IRingConnection server) = open[i];
            if (i < 2) // the client leaves in order
            {
                client.Shutdown(SocketShutdown.Both);
                await server.Input.ReadAsync().AsTask().WaitAsync(s_guard);
            }
            else if (i < 5) // or without a word
            {
                client.Close(0);
                await server.Input.ReadAsync().AsTask().WaitAsync(s_guard);
            }
            else if (i < 8)
            {
                server.Abort("enough");
            }

            if (i < 8)
                await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }

        await Are(("connections accepted", 1), ("connections.ended accepted closed", 2), ("connections.ended accepted reset", 3), ("connections.ended accepted cut", 3));
        await open[8].Server.DisposeAsync().AsTask().WaitAsync(s_guard); // the server leaves in order
        await Are(("connections.ended accepted closed", 3), ("connections.ended accepted reset", 3), ("connections.ended accepted cut", 3));
        open.ForEach(static o => o.Client.Dispose());
    }

    /// <summary>The kernel had no memory for the operation that accepts.</summary>
    [UringFact]
    public async Task Each_failure_to_accept_is_counted()
    {
        int refused = 0;
        RaceWindow.RefusesHook = op => op == StreamOp.Accept && Interlocked.Increment(ref refused) <= 3;
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = _pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        await Are(("accept_failures", 3)); // no client came: they are tries
    }

    /// <summary>A receiver that does not follow loses what the socket has no room for: nobody saw it, neither the server nor its client.</summary>
    [UringFact]
    public async Task Datagrams_that_are_lost_are_counted()
    {
        const int Count = 40_000;
        using var goesOn = new ManualResetEventSlim();
        var receiver = new Counting { Waits = goesOn };
        await using (IRingDatagramEndpoint endpoint = new RingTransport(new RingTransportOptions { Pool = _pool, MaxDatagramPorts = 1 }).Bind(new IPEndPoint(IPAddress.Loopback, 0), receiver))
        {
            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            client.Connect(endpoint.Address);
            var datagram = new byte[1000];
            for (int i = 0; i < Count; i++)
                client.Send(datagram);
            goesOn.Set();
            long before = -1;
            for (long now; (now = Volatile.Read(ref receiver.Came)) != before; await Task.Delay(200))
                before = now;
            Assert.InRange(before, 1, Count - 1);
            await Are(("datagrams.received", before), ("datagrams.lost receive", Count - before));

            RaceWindow.CallHook = static () => 1; // EPERM: a firewall, for one
            await Task.Run(() => receiver.Port!.Send(new byte[2500], 1000, receiver.From)); // three, by another thread than the ring's
            RaceWindow.CallHook = null;
            await Are(("datagrams.received", before), ("datagrams.lost receive", Count - before), ("datagrams.lost send", 3));
        }

        Assert.Contains("datagrams.lost receive", Collect().Keys); // what is counted stays so once the address is free
    }

    /// <summary>The kernel is asked once a second, and a last time before the address is let go.</summary>
    [UringFact]
    public async Task Those_lost_just_before_the_end_are_counted_too()
    {
        const int Count = 5_000;
        long received = 0, lost = 0;
        for (int round = 0; round < 5; round++)
        {
            using var goesOn = new ManualResetEventSlim();
            var receiver = new Counting { Waits = goesOn };
            await using IRingDatagramEndpoint endpoint = new RingTransport(new RingTransportOptions { Pool = _pool, MaxDatagramPorts = 1 }).Bind(new IPEndPoint(IPAddress.Loopback, 0), receiver);
            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            client.Connect(endpoint.Address);
            var datagram = new byte[8000];
            for (int i = 0; i < Count; i++)
                client.Send(datagram);
            goesOn.Set();
            long before = -1;
            for (long now; (now = Volatile.Read(ref receiver.Came)) != before; await Task.Delay(50))
                before = now;
            Assert.InRange(before, 1, Count - 1);
            (received, lost) = (received + before, lost + Count - before);
            await endpoint.DisposeAsync();
            await Are(("datagrams.received", received), ("datagrams.lost receive", lost));
        }
    }

    /// <summary>The kernel gives several at once, one behind the other: each is one.</summary>
    [UringFact]
    public async Task Datagrams_that_come_together_are_counted_one_by_one()
    {
        const int SOL_UDP = 17, UDP_SEGMENT = 103;
        using var goesOn = new ManualResetEventSlim(true);
        var receiver = new Counting { Waits = goesOn };
        await using IRingDatagramEndpoint endpoint = new RingTransport(new RingTransportOptions { Pool = _pool, MaxDatagramPorts = 1 }).Bind(new IPEndPoint(IPAddress.Loopback, 0), receiver);
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        client.Connect(endpoint.Address);
        client.SetRawSocketOption(SOL_UDP, UDP_SEGMENT, BitConverter.GetBytes(1200));
        client.Send(new byte[40 * 1200 + 77]);
        await Are(("datagrams.received", 41));
    }

    private sealed class Counting : IRingDatagramReceiver
    {
        public required ManualResetEventSlim Waits;
        public long Came;
        public RingDatagramPort? Port;
        public RingDatagramPath From;

        public void Receive(RingDatagramPort port, Span<byte> datagrams, int size, RingDatagramMark mark, in RingDatagramPath from)
        {
            Waits.Wait(s_guard);
            (Port, From) = (port, from);
            Volatile.Write(ref Came, Came + (datagrams.Length + size - 1) / size);
        }

        public void EndReceive(RingDatagramPort port)
        {
        }
    }
}
