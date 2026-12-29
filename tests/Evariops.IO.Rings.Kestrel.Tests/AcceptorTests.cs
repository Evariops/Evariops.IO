using System.Net;
using System.Net.Sockets;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging.Abstractions;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>The rings that accept the connections of an address (<see cref="RingListener"/>).</summary>
[Collection("Alone")]
public sealed class AcceptorTests
{
    private static async Task<(RingPool Pool, RingListener Listener, IPEndPoint At)> Listen(int rings, IPAddress? address = null)
    {
        var pool = new RingPool(new RingPoolOptions { Rings = rings });
        var options = new RingTransportOptions { Pool = pool };
        var factory = new RingTransportFactory(Microsoft.Extensions.Options.Options.Create(options), new Memories(), NullLoggerFactory.Instance);
        var listener = (RingListener)await factory.BindAsync(new IPEndPoint(address ?? IPAddress.Loopback, 0));
        return (pool, listener, new IPEndPoint(IPAddress.Loopback, ((IPEndPoint)listener.EndPoint).Port));
    }

    private sealed class Memories : IMemoryPoolFactory<byte>
    {
        public System.Buffers.MemoryPool<byte> Create(MemoryPoolOptions? options = null) => System.Buffers.MemoryPool<byte>.Shared;
    }

    private static async Task<List<ConnectionContext>> AcceptAll(RingListener listener)
    {
        var accepted = new List<ConnectionContext>();
        while (await listener.AcceptAsync() is { } connection)
            accepted.Add(connection);
        return accepted;
    }

    // Connections that wait in the socket's queue while the ring is held come at once then: it accepts them without a sleep
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)] // [::], where IPv4 comes too
    public async Task Others_accept_too_once_connections_rush_in(bool any)
    {
        const int Clients = 400;
        (RingPool pool, RingListener listener, IPEndPoint at) = await Listen(rings: 16, any ? IPAddress.IPv6Any : null);
        Task<List<ConnectionContext>> accepting = AcceptAll(listener);
        Assert.Equal(1, listener.AcceptorCount);
        var clients = new List<Socket>();
        for (long end = Environment.TickCount64 + 20_000; listener.AcceptorCount < 4 && Environment.TickCount64 < end;)
        {
            Socket[] wave = [.. Enumerable.Range(0, Clients).Select(_ => new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))];
            await Task.WhenAll(wave.Select(c => c.ConnectAsync(at))).WaitAsync(Served.Guard);
            clients.AddRange(wave);
        }

        Assert.Equal(4, listener.AcceptorCount); // one for four rings, and no more

        // Whichever of them has it, each connection is accepted once, and none is left when the address is given up
        Socket[] after = [.. Enumerable.Range(0, Clients).Select(_ => new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))];
        await Task.WhenAll(after.Select(c => c.ConnectAsync(at))).WaitAsync(Served.Guard);
        clients.AddRange(after);
        await Task.Delay(200);
        await listener.UnbindAsync().AsTask().WaitAsync(Served.Guard);
        List<ConnectionContext> accepted = await accepting.WaitAsync(Served.Guard);
        Assert.Equal(clients.Count, accepted.Count);
        await Assert.ThrowsAnyAsync<SocketException>(async () =>
        {
            using var late = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await late.ConnectAsync(at);
        });

        clients.ForEach(c => c.Dispose());
        foreach (ConnectionContext connection in accepted)
            await connection.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);
    }

    // Rings that share an address must not let another server take it without a word
    [RingsFact]
    public async Task An_address_in_use_is_refused()
    {
        (RingPool pool, RingListener listener, IPEndPoint at) = await Listen(rings: 2);
        var second = new RingTransportFactory(Microsoft.Extensions.Options.Options.Create(new RingTransportOptions { Pool = pool }), new Memories(), NullLoggerFactory.Instance);
        await Assert.ThrowsAsync<AddressInUseException>(async () => await second.BindAsync(at));
        using (var plain = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))
            Assert.Equal(SocketError.AddressAlreadyInUse, Assert.Throws<SocketException>(() => plain.Bind(at)).SocketErrorCode);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);
    }

    // The pool is disposed under a listener with several of them: each is over, and Kestrel's loop is told once
    [RingsFact]
    public async Task A_pool_that_is_disposed_ends_all_of_them()
    {
        (RingPool pool, RingListener listener, IPEndPoint at) = await Listen(rings: 8);
        Task<List<ConnectionContext>> accepting = AcceptAll(listener);
        var clients = new List<Socket>();
        for (long end = Environment.TickCount64 + 20_000; listener.AcceptorCount < 2 && Environment.TickCount64 < end;)
        {
            Socket[] wave = [.. Enumerable.Range(0, 400).Select(_ => new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))];
            await Task.WhenAll(wave.Select(c => c.ConnectAsync(at))).WaitAsync(Served.Guard);
            clients.AddRange(wave);
        }

        Assert.Equal(2, listener.AcceptorCount);
        Task disposing = pool.DisposeAsync().AsTask();
        foreach (ConnectionContext connection in await accepting.WaitAsync(Served.Guard))
            await connection.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await disposing.WaitAsync(Served.Guard);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        clients.ForEach(c => c.Dispose());
    }

    [RingsFact]
    public async Task Connections_share_the_rings_out()
    {
        const int Rings = 4, Each = 25;
        await using Served server = await Served.Start(context => context.Response.WriteAsync("done"), pool: new RingPool(new RingPoolOptions { Rings = Rings }));
        var clients = new Socket[Rings * Each];
        for (int i = 0; i < clients.Length; i++)
        {
            clients[i] = await server.Connect();
            await clients[i].Get();
            await clients[i].Answer();
        }

        int[] counts = [.. server.Connections.GroupBy(c => ((RingConnection)c).Ring).Select(g => g.Count())];
        Assert.Equal(Rings, counts.Length);
        Assert.All(counts, c => Assert.InRange(c, Each - 2, Each + 2)); // a ring that ran something at that moment was passed over
        Array.ForEach(clients, c => c.Dispose());
    }
}
