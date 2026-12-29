using System.Collections.Concurrent;
using System.Diagnostics.Tracing;
using System.Net;
using System.Net.Sockets;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Http;
using static Evariops.IO.Rings.Kestrel.Tests.Served;
using static Evariops.IO.Rings.Kestrel.Tests.Wire;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>
/// A ring whose receive buffers are all being read: its connections go on with memory of their own. By themselves: they look at
/// the memory of the process.
/// </summary>
[Collection("Alone")]
public class ShortageTests
{
    /// <summary>A ring of few and small buffers, one connection whose bytes nobody reads and that holds them all, and the others.</summary>
    private sealed class Shortage : IAsyncDisposable
    {
        private readonly RingPool _pool = new(new RingPoolOptions { Rings = 1 });
        private readonly List<IAsyncDisposable> _servers = [];
        private readonly List<Socket> _clients = [];
        private readonly List<IConnectionListener> _listeners = [];
        private ConnectionContext _greedy = null!;
        private Task _sending = null!;

        public static async Task<Shortage> Make(long maxReadBufferSize = 1 << 20)
        {
            var made = new Shortage();
            made._pool.CodeRing(0).ReceiveBufferSize = 4096; // 1 MiB in all
            made._listeners.Add(await ConnectionTests.Pair.Listen(made._pool, o => o.MaxReadBufferSize = 16 << 20));
            (Socket client, made._greedy) = await made.Connect();
            made._listeners.Add(await ConnectionTests.Pair.Listen(made._pool, o => o.MaxReadBufferSize = maxReadBufferSize));
            made._sending = Task.Run(async () =>
            {
                try
                {
                    await client.Write(new byte[8 << 20]);
                }
                catch (Exception e) when (e is SocketException or ObjectDisposedException)
                {
                    // nobody read it: the connection was cut at the end
                }
            });
            await Until(() => Received(made._greedy) > 2 << 20, "The buffers are not all taken.");
            return made;
        }

        public async Task<(Socket Client, ConnectionContext Server)> Connect()
        {
            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            _clients.Add(client);
            await client.ConnectAsync(_listeners[^1].EndPoint);
            ConnectionContext server = (await _listeners[^1].AcceptAsync().AsTask().WaitAsync(Guard))!;
            _servers.Add(server);
            await Task.Yield(); // an accept goes on on its ring, and the tests wait in loops for what that ring receives
            return (client, server);
        }

        /// <summary>The ring has buffers to lend again.</summary>
        public async Task Ends()
        {
            await _greedy.Transport.Input.CompleteAsync();
            await _sending.WaitAsync(Guard);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (Socket client in _clients)
                client.Dispose();
            foreach (IAsyncDisposable server in _servers)
                await server.DisposeAsync().AsTask().WaitAsync(Guard);
            foreach (IConnectionListener listener in _listeners)
                await listener.DisposeAsync().AsTask().WaitAsync(Guard);
            await _pool.DisposeAsync().AsTask().WaitAsync(Guard);
        }
    }

    private static long Received(ConnectionContext server) => server.Features.Get<IRingConnectionFeature>()!.BytesReceived;

    // Each byte that comes by itself took a block of 64 KiB, and the limit of a connection counts bytes: a peer that sends them
    // one by one to a reader that does not follow made the server hold 64 GiB with the megabyte it may have received ahead
    [RingsFact]
    public async Task A_peer_that_sends_byte_after_byte_makes_the_server_hold_little()
    {
        await using Shortage shortage = await Shortage.Make();
        (Socket client, ConnectionContext server) = await shortage.Connect();
        byte[] sent = Bytes(3000);
        long before = GC.GetTotalMemory(forceFullCollection: true);
        for (int i = 0; i < sent.Length; i++)
        {
            client.Send(sent.AsSpan(i, 1));
            Assert.True(SpinWait.SpinUntil(() => Received(server) > i, Guard), "The server receives no more.");
        }

        long held = GC.GetTotalMemory(forceFullCollection: true) - before;
        Assert.InRange(held, long.MinValue, 8 << 20); // 194 MiB before

        var got = new List<byte>();
        while (got.Count < sent.Length)
        {
            var read = await server.Transport.Input.ReadAsync().AsTask().WaitAsync(Guard);
            foreach (ReadOnlyMemory<byte> piece in read.Buffer)
                got.AddRange(piece.Span);
            server.Transport.Input.AdvanceTo(read.Buffer.End);
        }

        Same(sent, [.. got]);
    }

    // Read as it comes, by a reader that wants the whole: what it keeps is in memory of its size, and nothing is lost on the way
    // from one block to the next
    [RingsFact]
    public async Task A_message_that_comes_in_pieces_is_whole_whatever_the_reader_keeps()
    {
        await using Shortage shortage = await Shortage.Make();
        (Socket client, ConnectionContext server) = await shortage.Connect();
        byte[] sent = Bytes(600_000);
        var random = new Random(5);
        Task sending = Task.Run(async () =>
        {
            for (int at = 0; at < sent.Length;)
            {
                int n = Math.Min(random.Next(4) == 0 ? random.Next(1, 90_000) : random.Next(1, 200), sent.Length - at);
                await client.Write(sent.AsMemory(at, n));
                at += n;
                if (random.Next(3) == 0)
                    await Task.Delay(1);
                if (at > sent.Length / 2 && at - n <= sent.Length / 2)
                    await shortage.Ends(); // the rest comes through the ring's buffers again
            }
        });
        var choice = new Random(6);
        var got = new List<byte>();
        while (got.Count < sent.Length)
        {
            var read = await server.Transport.Input.ReadAsync().AsTask().WaitAsync(Guard);
            int consumed = choice.Next(3) == 0 ? (int)choice.NextInt64(read.Buffer.Length + 1) : 0;
            if (got.Count + read.Buffer.Length == sent.Length)
                consumed = (int)read.Buffer.Length;
            foreach (ReadOnlyMemory<byte> piece in read.Buffer.Slice(0, consumed))
                got.AddRange(piece.Span);
            server.Transport.Input.AdvanceTo(read.Buffer.GetPosition(consumed), read.Buffer.End);
        }

        await sending;
        Same(sent, [.. got]);
    }

    // A connection that waits for its next request took its 64 KiB before a byte came, and kept them once the shortage was over
    [RingsFact]
    public async Task Connections_that_wait_hold_no_memory()
    {
        await using Shortage shortage = await Shortage.Make();
        long before = GC.GetTotalMemory(forceFullCollection: true);
        var waiting = new List<(Socket Client, ConnectionContext Server)>();
        for (int i = 0; i < 300; i++)
            waiting.Add(await shortage.Connect());

        for (int round = 0; round < 2; round++) // before their first bytes, then after
        {
            long held = GC.GetTotalMemory(forceFullCollection: true) - before;
            Assert.InRange(held, long.MinValue, 8 << 20); // 23 MiB before
            foreach ((Socket client, ConnectionContext server) in waiting)
            {
                client.Send([(byte)round]);
                var read = await server.Transport.Input.ReadAsync().AsTask().WaitAsync(Guard);
                Assert.Equal(round, read.Buffer.FirstSpan[0]);
                server.Transport.Input.AdvanceTo(read.Buffer.End);
            }
        }
    }

    // What waits for a reader that does not follow costs an object for each piece, on top of its bytes: a piece counts for 256
    // bytes at least, whichever memory it is in
    [RingsTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Small_pieces_reach_the_limit_of_a_connection_before_their_bytes_do(bool shortage)
    {
        await using Shortage ring = await Shortage.Make(maxReadBufferSize: 64 << 10);
        if (!shortage)
            await ring.Ends();
        (Socket client, ConnectionContext server) = await ring.Connect();
        byte[] sent = Bytes(5000);
        int at = 0;
        while (at < sent.Length)
        {
            client.Send(sent.AsSpan(at++, 1));
            long start = Environment.TickCount64;
            while (Received(server) < at && Environment.TickCount64 - start < 300)
                Thread.Yield();
            if (Received(server) < at)
                break;
        }

        Assert.InRange(at, 250, 600);
        await client.Write(sent.AsMemory(at));
        var got = new List<byte>();
        while (got.Count < sent.Length)
        {
            var read = await server.Transport.Input.ReadAsync().AsTask().WaitAsync(Guard);
            foreach (ReadOnlyMemory<byte> piece in read.Buffer)
                got.AddRange(piece.Span);
            server.Transport.Input.AdvanceTo(read.Buffer.End);
        }

        Same(sent, [.. got]);
    }

    private sealed class RefusalListener : EventListener
    {
        public readonly ConcurrentQueue<(int Pool, int Ring, string Reason)> Refusals = new();

        protected override void OnEventSourceCreated(EventSource eventSource)
        {
            if (eventSource.Name == "Evariops-IO-Rings")
                EnableEvents(eventSource, EventLevel.Warning);
        }

        protected override void OnEventWritten(EventWrittenEventArgs eventData)
        {
            if (eventData.EventName == "ReceiveBuffersRefused")
                Refusals.Enqueue(((int)eventData.Payload![0]!, (int)eventData.Payload[1]!, (string)eventData.Payload[2]!));
        }
    }

    // The kernel wants these buffers on one of its pages. Where they are larger than 4 KiB it refused most of them, without a word, and was
    // asked again for each connection
    [RingsFact]
    public async Task A_ring_whose_receive_buffers_are_refused_says_so_once_and_serves()
    {
        using var listener = new RefusalListener();
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        nint taken = RawMemory.AlignedAlloc((nuint)Environment.SystemPageSize, (nuint)Environment.SystemPageSize);
        Assert.True(await pool.Run(() => ValueTask.FromResult(RingThread.Current!.Uring!.RegisterReceiveBuffers(taken, 256, incremental: false)))); // their number is taken
        await using (Served server = await Start(context => context.Response.WriteAsync("ok"), pool: pool))
        {
            for (int i = 0; i < 3; i++)
            {
                using Socket client = await server.Connect();
                for (int request = 0; request < 3; request++)
                {
                    await client.Get();
                    Assert.Equal("ok", System.Text.Encoding.ASCII.GetString((await client.Answer()).Body));
                }
            }

            Assert.Null(pool.CodeRing(0).ReceiveBuffers);
        }

        Assert.Equal((pool.Id, 1), Assert.Single(listener.Refusals, r => r.Pool == pool.Id) is var said ? (said.Pool, said.Ring) : default);
        RawMemory.AlignedFree(taken);
    }
}
