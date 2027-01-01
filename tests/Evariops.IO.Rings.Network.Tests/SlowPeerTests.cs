using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>Clients that are slow, and rings that are never at rest: neither costs a thread, nor keeps a pool from stopping.</summary>
[Collection("Alone")] // they count the threads of the process
public sealed class SlowPeerTests
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);

    /// <summary>The threads that the kernel made for what the rings of a pool asked of it.</summary>
    private static int KernelThreads(RingPool pool)
    {
        string[] names = [.. pool.CodeRings.Select(r => $"iou-wrk-{r.ThreadId}")];
        return Directory.GetDirectories("/proc/self/task").Count(task =>
        {
            try
            {
                return names.Contains(File.ReadAllText(Path.Combine(task, "comm")).Trim());
            }
            catch (IOException)
            {
                return false; // it ended
            }
        });
    }

    private static async Task<(Socket Client, IRingConnection Server)> PairAsync(IRingListener listener, int receives = 0)
    {
        var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        if (receives > 0)
            client.ReceiveBufferSize = receives;
        client.Connect(listener.Address);
        return (client, (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!);
    }

    // Asked for the whole of it, the kernel tried each time that something came, 127 times, then gave it a thread of its own, for as long as the client took
    [UringFact]
    public async Task A_body_that_comes_slowly_takes_no_thread_of_the_kernel()
    {
        const int Clients = 4, Pieces = 300, Piece = 10;
        await using var pool = new RingPool(new RingPoolOptions { Rings = Clients }); // one each: the kernel made none for several of one ring
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        var pairs = new List<(Socket Client, IRingConnection Server)>();
        for (int i = 0; i < Clients; i++)
            pairs.Add(await PairAsync(listener));
        byte[][] bodies = [.. pairs.Select(_ => new byte[Pieces * Piece])];
        Task<int>[] reading = [.. pairs.Select((p, i) => p.Server.ReadIntoAsync(bodies[i]).AsTask())];
        var sent = new byte[Pieces * Piece];
        new Random(1).NextBytes(sent);
        for (int at = 0; at < sent.Length; at += Piece)
        {
            foreach ((Socket client, _) in pairs)
                client.Send(sent, at, Piece, SocketFlags.None);
            Thread.Sleep(1);
            Assert.Equal(0, KernelThreads(pool));
        }

        Assert.All(await Task.WhenAll(reading).WaitAsync(s_guard), n => Assert.Equal(sent.Length, n));
        Assert.All(bodies, b => Assert.Equal(sent, b));
        foreach ((Socket client, IRingConnection server) in pairs)
        {
            client.Dispose();
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }
    }

    /// <summary>A large block that is written while the ring still waits to send a small piece before it: it went to the kernel whole, which gave it a thread after some 3 MB with a client that reads slowly.</summary>
    [UringFact]
    public async Task A_block_that_leaves_slowly_takes_no_thread_of_the_kernel()
    {
        const int Small = 8 * 1024;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool, MaxUnsentSize = 16 * 1024 }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        (Socket client, IRingConnection server) = await PairAsync(listener, receives: 32 * 1024);
        using Socket _ = client;
        var block = new byte[12 << 20];
        new Random(2).NextBytes(block);
        bool isFull = false; // the steps
        var goesOn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var isWritten = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<long> serving = ServeAsync();
        await Task.Delay(50); // its code goes on on the ring, once the client has asked
        client.Send(new byte[1]);
        var buffer = new byte[4096];
        long read = 0;
        async Task<int> ReadAsync()
        {
            int n = await client.ReceiveAsync(buffer).WaitAsync(s_guard);
            read += n;
            return n;
        }

        for (long sent = -1; sent != ((RingConnection)server).BytesSent; await Task.Delay(100)) // until the socket is full, and a flush waits
            sent = ((RingConnection)server).BytesSent;
        Volatile.Write(ref isFull, true);
        while (!goesOn.Task.IsCompleted) // not a byte more than it takes: what the ring has to send still waits for room
        {
            await ReadAsync();
            await Task.Delay(1);
        }

        await isWritten.Task.WaitAsync(s_guard);
        int most = 0;
        while (await ReadAsync() > 0)
        {
            if (read >= 8 << 20)
                continue; // the rest as fast as it comes
            if (read % (8 * 1024) < 4096)
                Thread.Sleep(1);
            if (read % (256 * 1024) < 4096)
                most = Math.Max(most, KernelThreads(pool));
        }

        Assert.Equal(0, most);
        Assert.Equal(await serving.WaitAsync(s_guard), read);

        async Task<long> ServeAsync()
        {
            ReadResult asked = await server.Input.ReadAsync();
            server.Input.AdvanceTo(asked.Buffer.End);
            long smalls = 0;
            for (; !isFull; smalls += Small) // it never leaves the ring, which sends them
            {
                server.Output.Write(new byte[Small]);
                await server.Output.FlushAsync();
            }

            for (int i = 0; i < 3; i++, smalls += Small) // that much may wait, and does: the socket is full
            {
                server.Output.Write(new byte[Small]);
                await server.Output.FlushAsync();
            }

            goesOn.SetResult();
            await Task.Delay(20); // for a file, a database
            ValueTask<FlushResult> writing = server.WriteLentAsync(block);
            isWritten.SetResult();
            await writing;
            await server.DisposeAsync();
            return smalls + block.Length;
        }
    }

    /// <summary>Always there again, until a connection of the ring has ended.</summary>
    private sealed class Again(RingThread ring, RingConnection until) : RingWorkItem
    {
        public override void Execute()
        {
            if (!until.EndedForServer.IsCompleted)
                ring.TryPost(this);
        }
    }

    // A ring told its connections that the pool stops once it had nothing else to do: never, for one that always has
    [UringFact]
    public async Task A_ring_that_is_never_at_rest_tells_its_connections_that_the_pool_stops()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        var connection = (RingConnection)server;
        Assert.True(connection.Ring.TryPost(new Again(connection.Ring, connection)));
        await pool.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(4)); // it gives up after five
        Assert.True(connection.EndedForServer.IsCompleted);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    // The same with clients that go on. The pool went on serving them, and its disposal failed after 5 s, of the application's code
    [UringTheory]
    [InlineData(false)]
    [InlineData(true)] // a piece of code blocks there meanwhile
    public async Task A_pool_stops_however_busy_its_rings_are(bool blocks)
    {
        const int Clients = 128, Window = 4;
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        Task accepting = AcceptAsync();
        var clients = new List<Socket>();
        for (int i = 0; i < Clients; i++)
        {
            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            client.Connect(listener.Address);
            clients.Add(client);
        }

        Thread[] going = [.. clients.Chunk(Clients / 8).Select(c => new Thread(() => Go([.. c])) { IsBackground = true })];
        Array.ForEach(going, t => t.Start());
        await Task.Delay(300);
        if (blocks)
            Assert.True(pool.CodeRings.First().TryPost(new Blocks()));
        await pool.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(4)); // it gives up after five
        Assert.All(going, t => Assert.True(t.Join(s_guard))); // each client has seen the end
        await accepting.WaitAsync(s_guard);

        async Task AcceptAsync()
        {
            while (await listener.AcceptAsync() is { } connection)
                _ = EchoAsync(connection);
        }

        static async Task EchoAsync(IRingConnection connection)
        {
            await using (connection)
            {
                try
                {
                    while (true)
                    {
                        ReadResult read = await connection.Input.ReadAsync();
                        if (read.IsCompleted)
                            return;
                        foreach (ReadOnlyMemory<byte> piece in read.Buffer)
                            connection.Output.Write(piece.Span);
                        connection.Input.AdvanceTo(read.Buffer.End);
                        await connection.Output.FlushAsync();
                    }
                }
                catch (Exception e) when (e is IOException or OperationCanceledException)
                {
                    // the pool stops
                }
            }
        }

        static void Go(List<Socket> mine)
        {
            foreach (Socket client in mine)
            {
                for (int i = 0; i < Window; i++)
                    client.Send(new byte[64]);
            }

            var buffer = new byte[64 * 1024];
            while (mine.Count > 0)
            {
                var ready = new List<Socket>(mine);
                Socket.Select(ready, null, null, 1_000_000);
                foreach (Socket client in ready)
                {
                    try
                    {
                        int n = client.Receive(buffer);
                        if (n > 0)
                        {
                            client.Send(buffer, n, SocketFlags.None);
                            continue;
                        }
                    }
                    catch (SocketException)
                    {
                        // it was cut
                    }

                    mine.Remove(client);
                    client.Dispose();
                }
            }
        }
    }

    /// <summary>A piece of a request that waits, with the ring serving from inside the wait.</summary>
    private sealed class Blocks : RingWorkItem
    {
        public override void Execute() => RingThread.Current!.RunSoon(static (object? _) => Task.Delay(500).Wait(), null, context: null, request: true);
    }

    /// <summary>An item that runs on each turn of its ring, and looks at what a connection sent since the last one.</summary>
    private sealed class EachTurn(RingThread ring, RingConnection connection, bool besideOthers) : RingWorkItem, IRingDeferred
    {
        private long _last;
        public long Most;
        public volatile bool IsOver;

        public override void Execute()
        {
            long sent = connection.BytesSent;
            Most = Math.Max(Most, sent - _last);
            _last = sent;
            if (besideOthers)
                ring.Defer(this); // as if another connection had something to send too: they leave by one call for all
            if (!IsOver)
                ring.Post(this);
        }

        void IRingDeferred.RunDeferred()
        {
        }
    }

    // The client takes as fast as it is given, and its socket is never full: one call sent 16 MiB, and short answers beside sixteen of these waited for up to 176 ms (p99)
    [UringTheory]
    [InlineData("lent", false)]
    [InlineData("lent", true)]
    [InlineData("lent in pieces", false)]
    [InlineData("lent in pieces", true)]
    [InlineData("from a file", false)]
    public async Task A_large_answer_leaves_their_turns_to_the_others(string how, bool besideOthers)
    {
        const int Share = 64 * 1024, Most = 2 * Share + Block.Large, Length = 24 << 20, Each = 20_000;
        int share = RingOutput.Share;
        string path = Path.Combine(AppContext.BaseDirectory, "turns-" + Guid.NewGuid().ToString("N"));
        var content = new byte[Length];
        new Random(5).NextBytes(content);
        await File.WriteAllBytesAsync(path, content);
        try
        {
            RingOutput.Share = Share;
            await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
            await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
            (Socket client, IRingConnection server) = await PairAsync(listener);
            using Socket _ = client;
            using RingFile file = RingFile.Open(path, buffered: true, pool: pool);
            Task<byte[]> reading = Task.Run(() =>
            {
                var got = new byte[Length];
                for (int at = 0, n; at < Length && (n = client.Receive(got.AsSpan(at))) > 0;)
                    at += n;
                return got;
            });
            var turns = new EachTurn(((RingConnection)server).Ring, (RingConnection)server, besideOthers);
            await pool.Run(async () =>
            {
                RingThread.Current!.Post(turns);
                switch (how)
                {
                    case "lent":
                        await server.WriteLentAsync(content);
                        break;
                    case "lent in pieces":
                        for (int at = 0; at < Length; at += 500 * Each)
                            await server.WriteLentAsync([.. Enumerable.Range(0, 500).Select(i => at + i * Each).Where(i => i < Length).Select(i => (ReadOnlyMemory<byte>)content.AsMemory(i, Math.Min(Each, Length - i)))]);
                        break;
                    default:
                        using (var source = new RingFileSource(file))
                        {
                            for (int at = 0; at < Length;)
                            {
                                at += await source.WriteAsync(server, at, Length - at);
                                await server.Output.FlushAsync();
                            }
                        }

                        break;
                }
            }).WaitAsync(s_guard);
            byte[] got = await reading.WaitAsync(s_guard);
            turns.IsOver = true;
            Assert.True(content.AsSpan().SequenceEqual(got));
            Assert.InRange(turns.Most, 1, 3 * Most); // one as its code flushes, one at the end of the batch, one as the kernel answers
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }
        finally
        {
            RingOutput.Share = share;
            File.Delete(path);
        }
    }
}
