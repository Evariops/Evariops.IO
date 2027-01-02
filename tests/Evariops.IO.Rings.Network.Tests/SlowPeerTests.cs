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

    /// <summary>An item that runs on each turn of its ring, and looks at what each connection sent since the last one.</summary>
    private sealed class EachTurn(RingThread ring, bool besideShort, params RingConnection[] connections) : RingWorkItem
    {
        private readonly long[] _last = new long[connections.Length];
        public long Most;    // by one connection, in a turn
        public long All;     // by all of them
        public volatile bool IsOver;

        /// <summary>On the ring, before what it looks at begins.</summary>
        public void Begin()
        {
            if (besideShort)
                ring.SendsShort();
            ring.Post(this);
        }

        public override void Execute()
        {
            long all = 0;
            for (int i = 0; i < connections.Length; i++)
            {
                long sent = connections[i].BytesSent - _last[i];
                _last[i] += sent;
                Most = Math.Max(Most, sent);
                all += sent;
            }

            All = Math.Max(All, all);
            if (besideShort)
                ring.SendsShort(); // as if another connection had a short answer in each turn
            if (!IsOver)
                ring.Post(this);
        }
    }

    private const int NotLong = 17 * 1024; // what is left of an answer, and leaves at once

    /// <summary>
    /// What a connection sends in a turn of its ring, at most. Its last two shares leave as one. Beside short answers they are halves, one a turn. Alone, it may send as its socket takes bytes again, as its code then writes the next
    /// answer, and once more in its turn.
    /// </summary>
    private static int MostOfTurn(int share, bool besideShort) => besideShort ? share + Block.Large + NotLong : 3 * ((2 * share) + Block.Large);

    // The client takes as fast as it is given, and its socket is never full: one call sent 16 MiB, and short answers beside sixteen of these waited for up to 176 ms (p99)
    [UringTheory]
    [InlineData("lent", false)]
    [InlineData("lent", true)]
    [InlineData("lent in pieces", false)]
    [InlineData("lent in pieces", true)]
    [InlineData("from a file", false)]
    [InlineData("from a file", true)]
    public async Task A_large_answer_leaves_their_turns_to_the_others(string how, bool besideShort)
    {
        const int Share = 64 * 1024, Length = 24 << 20, Each = 20_000;
        int share = RingThread.Share;
        string path = Path.Combine(AppContext.BaseDirectory, "turns-" + Guid.NewGuid().ToString("N"));
        var content = new byte[Length];
        new Random(5).NextBytes(content);
        await File.WriteAllBytesAsync(path, content);
        try
        {
            RingThread.Share = Share;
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
            var turns = new EachTurn(((RingConnection)server).Ring, besideShort, (RingConnection)server);
            await pool.Run(async () =>
            {
                turns.Begin();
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
            Assert.InRange(turns.Most, 1, MostOfTurn(Share, besideShort));
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }
        finally
        {
            RingThread.Share = share;
            File.Delete(path);
        }
    }

    /// <summary>What a test does in the place of a long answer: it was the first to ask.</summary>
    private sealed class BeforeTheLong(Action looks) : IRingLong
    {
        public long SendShare(int share)
        {
            looks();
            return 0;
        }
    }

    private sealed class AtTheEndOfTheBatch(Action looks) : IRingDeferred
    {
        public void RunDeferred() => looks();
    }

    // The long ones left from the middle of the batch: short answers that were ready waited behind all of them, 1 ms beside 8 downloads of 1 MiB
    [UringTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Short_answers_leave_before_the_long_ones_of_their_batch(bool isCopied)
    {
        const int Long = 300_000, Short = 100;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        (Socket longClient, IRingConnection longServer) = await PairAsync(listener);
        (Socket shortClient, IRingConnection shortServer) = await PairAsync(listener);
        using Socket _ = longClient, __ = shortClient;
        var content = new byte[Long];
        new Random(6).NextBytes(content);
        long atTheEnd = -1, before = -1;
        int came = -1;
        Task answering = pool.Run(async () =>
        {
            RingThread ring = RingThread.Current!;
            ring.SendsShort(); // it does, lately
            ring.DeferLong(new BeforeTheLong(() =>
            {
                before = ((RingConnection)longServer).BytesSent;
                for (long end = Environment.TickCount64 + 5000; shortClient.Available < Short && Environment.TickCount64 < end;)
                    Thread.Sleep(1); // the ring does nothing else meanwhile
                came = shortClient.Available;
            }));
            Task writing;
            if (isCopied)
            {
                content.CopyTo(longServer.Output.GetSpan(Long)); // in one piece: it does not leave while it is written
                longServer.Output.Advance(Long);
                writing = longServer.Output.FlushAsync().AsTask();
            }
            else
            {
                writing = longServer.WriteLentAsync(content).AsTask();
            }

            ring.Defer(new AtTheEndOfTheBatch(() => atTheEnd = ((RingConnection)longServer).BytesSent));
            shortServer.Output.Write(new byte[Short]);
            await shortServer.Output.FlushAsync();
            await writing;
        });
        var got = new byte[Long];
        for (int at = 0; at < Long;)
            at += await longClient.ReceiveAsync(got.AsMemory(at)).AsTask().WaitAsync(s_guard);
        await answering.WaitAsync(s_guard);
        Assert.Equal(0, atTheEnd);
        Assert.Equal(0, before);
        Assert.Equal(Short, came);
        Assert.Equal(content, got);
        await longServer.DisposeAsync().AsTask().WaitAsync(s_guard);
        await shortServer.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    // They wait for nobody where nothing short leaves: in turns there, answers of 16 to 64 KiB lost about a tenth of their throughput, and nobody gained
    [UringFact]
    public async Task Long_answers_leave_at_once_where_none_is_short()
    {
        const int Long = 300_000;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        var content = new byte[Long];
        new Random(10).NextBytes(content);
        Task<bool> reading = TakesAsync(client, content);
        long left = -1;
        await pool.Run(async () =>
        {
            ValueTask<FlushResult> writing = server.WriteLentAsync(content);
            left = ((RingConnection)server).BytesSent;
            await writing;
        }).WaitAsync(s_guard);
        Assert.True(await reading.WaitAsync(s_guard));
        Assert.Equal(Long, left);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>A client that takes all it is given, on a thread of its own: whether it is what it should be.</summary>
    private static Task<bool> TakesAsync(Socket client, byte[] content) => Task.Factory.StartNew(() =>
    {
        var got = new byte[content.Length];
        for (int at = 0, n; at < got.Length && (n = client.Receive(got.AsSpan(at))) > 0;)
            at += n;
        return content.AsSpan().SequenceEqual(got);
    }, TaskCreationOptions.LongRunning);

    [UringTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Long_answers_take_turns(bool besideShort)
    {
        const int Share = 64 * 1024, Length = 8 << 20, Clients = 5;
        int share = RingThread.Share;
        try
        {
            RingThread.Share = Share;
            await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
            await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
            var pairs = new List<(Socket Client, IRingConnection Server)>();
            for (int i = 0; i < Clients; i++)
                pairs.Add(await PairAsync(listener));
            var content = new byte[Length];
            new Random(7).NextBytes(content);
            Task<bool>[] reading = [.. pairs.Select(p => TakesAsync(p.Client, content))];
            var turns = new EachTurn(((RingConnection)pairs[0].Server).Ring, besideShort, [.. pairs.Select(p => (RingConnection)p.Server)]);
            await pool.Run(async () =>
            {
                turns.Begin();
                await Task.WhenAll(pairs.Select(p => p.Server.WriteLentAsync(content).AsTask()));
            }).WaitAsync(s_guard);
            Assert.All(await Task.WhenAll(reading).WaitAsync(s_guard), Assert.True);
            turns.IsOver = true;
            Assert.InRange(turns.Most, 1, MostOfTurn(Share, besideShort));
            if (besideShort)
                Assert.InRange(turns.All, 1, (Share / 2) + MostOfTurn(Share, besideShort) + (Clients * NotLong)); // one of them in each turn, or more where their sockets take less than half a share together
            foreach ((Socket client, IRingConnection server) in pairs)
            {
                client.Dispose();
                await server.DisposeAsync().AsTask().WaitAsync(s_guard);
            }
        }
        finally
        {
            RingThread.Share = share;
        }
    }

    /// <summary>A piece of a request, which the ring serves the others from inside of if it blocks.</summary>
    private sealed class PieceOfRequest(Action code) : RingWorkItem
    {
        public override void Execute() => RingThread.Current!.RunSoon(static (object? s) => ((Action)s!)(), code, context: null, request: true);
    }

    // It waits for its turn on a ring that its own code holds
    [UringFact]
    public async Task Code_that_blocks_until_its_long_answer_has_left_gets_there()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        var content = new byte[3 << 20];
        new Random(8).NextBytes(content);
        Task<bool> reading = TakesAsync(client, content);
        var isWritten = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.True(((RingConnection)server).Ring.TryPost(new PieceOfRequest(() =>
        {
#pragma warning disable EVA1001 // what this test is about
            bool isOver = server.WriteLentAsync(content).AsTask().Wait(s_guard);
#pragma warning restore EVA1001
            isWritten.SetResult(isOver);
        })));
        Assert.True(await reading.WaitAsync(s_guard));
        Assert.True(await isWritten.Task.WaitAsync(s_guard));
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    // What waits for its turn is memory: an answer that its code writes without a stop would be there whole
    [UringFact]
    public async Task An_answer_leaves_while_its_code_writes_it()
    {
        const int Piece = 16 * 1024, Pieces = 64;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        var content = new byte[Piece * Pieces];
        new Random(9).NextBytes(content);
        Task<bool> reading = TakesAsync(client, content);
        long left = 0;
        await pool.Run(async () =>
        {
            RingThread.Current!.SendsShort();
            for (int i = 0; i < Pieces; i++)
            {
                content.AsSpan(i * Piece, Piece).CopyTo(server.Output.GetSpan(Piece));
                server.Output.Advance(Piece);
            }

            left = ((RingConnection)server).BytesSent;
            await server.Output.FlushAsync();
        }).WaitAsync(s_guard);
        Assert.True(await reading.WaitAsync(s_guard));
        Assert.True(left >= 512 * 1024, $"{left:N0} bytes left before the flush"); // and not only what a ring sends at once in a turn: a quarter of its share
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>Those before it: each takes the whole of a turn, and a millisecond.</summary>
    private sealed class TakesATurn : IRingLong
    {
        public int Left;

        public long SendShare(int share)
        {
            Thread.Sleep(1);
            Interlocked.Decrement(ref Left);
            return share;
        }
    }

    // Its place among the long ones was still there once its code had sent the rest by itself: the connection went to live on another ring, and the one it had left then sent for it, from a thread that was not its own
    [UringFact]
    public async Task A_connection_does_not_leave_a_ring_where_its_turn_is_still_to_come()
    {
        const int Small = 20_000, Step = 16 * 1024;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket closes = client;
        var connection = (RingConnection)server;
        RingThread home = connection.Ring, other = pool.CodeRings.First(r => r != home);
        var content = new byte[1 << 20];
        new Random(11).NextBytes(content);
        var before = new TakesATurn { Left = 300 };
        var written = new TaskCompletionSource<(bool Waited, int Length, long Sent)>(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.True(home.TryPost(new PieceOfRequest(() =>
        {
            home.SendsShort();
            bool isFull = home.MaySendAtOnce(RingThread.Share / 4) && !home.MaySendAtOnce(1);
            for (int i = before.Left; i > 0; i--)
                home.DeferLong(before);
            content.AsSpan(0, Small).CopyTo(server.Output.GetSpan(Small));
            server.Output.Advance(Small);
            bool waited = server.Output.FlushAsync().IsCompleted && isFull && connection.BytesSent == 0;
            int length = Small;
            for (; connection.BytesSent == 0 && length + Step <= content.Length; length += Step) // so much is written that it leaves from here, with what waited
            {
                content.AsSpan(length, Step).CopyTo(server.Output.GetSpan(Step));
                server.Output.Advance(Step);
                _ = server.Output.GetSpan(Step);
            }

            _ = server.Output.FlushAsync(); // nothing is left
            written.SetResult((waited, length, connection.BytesSent));
        })));
        (bool waited, int length, long sent) = await written.Task.WaitAsync(s_guard);
        Assert.True(waited);
        Assert.Equal(length, sent);
        Assert.True(await TakesAsync(client, content[..length]).WaitAsync(s_guard));
        int asked = 0;
        for (; Volatile.Read(ref before.Left) > 1; asked++)
        {
            connection.MoveTo(other);
            await Task.Delay(1);
            RingThread now = connection.Ring;
            if (Volatile.Read(ref before.Left) > 0) // read after that: its place was still there
                Assert.Same(home, now);
        }

        Assert.NotEqual(0, asked);
        for (long end = Environment.TickCount64 + (long)s_guard.TotalMilliseconds; connection.Ring != other && Environment.TickCount64 < end; await Task.Delay(5))
            connection.MoveTo(other);
        Assert.Same(other, connection.Ring);
        Task<bool> reading = TakesAsync(client, content);
        await server.WriteLentAsync(content);
        Assert.True(await reading.WaitAsync(s_guard));
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }
}
