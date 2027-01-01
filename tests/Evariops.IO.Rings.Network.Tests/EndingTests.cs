using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>How a connection ends: its client gets the whole of the answer whatever it still sends, one that is lost is found, and neither keeps anything.</summary>
[Collection("Alone")] // the kernel answers what a test says to everybody, and some count what the whole process has
public sealed class EndingTests : IAsyncLifetime
{
    private const int EPIPE = 32, ETIMEDOUT = 110, EHOSTUNREACH = 113;
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);

    private readonly RingPool _pool = new(new RingPoolOptions { Rings = 2 });
    private readonly int _most = Lingering.Most;

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        RaceWindow.AnswerHook = null;
        RaceWindow.CallHook = null;
        Lingering.Most = _most;
        await _pool.DisposeAsync();
    }

    private IRingListener Listen(Action<RingTransportOptions>? configure = null)
    {
        var options = new RingTransportOptions { Pool = _pool };
        configure?.Invoke(options);
        return new RingTransport(options).Listen(new IPEndPoint(IPAddress.Loopback, 0));
    }

    private static async Task<(Socket Client, RingConnection Server)> PairAsync(IRingListener listener, int receives = 0)
    {
        var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        if (receives > 0)
            client.ReceiveBufferSize = receives;
        await client.ConnectAsync(listener.Address);
        return (client, (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!);
    }

    private static async Task Until(Func<bool> condition, Func<string> otherwise)
    {
        for (long end = Environment.TickCount64 + (long)s_guard.TotalMilliseconds; !condition(); await Task.Delay(10))
            Assert.True(Environment.TickCount64 < end, otherwise());
    }

    private int Sockets => _pool.CodeRings.Sum(r => r.StreamCount);

    // ---- A client that still sends ------------------------------------------------------------------------------

    // The kernel resets a connection that is shut both ways as soon as a byte comes: of 400 clients that sent 4 KiB more a millisecond after their request, 400 lost the end of an answer of 1 MiB
    [UringTheory]
    [InlineData("once")]
    [InlineData("on and on")]
    [InlineData("to who ended its side")]
    [InlineData("to who reads no more")] // and has stopped receiving
    [InlineData("to who reads into its memory")]
    public async Task A_client_that_still_sends_gets_the_whole_answer(string how)
    {
        const int Clients = 40, Answer = 1 << 20;
        await using IRingListener listener = Listen();
        var answer = new byte[Answer];
        new Random(1).NextBytes(answer);
        var pairs = new List<(Socket, RingConnection)>();
        for (int i = 0; i < Clients; i++)
            pairs.Add(await PairAsync(listener, receives: 64 * 1024));
        await Task.WhenAll(pairs.Select(pair => Task.Run(async () =>
        {
            (Socket client, RingConnection server) = pair;
            using Socket __ = client;
            Task serving = ServeAsync(server);
            await client.SendAsync(new byte[16]);
            using var over = new CancellationTokenSource();
            Task sending = Task.Run(async () =>
            {
                var more = new byte[4096];
                int most = how == "on and on" ? 200 : how == "to who reads no more" ? 400 : 2;
                for (int i = 0; i < most && !over.IsCancellationRequested; i++)
                {
                    await client.SendAsync(more, over.Token);
                    await Task.Delay(1);
                }
            });
            var got = new byte[Answer];
            for (int at = 0; at < got.Length;)
            {
                int n = await client.ReceiveAsync(got.AsMemory(at, Math.Min(20_000, got.Length - at))).AsTask().WaitAsync(s_guard); // slowly: most of it is still on the other side when the connection is over there
                Assert.NotEqual(0, n);
                at += n;
                if (at % 8 == 0)
                    await Task.Yield();
            }

            Assert.Equal(answer, got);
            await over.CancelAsync();
            await sending.ContinueWith(_ => { }, TaskScheduler.Default);
            await serving.WaitAsync(s_guard); // the server did not wait for its client
        })));
        await Until(() => Sockets <= 1, () => $"{Sockets} sockets are left on the rings"); // the listener's

        async Task ServeAsync(RingConnection server)
        {
            ReadResult asked = await server.Input.ReadAtLeastAsync(16);
            server.Input.AdvanceTo(asked.Buffer.GetPosition(16));
            Task reading = how == "to who reads into its memory" ? server.ReadIntoAsync(new byte[1 << 20]).AsTask() : Task.CompletedTask;
            if (how == "to who reads no more")
                await Task.Delay(300); // what comes is more than a connection receives for nobody
            await server.WriteLentAsync(answer);
            if (how == "to who ended its side")
            {
                server.EndSending();
                await Task.Delay(5);
            }

            await server.DisposeAsync();
            await reading.ContinueWith(_ => { }, TaskScheduler.Default);
        }
    }

    /// <summary>The server is done with its client at once, whatever that one does, and its socket stays no longer than it takes.</summary>
    [UringTheory]
    [InlineData("nothing")]
    [InlineData("sends for ever")]
    [InlineData("closes")]
    [InlineData("resets")]
    public async Task A_socket_stays_no_longer_than_its_client_needs(string then)
    {
        await using IRingListener listener = Listen();
        (Socket client, RingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await Until(() => Sockets == 2, () => $"{Sockets} sockets, for a listener and a connection");
        int before = Sockets;
        server.Output.Write(new byte[1000]);
        await server.Output.FlushAsync();
        long start = Stopwatch.GetTimestamp();
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        Assert.True(Stopwatch.GetElapsedTime(start) < TimeSpan.FromMilliseconds(500), "The server waited for its client");
        Assert.Equal(1000, await client.ReceiveAsync(new byte[2000]));
        Assert.Equal(0, await client.ReceiveAsync(new byte[2000]).WaitAsync(s_guard)); // it is told the end
        Assert.Equal(before, Sockets);
        switch (then)
        {
            case "closes":
                client.Close();
                break;
            case "resets":
                client.Close(0);
                break;
            case "sends for ever":
                await Assert.ThrowsAnyAsync<SocketException>(() => Task.Run(() =>
                {
                    while (true)
                        client.Send(new byte[100_000]);
                }).WaitAsync(s_guard));
                break;
        }

        await Until(() => Sockets == before - 1, () => "The socket stays");
        double took = Stopwatch.GetElapsedTime(start).TotalSeconds;
        Assert.InRange(took, 0, then is "closes" or "resets" ? 1 : 5);
    }

    [UringFact]
    public async Task Past_so_many_sockets_a_connection_is_closed_as_it_ends()
    {
        Lingering.Most = 0;
        await using IRingListener listener = Listen();
        (Socket client, RingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await Until(() => Sockets == 2, () => $"{Sockets} sockets, for a listener and a connection");
        int before = Sockets;
        server.Output.Write(new byte[1000]);
        await server.Output.FlushAsync();
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        await Until(() => Sockets == before - 1, () => "The socket stays");
        Assert.Equal(1000, await client.ReceiveAsync(new byte[2000]));
    }

    [UringFact]
    public async Task A_pool_that_stops_keeps_no_socket_for_a_client()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using IRingListener listener = Listen(o => o.Pool = pool);
        (Socket client, RingConnection server) = await PairAsync(listener, receives: 4096);
        using Socket _ = client;
        await server.WriteLentAsync(new byte[1 << 20]);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        long start = Stopwatch.GetTimestamp();
        await pool.DisposeAsync().AsTask().WaitAsync(s_guard);
        Assert.True(Stopwatch.GetElapsedTime(start) < TimeSpan.FromMilliseconds(900));
    }

    // All of it was with the kernel, and a client that took it slowly lost the end once CloseTimeout had passed
    [UringFact]
    public async Task A_client_that_is_slow_has_all_the_time_that_it_needs()
    {
        const int Answer = 3 << 20, Each = 150_000;
        await using IRingListener listener = Listen(options => options.CloseTimeout = TimeSpan.FromSeconds(1));
        (Socket client, RingConnection server) = await PairAsync(listener, receives: 64 * 1024);
        using Socket _ = client;
        var answer = new byte[Answer];
        new Random(4).NextBytes(answer);
        Task serving = Task.Run(async () =>
        {
            await server.WriteLentAsync(answer);
            await server.DisposeAsync();
        });
        var got = new byte[Answer];
        for (int at = 0; at < Answer;)
        {
            client.Send(new byte[10]); // and it still sends: closed meanwhile, the kernel would reset it
            for (int end = Math.Min(Answer, at + Each); at < end;)
            {
                int n = await client.ReceiveAsync(got.AsMemory(at, end - at)).AsTask().WaitAsync(s_guard);
                Assert.NotEqual(0, n);
                at += n;
            }

            await Task.Delay(200);
        }

        Assert.Equal(answer, got);
        await serving.WaitAsync(s_guard);
        client.Dispose();
        await Until(() => Sockets <= 1, () => $"{Sockets} sockets are left on the rings");
    }

    /// <summary>A file of another machine that answers no more: the numbers of the errors are those of a peer that is lost. The client is there, and has not all of its answer: it must see that.</summary>
    [UringTheory]
    [InlineData(ETIMEDOUT)]
    [InlineData(EHOSTUNREACH)]
    [InlineData(5)] // EIO
    public async Task A_file_that_fails_is_not_taken_for_a_client_that_is_lost(int error)
    {
        string path = Path.Combine(AppContext.BaseDirectory, "remote-" + Guid.NewGuid().ToString("N"));
        await File.WriteAllBytesAsync(path, new byte[300_000]);
        try
        {
            await using IRingListener listener = Listen();
            (Socket client, RingConnection server) = await PairAsync(listener);
            using Socket _ = client;
            using RingFile file = RingFile.Open(path, buffered: true, pool: _pool);
            RingThread ring = server.Ring;
            long[] before = [.. ring.ConnectionsEnded];
            RaceWindow.CallHook = () => error;
            using (var source = new RingFileSource(file))
            {
                Assert.True(await source.WriteAsync(server, 0, 300_000) > 0);
                await server.Output.FlushAsync().AsTask().WaitAsync(s_guard);
            }

            SocketException seen = await Assert.ThrowsAsync<SocketException>(async () => Assert.NotEqual(0, await client.ReceiveAsync(new byte[1]).WaitAsync(s_guard)));
            Assert.Equal(SocketError.ConnectionReset, seen.SocketErrorCode);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
            await Until(() => ring.ConnectionsEnded.Sum() > before.Sum(), () => "Its end is not counted");
            Assert.Equal(before[2] + 1, ring.ConnectionsEnded[2]); // cut
        }
        finally
        {
            RaceWindow.CallHook = null;
            File.Delete(path);
        }
    }

    /// <summary>What tells of the end is made for the first who asks: one who asks just as the connection ends, whom nobody has seen then, is told all the same.</summary>
    [UringTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Whoever_asks_whether_it_is_over_as_it_ends_is_told(bool whetherItIsClosed)
    {
        await using IRingListener listener = Listen();
        (Socket client, RingConnection server) = await PairAsync(listener);
        int asked = 0;
        RaceWindow.Hook = site =>
        {
            if (site != RaceWindow.EndAsked || Interlocked.Exchange(ref asked, 1) != 0)
                return;
            client.Dispose();
            Task ending = server.DisposeAsync().AsTask();
            Assert.True(SpinWait.SpinUntil(() => ending.IsCompleted, s_guard));
        };
        try
        {
            await Task.Run(() =>
            {
                if (!whetherItIsClosed)
                    return server.Ended;
                var told = new TaskCompletionSource();
                server.Closed.Register(told.SetResult);
                return told.Task;
            }).WaitAsync(s_guard);
            Assert.Equal(1, asked);
            Assert.True(server.Closed.IsCancellationRequested);
            Assert.True(server.Ended.IsCompleted);
        }
        finally
        {
            RaceWindow.Hook = null;
        }
    }

    // ---- A client that is lost ------------------------------------------------------------------------------------

    private static int Option(RingConnection connection, int level, int name)
    {
        using var socket = new Socket(new SafeSocketHandle(connection.Duplicate(), ownsHandle: true));
        var value = new byte[4];
        Assert.Equal(4, socket.GetRawSocketOption(level, name, value));
        return BitConverter.ToInt32(value);
    }

    /// <summary>The connections that are accepted are born with it: the kernel asks a client that says nothing, and does not send the same again and again for a quarter of an hour.</summary>
    [UringTheory]
    [InlineData(null, 1, 60, 20, 3, 10_000)] // as it comes
    [InlineData(6.0, 1, 6, 2, 3, 1_000)]
    [InlineData(0.01, 1, 1, 1, 3, 1_000)]
    [InlineData(1e6, 1, 32_767, 10_922, 3, 120_000)]
    [InlineData(0.0, 0, 7200, 75, 9, 120_000)] // none: as the system has them
    public async Task A_connection_is_asked_whether_its_client_is_there(double? seconds, int keepAlive, int idle, int every, int times, int longest)
    {
        await using IRingListener listener = Listen(o => o.KeepAlive = seconds is { } given ? TimeSpan.FromSeconds(given) : o.KeepAlive);
        (Socket client, RingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        Assert.Equal((keepAlive, idle, every, times, longest), (Option(server, 1, 9), Option(server, 6, 4), Option(server, 6, 5), Option(server, 6, 6), Option(server, 6, 44)));
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    private static Dictionary<string, long> Ends()
    {
        var ends = new Dictionary<string, long>();
        using var listener = new MeterListener { InstrumentPublished = static (i, l) => { if (i.Name == "evariops.io.rings.connections.ended") l.EnableMeasurementEvents(i); } };
        listener.SetMeasurementEventCallback<long>((_, n, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == "evariops.io.rings.connection.end")
                    ends[(string)tag.Value!] = ends.GetValueOrDefault((string)tag.Value!) + n;
            }
        });
        listener.Start();
        listener.RecordObservableInstruments();
        return ends;
    }

    /// <summary>What the kernel says of a client that is lost is read as the end of one that left, whoever is told first: the other sees an end, or a pipe without a reader. It was an exception, and the connection counted as reset.</summary>
    [UringTheory]
    [InlineData(ETIMEDOUT, false)]
    [InlineData(ETIMEDOUT, true)]
    [InlineData(EHOSTUNREACH, false)]
    [InlineData(EHOSTUNREACH, true)]
    public async Task A_client_that_is_lost_is_read_as_one_that_left(int error, bool isSent)
    {
        await using IRingListener listener = Listen();
        (Socket client, RingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        Dictionary<string, long> before = Ends();
        int told = 0;
        RaceWindow.AnswerHook = (op, result, _) => op is not (StreamOp.Send or StreamOp.Receive) || (op == StreamOp.Receive && result != 0) ? result
            : op == (isSent ? StreamOp.Send : StreamOp.Receive) && Interlocked.Increment(ref told) == 1 ? -error : op == StreamOp.Send ? -EPIPE : 0;
        RaceWindow.CallHook = () => Interlocked.Increment(ref told) == 1 && isSent ? error : EPIPE;
        Task<ReadResult> reading = server.Input.ReadAsync().AsTask();
        if (isSent)
        {
            server.Output.Write(new byte[10]);
            await server.Output.FlushAsync();
        }

        client.Shutdown(SocketShutdown.Send); // the kernel has something to say
        ReadResult read = await reading.WaitAsync(s_guard);
        Assert.True(read.IsCompleted);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        await Until(() => Ends().GetValueOrDefault("lost") == before.GetValueOrDefault("lost") + 1, () => $"Not counted as lost: {string.Join(", ", Ends())}");
        Assert.Equal(before.GetValueOrDefault("reset"), Ends().GetValueOrDefault("reset"));
    }

    /// <summary>A client that takes nothing of what is left is cut from this side: it was counted as one that reset its connection.</summary>
    [UringFact]
    public async Task A_client_that_takes_nothing_any_more_is_counted_as_cut()
    {
        await using IRingListener listener = Listen(o => (o.CloseTimeout, o.MaxWriteBufferSize) = (TimeSpan.FromMilliseconds(300), null));
        (Socket client, RingConnection server) = await PairAsync(listener, receives: 4096);
        using Socket _ = client;
        Dictionary<string, long> before = Ends();
        server.Output.Write(new byte[32 << 20]);
        await server.Output.FlushAsync();
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        await Until(() => Ends().GetValueOrDefault("cut") == before.GetValueOrDefault("cut") + 1, () => $"Not counted as cut: {string.Join(", ", Ends())}");
        Assert.Equal(before.GetValueOrDefault("lost"), Ends().GetValueOrDefault("lost"));
    }
}
