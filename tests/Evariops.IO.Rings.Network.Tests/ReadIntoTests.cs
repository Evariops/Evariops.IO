using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>What a peer sends, received where the application wants it (<see cref="IRingConnection.ReadIntoAsync"/>): every byte once, in its place, and none there once the read is over.</summary>
[Collection("Alone")] // some hold a ring, or count what the whole process allocates
public sealed class ReadIntoTests : IAsyncLifetime
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);

    private readonly RingPool _pool = new(new RingPoolOptions { Rings = 2 });
    private IRingListener? _listener;

    public Task InitializeAsync()
    {
        if (RingTransport.IsAvailable(_pool))
            _listener = new RingTransport(new RingTransportOptions { Pool = _pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        RaceWindow.BuffersHook = null;
        RaceWindow.AnswerHook = null;
        if (_listener is not null)
            await _listener.DisposeAsync();
        await _pool.DisposeAsync();
    }

    private async Task<(Socket Client, RingConnection Server)> PairAsync()
    {
        var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        client.Connect(_listener!.Address);
        return (client, (RingConnection)(await _listener.AcceptAsync().AsTask().WaitAsync(s_guard))!);
    }

    private static byte[] Bytes(int length, int seed = 1)
    {
        var bytes = new byte[length];
        new Random(seed).NextBytes(bytes);
        return bytes;
    }

    private static async Task SendAll(Socket client, ReadOnlyMemory<byte> bytes)
    {
        while (!bytes.IsEmpty)
            bytes = bytes[await client.SendAsync(bytes)..];
    }

    private static async Task<byte[]> Next(IRingConnection server, int length)
    {
        while (true)
        {
            ReadResult read = await server.Input.ReadAsync().AsTask().WaitAsync(s_guard);
            if (read.Buffer.Length >= length)
            {
                byte[] bytes = read.Buffer.Slice(0, length).ToArray();
                server.Input.AdvanceTo(read.Buffer.GetPosition(length));
                return bytes;
            }

            Assert.False(read.IsCompleted);
            server.Input.AdvanceTo(read.Buffer.Start, read.Buffer.End);
        }
    }

    private static void Same(byte[] expected, byte[] actual) => Assert.True(expected.AsSpan().SequenceEqual(actual));

    // ---- What comes -------------------------------------------------------------------------------------------

    /// <summary>A head, a body whose length is known, and what comes behind it, three times on the same connection: at once, or bit by bit, from the pool as from the ring.</summary>
    [UringTheory]
    [InlineData(0, true)]
    [InlineData(1, true)]
    [InlineData(2, false)]
    [InlineData(5_000, false)]
    [InlineData(70_000, false)]
    [InlineData(300_000, true)]
    [InlineData(300_000, false)]
    [InlineData(5 << 20, true)]
    [InlineData(5 << 20, false)]
    public async Task A_body_goes_where_it_is_wanted_and_what_follows_is_read_as_before(int length, bool atOnce)
    {
        const int Rounds = 3;
        byte[] head = Bytes(300, 2), content = Bytes(length), end = Bytes(5_000, 3);
        byte[] all = [.. Enumerable.Repeat<byte[]>([.. head, .. content, .. end], Rounds).SelectMany(static b => b)];
        foreach (bool onRing in new[] { false, true })
        {
            (Socket client, RingConnection server) = await PairAsync();
            using Socket _ = client;
            Task sending = Task.Run(async () =>
            {
                var its = new Random(length);
                for (int at = 0; at < all.Length;)
                {
                    int n = Math.Min(all.Length - at, atOnce ? all.Length : 1 + its.Next(its.Next(4) == 0 ? 400_000 : 20_000));
                    await SendAll(client, all.AsMemory(at, n));
                    at += n;
                    if (!atOnce && its.Next(4) == 0)
                        await Task.Delay(1);
                }
            });
            if (onRing)
            {
                var serving = new TaskCompletionSource<Task>();
                Assert.True(server.Ring.TryPost(new OnRing(() => serving.SetResult(Serve(server)))));
                await await serving.Task.WaitAsync(s_guard);
            }
            else
            {
                await Serve(server);
            }

            await sending.WaitAsync(s_guard);
            Assert.Equal(all.Length, server.BytesReceived);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }

        async Task Serve(IRingConnection server)
        {
            for (int i = 0; i < Rounds; i++)
            {
                Same(head, await Next(server, head.Length));
                var body = new byte[length + 20];
                Assert.Equal(length, await server.ReadIntoAsync(body.AsMemory(10, length)).AsTask().WaitAsync(s_guard));
                Same([.. new byte[10], .. content, .. new byte[10]], body);
                Same(end, await Next(server, end.Length));
            }
        }
    }

    private static async Task On(RingConnection server, bool onRing, Func<Task> serve)
    {
        if (!onRing)
        {
            await Task.Run(serve);
            return;
        }

        var serving = new TaskCompletionSource<Task>(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.True(server.Ring.TryPost(new OnRing(() => serving.SetResult(serve()))));
        await await serving.Task.WaitAsync(s_guard);
    }

    /// <summary>What comes once a read was asked for goes where it wants, however short it is: nothing is copied, be it after another such read or after a head that the input gave.</summary>
    [UringTheory]
    [InlineData(1, true)]
    [InlineData(1, false)]
    [InlineData(700, true)]
    [InlineData(700, false)]
    [InlineData(200_000, true)]
    [InlineData(200_000, false)]
    public async Task What_comes_after_a_read_was_asked_for_is_not_copied(int length, bool onRing)
    {
        const int Rounds = 6;
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        int asked = 0;
        Task serving = On(server, onRing, async () =>
        {
            for (int i = 0; i < Rounds; i++)
            {
                var body = new byte[length];
                if (i % 3 == 2) // two in a row, then one behind a head
                    Same(Bytes(10, i), await Next(server, 10));
                ValueTask<int> read = server.ReadIntoAsync(body);
                Interlocked.Increment(ref asked);
                Assert.Equal(length, await read);
                Same(Bytes(length, 100 + i), body);
            }
        });
        for (int i = 0; i < Rounds; i++)
        {
            if (i % 3 == 2)
                await SendAll(client, Bytes(10, i));
            await Until(() => Volatile.Read(ref asked) == i + 1 && server.ReceivesForRead, "The kernel was not given the memory of the read");
            await SendAll(client, Bytes(length, 100 + i));
        }

        await serving.WaitAsync(s_guard);
        Assert.Equal(0, ((RingInput)server.Input).Copied);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>Nothing is received while the reader may ask for its next read: what the peer does then is seen all the same, whether the reader goes on or not.</summary>
    [UringTheory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task What_a_peer_does_between_two_reads_is_seen(bool onRing, bool endsWithTheInput)
    {
        foreach (string does in new[] { "ends", "resets", "sends" })
        {
            (Socket client, RingConnection server) = await PairAsync();
            using Socket _ = client;
            Task serving = On(server, onRing, async () =>
            {
                var body = new byte[100];
                Assert.Equal(100, await server.ReadIntoAsync(body));
                if (endsWithTheInput)
                    await Next(server, 10);
            });
            await SendAll(client, Bytes(100));
            if (endsWithTheInput)
            {
                await Task.Delay(5);
                await SendAll(client, Bytes(10));
            }

            await serving.WaitAsync(s_guard); // nobody reads any more
            long before = server.BytesReceived;
            switch (does)
            {
                case "ends":
                    client.Shutdown(SocketShutdown.Send);
                    break;
                case "resets":
                    client.Close(0);
                    break;
                default:
                    await SendAll(client, Bytes(30_000));
                    await Until(() => server.BytesReceived == before + 30_000, "What comes is not received");
                    continue;
            }

            await Until(() => ((IRingConnection)server).Closed.IsCancellationRequested, "Nobody saw that the peer " + does);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }
    }

    /// <summary>A connection whose reader says no more where its bytes go is as any other again: one receive for all that comes.</summary>
    [UringFact]
    public async Task A_reader_that_says_no_more_where_has_one_receive_for_all()
    {
        const uint More = 2; // IORING_CQE_F_MORE
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        var kinds = new System.Collections.Concurrent.ConcurrentQueue<bool>();
        RaceWindow.AnswerHook = (op, result, flags) =>
        {
            if (op == StreamOp.Receive && result > 0)
                kinds.Enqueue((flags & More) != 0);
            return result;
        };
        int seen = 0;
        Task serving = On(server, onRing: true, async () =>
        {
            Assert.Equal(100, await server.ReadIntoAsync(new byte[100]));
            for (int i = 0; i < 4; i++)
            {
                await Next(server, 10);
                Interlocked.Increment(ref seen);
            }
        });
        await Until(() => server.ReceivesForRead, "The kernel was not given the memory of the read");
        await SendAll(client, Bytes(100));
        for (int i = 0; i < 4; i++)
        {
            await Until(() => kinds.Count == i + 1 && Volatile.Read(ref seen) == i, "It did not come");
            await Task.Delay(5);
            await SendAll(client, Bytes(10));
        }

        await serving.WaitAsync(s_guard);
        Assert.Equal([false, false, true, true, true], kinds); // where it goes, once in case the next read says so too, and then as any other
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>One read of the body after the other, of any length, with those of the input among them. A reader that is behind has the ring stop receiving: the next read starts it again.</summary>
    [UringTheory]
    [InlineData(1, 1 << 20)]
    [InlineData(2, 1 << 20)]
    [InlineData(3, 40_000)]
    [InlineData(4, 40_000)]
    public async Task Reads_of_both_kinds_follow_each_other(int seed, int limit)
    {
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = _pool, MaxReadBufferSize = limit }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        client.Connect(listener.Address);
        var server = (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        byte[] all = Bytes(30_000_000, seed);
        Task sending = Task.Run(() => SendAll(client, all));
        var got = new byte[all.Length];
        var its = new Random(seed);
        for (int at = 0; at < all.Length;)
        {
            int length = Math.Min(all.Length - at, its.Next(3) == 0 ? its.Next(3_000_000) : its.Next(200_000));
            if (its.Next(6) == 0)
                await Task.Delay(1); // more comes than it takes
            if (its.Next(3) == 0)
            {
                ReadResult read = await server.Input.ReadAsync().AsTask().WaitAsync(s_guard);
                ReadOnlySequence<byte> some = read.Buffer.Slice(0, its.NextInt64(read.Buffer.Length + 1));
                some.CopyTo(got.AsSpan(at));
                at += (int)some.Length;
                server.Input.AdvanceTo(some.End); // the rest was not looked at
            }
            else
            {
                Assert.Equal(length, await server.ReadIntoAsync(got.AsMemory(at, length)).AsTask().WaitAsync(s_guard));
                at += length;
            }
        }

        Same(all, got);
        await sending.WaitAsync(s_guard);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>A kernel that lends the ring no buffers, which its connections do without.</summary>
    [UringFact]
    public async Task A_ring_without_buffers_does_it_too()
    {
        RaceWindow.BuffersHook = static () => true;
        await A_body_goes_where_it_is_wanted_and_what_follows_is_read_as_before(300_000, false);
        await Reads_of_both_kinds_follow_each_other(5, 40_000);
    }

    /// <summary>The server sends at the same time, files among it, for which the socket does not wait for as long as the call lasts.</summary>
    [UringFact]
    public async Task What_is_sent_meanwhile_changes_nothing()
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        using var file = new TestFile();
        string path = file.Make(TestFile.Bytes(1 << 20));
        byte[] all = Bytes(20 << 20), got = new byte[all.Length];
        Task sending = Task.Run(() => SendAll(client, all));
        Task taking = Task.Run(async () =>
        {
            var buffer = new byte[1 << 20];
            for (long left = 40L << 20; left > 0;)
                left -= await client.ReceiveAsync(buffer);
        });
        Task answering = Task.Run(async () =>
        {
            using RingFileSource source = RingFileSource.TryOpen(path, _pool)!;
            for (int i = 0; i < 40; i++)
            {
                for (long at = 0; at < 1 << 20;)
                {
                    at += await source.WriteAsync(server, at, (1 << 20) - at);
                    await server.Output.FlushAsync();
                }
            }
        });
        for (int at = 0; at < got.Length; at += 1 << 20)
            Assert.Equal(1 << 20, await server.ReadIntoAsync(got.AsMemory(at, 1 << 20)).AsTask().WaitAsync(s_guard));
        Same(all, got);
        await Task.WhenAll(sending, taking, answering).WaitAsync(s_guard);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>A connection that is asked to live on another ring goes there between two reads, and not during one: some of them begin as it is on its way.</summary>
    [UringTheory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task A_connection_that_moves_loses_nothing(int seed)
    {
        var its = new Random(seed);
        int moves = 0;
        for (int round = 0; moves < 10; round++) // it goes only when nothing comes: how often that is, is the machine's business
        {
            Assert.True(round < 200, $"It moved {moves} times: this test says nothing");
            (Socket client, RingConnection server) = await PairAsync();
            using Socket _ = client;
            byte[] all = Bytes(6 << 20), got = new byte[all.Length];
            Task sending = Task.Run(() => SendAll(client, all));
            RingThread[] rings = [.. _pool.CodeRings];
            Assert.True(rings.Length > 1);
            RingThread last = server.Ring;
            for (int at = 0; at < got.Length;)
            {
                RingThread here = server.Ring; // read once: it may be on its way
                server.MoveTo(rings.First(r => r != here));
                if (its.Next(3) == 0)
                    await Task.Delay(1);
                else
                    Thread.SpinWait(its.Next(3_000));
                int length = Math.Min(got.Length - at, its.Next(300_000));
                Assert.Equal(length, await server.ReadIntoAsync(got.AsMemory(at, length)).AsTask().WaitAsync(s_guard));
                at += length;
                if (server.Ring != last)
                    (last, moves) = (server.Ring, moves + 1);
            }

            Same(all, got);
            await sending.WaitAsync(s_guard);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }
    }

    // ---- The end of the peer ------------------------------------------------------------------------------------

    /// <summary>The peer ends its side, or leaves, before all of it came: the read gives what did, as the input does.</summary>
    [UringTheory]
    [InlineData(1_000, false)]
    [InlineData(1_000_000, false)]
    [InlineData(1_000_000, true)]
    public async Task A_peer_that_ends_too_early_gives_fewer_bytes(int comes, bool resets)
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        byte[] all = Bytes(comes), got = new byte[4 << 20];
        Task<int> reading = server.ReadIntoAsync(got).AsTask();
        await SendAll(client, all);
        if (resets)
        {
            await Until(() => got.AsSpan(0, comes).SequenceEqual(all), "It does not come"); // a reset drops what was not received yet
            client.Close(0);
        }
        else
        {
            client.Shutdown(SocketShutdown.Send);
        }

        int count = await reading.WaitAsync(s_guard);
        Assert.Equal(comes, count);
        Same(all, got[..count]);
        Assert.Equal(0, await server.ReadIntoAsync(got).AsTask().WaitAsync(s_guard));
        ReadResult read = await server.Input.ReadAsync().AsTask().WaitAsync(s_guard);
        Assert.True(read.IsCompleted && read.Buffer.IsEmpty);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    // ---- Whose the memory is --------------------------------------------------------------------------------------

    /// <summary>
    /// However it ends, and whether it is awaited by then or not yet, the read lasts until the kernel has let go of the memory: here the ring, which is to tell the kernel, is held. Nothing is written there after that,
    /// though the client goes on sending.
    /// </summary>
    [UringTheory]
    [InlineData("abort", true)]
    [InlineData("abort", false)]
    [InlineData("token", true)]
    [InlineData("token", false)]
    [InlineData("dispose", true)]
    [InlineData("dispose", false)]
    [InlineData("complete", true)]
    [InlineData("complete", false)]
    public async Task The_read_is_not_over_while_the_kernel_writes(string how, bool isAwaited)
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        var memory = new CountedMemory(4 << 20);
        using var token = new CancellationTokenSource();
        using var held = new ManualResetEventSlim();
        using var goOn = new ManualResetEventSlim();
        ValueTask<int> read = server.ReadIntoAsync(memory.Memory, token.Token);
        Task<int> reading = isAwaited ? read.AsTask() : null!;
        await SendAll(client, Bytes(500_000));
        await Until(() => server.ReceivesForRead && Volatile.Read(ref memory.GetSpan()[400_000]) != 0, "The kernel writes nothing there");
        Task ending = Task.CompletedTask;
        try
        {
            Assert.True(server.Ring.TryPost(new OnRing(() =>
            {
                held.Set();
                goOn.Wait(s_guard);
            })));
            Assert.True(held.Wait(s_guard));
            switch (how)
            {
                case "abort":
                    ((IRingConnection)server).Abort("enough");
                    break;
                case "token":
                    await token.CancelAsync();
                    break;
                case "complete":
                    server.Input.Complete();
                    break;
                default:
                    ending = Task.Run(async () => await server.DisposeAsync());
                    break;
            }

            reading ??= read.AsTask();
            await Task.Delay(100);
            Assert.False(reading.IsCompleted);
            Assert.Equal((1, 0), (memory.Pins, memory.Unpins));
        }
        finally
        {
            goOn.Set();
        }

        Exception thrown = await Assert.ThrowsAnyAsync<Exception>(() => reading.WaitAsync(s_guard));
        Assert.Equal((1, 1), (memory.Pins, memory.Unpins));
        memory.GetSpan().Fill(7);
        try
        {
            await SendAll(client, new byte[1_000_000]);
        }
        catch (SocketException)
        {
            // The connection is over
        }

        await Task.Delay(20);
        Assert.Equal(-1, memory.GetSpan().IndexOfAnyExcept((byte)7));
        switch (how)
        {
            case "abort":
                Assert.Equal("enough", Assert.IsAssignableFrom<OperationCanceledException>(thrown).Message);
                break;
            case "token":
                Assert.Equal(token.Token, Assert.IsAssignableFrom<OperationCanceledException>(thrown).CancellationToken);
                Same([.. Bytes(500_000), .. new byte[1_000_000]], await Next(server, 1_500_000)); // the connection goes on, and nothing is lost
                break;
            default:
                Assert.IsType<InvalidOperationException>(thrown);
                break;
        }

        await ending.WaitAsync(s_guard);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>Reads that are given up at any moment, and whatever reads after them: no byte is lost, none comes twice.</summary>
    [UringTheory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public async Task A_read_that_is_given_up_loses_nothing(int seed)
    {
        int forSure = 0;
        for (int round = 0; forSure < 3; round++) // how often one asks for more than was sent, the machine decides
        {
            Assert.True(round < 50, $"{forSure} given up for sure: this test says nothing");
            forSure += await GivesUp(seed + 1000 * round);
        }
    }

    /// <summary>Returns the reads that could not end by themselves.</summary>
    private async Task<int> GivesUp(int seed)
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        byte[] all = Bytes(20_000_000, seed), got = new byte[all.Length], buffer = new byte[600_000];
        using var mayBeSent = new SemaphoreSlim(1);
        int sent = 0;
        Task sending = Task.Run(async () =>
        {
            var pace = new Random(seed);
            while (sent < all.Length)
            {
                int n = Math.Min(all.Length - sent, pace.Next(300_000));
                await mayBeSent.WaitAsync();
                await SendAll(client, all.AsMemory(sent, n));
                sent += n;
                mayBeSent.Release();
                if (pace.Next(2) == 0)
                    await Task.Delay(1);
            }
        });
        var its = new Random(seed);
        int askedTooMuch = 0, at = 0;
        while (at < all.Length)
        {
            int length = Math.Min(all.Length - at, 1 + its.Next(buffer.Length)), waits = its.Next(60_000);
            using var token = new CancellationTokenSource();
            Task cancelling = Task.CompletedTask;
            bool isTooMuch = its.Next(3) == 0 && await mayBeSent.WaitAsync(s_guard);
            if (isTooMuch && sent - at < length) // more than was sent, and nothing more is until it is given up
                askedTooMuch++;
            else if (isTooMuch)
                isTooMuch = mayBeSent.Release() < 0;
            if (isTooMuch || its.Next(2) == 0)
            {
                cancelling = Task.Run(() =>
                {
                    Thread.SpinWait(waits);
                    token.Cancel();
                });
            }

            try
            {
                int count = await server.ReadIntoAsync(buffer.AsMemory(0, length), token.Token).AsTask().WaitAsync(s_guard);
                Assert.Equal(length, count);
                Assert.False(isTooMuch);
                buffer.AsSpan(0, count).CopyTo(got.AsSpan(at));
                at += count;
            }
            catch (OperationCanceledException)
            {
                // What had come is read again
            }

            buffer.AsSpan().Fill(0xEE);
            await cancelling;
            if (isTooMuch)
                mayBeSent.Release();
            if (its.Next(4) == 0 && at < all.Length)
            {
                ReadResult read = await server.Input.ReadAsync().AsTask().WaitAsync(s_guard);
                ReadOnlySequence<byte> some = read.Buffer.Slice(0, its.NextInt64(read.Buffer.Length + 1));
                some.CopyTo(got.AsSpan(at));
                at += (int)some.Length;
                server.Input.AdvanceTo(some.End);
            }
        }

        Same(all, got);
        await sending.WaitAsync(s_guard);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        return askedTooMuch;
    }

    /// <summary>The ring had stopped receiving, for the reader was behind, and the read finds all that it wants in what had come: the ring receives again.</summary>
    [UringFact]
    public async Task A_read_starts_a_ring_that_had_stopped()
    {
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = _pool, MaxReadBufferSize = 40_000 }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        client.Connect(listener.Address);
        var server = (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        byte[] some = Bytes(65_536);
        var memory = new CountedMemory(60_000)
        {
            Pinning = () => // it has looked at what had come, and has not asked the ring yet
            {
                client.Send(some);
                Assert.True(SpinWait.SpinUntil(() => ((RingInput)server.Input).IsPaused, s_guard));
                Thread.Sleep(20); // and the receive has ended
            },
        };
        Assert.Equal(memory.Length, await server.ReadIntoAsync(memory.Memory).AsTask().WaitAsync(s_guard));
        await SendAll(client, some);
        byte[] rest = await Next(server, (2 * some.Length) - memory.Length);
        Same([.. some, .. some], [.. memory.GetSpan(), .. rest]);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>It is given up, or the connection is cut, just as bytes come, and none after them: the kernel does not find the receive that it is to end when that one is between two tries, and it is asked again.</summary>
    [UringTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task It_ends_when_it_is_given_up_as_bytes_come(bool cuts)
    {
        var some = new byte[500_000];
        var memory = new byte[4 << 20];
        var its = new Random(1);
        for (int round = 0; round < 300; round++)
        {
            (Socket client, RingConnection server) = await PairAsync();
            using Socket _ = client;
            using var token = new CancellationTokenSource();
            Task<int> reading = server.ReadIntoAsync(memory, token.Token).AsTask();
            int[] sizes = [.. Enumerable.Range(0, 12).Select(_ => its.Next(1, 100_000))];
            Task sending = Task.Run(() =>
            {
                try
                {
                    for (int at = 0, i = 0; at < some.Length;)
                        at += client.Send(some, at, Math.Min(sizes[i++ % sizes.Length], some.Length - at), SocketFlags.None);
                }
                catch (SocketException)
                {
                    // It was cut
                }
            });
            Thread.SpinWait(its.Next(60_000));
            if (cuts)
                ((IRingConnection)server).Abort("enough");
            else
                await token.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reading.WaitAsync(s_guard));
            await sending.WaitAsync(s_guard);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }
    }

    /// <summary>More came than a read is for, and the connection is disposed before that was read, whoever still has the result of the read to take: the ring's buffers come back.</summary>
    [UringTheory]
    [InlineData("never")]
    [InlineData("after")]
    [InlineData("before")]
    public async Task What_was_left_goes_back_to_the_ring(string taken)
    {
        byte[] some = Bytes(100_000);
        long bytes = 0;
        for (int round = 0; round < 600; round++) // the buffers of a ring are 256 at the most
        {
            (Socket client, RingConnection server) = await PairAsync();
            using Socket _ = client;
#pragma warning disable CA2012 // the subject of the test
            ValueTask<int> read = server.ReadIntoAsync(new byte[10]);
#pragma warning restore CA2012
            await SendAll(client, some);
            await Until(() => read.IsCompleted, "Nothing comes");
            if (taken == "before")
                Assert.Equal(10, await read);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
            if (taken == "after")
                Assert.Equal(10, await read);
            if (round == 100)
                bytes = Buffers();
        }

        Assert.Equal(bytes, Buffers());

        long Buffers() => _pool.CodeRings.Sum(static r => r.ReceiveBuffers?.Bytes ?? 0);
    }

    /// <summary>The pool is disposed while the kernel has the memory: the read ends, once it has let go.</summary>
    [UringFact]
    public async Task A_pool_that_is_disposed_ends_the_read()
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        var memory = new CountedMemory(4 << 20);
        Task<int> reading = server.ReadIntoAsync(memory.Memory).AsTask();
        await Until(() => server.ReceivesForRead, "The kernel never has it");
        Task disposing = _pool.DisposeAsync().AsTask();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reading.WaitAsync(s_guard));
        Assert.Equal((1, 1), (memory.Pins, memory.Unpins));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await server.ReadIntoAsync(memory.Memory));
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        await disposing.WaitAsync(s_guard);
    }

    // ---- What it is not for -----------------------------------------------------------------------------------------

    /// <summary>One read at a time: another is refused, and the first goes on. Its result cannot be had before it is over.</summary>
    [UringFact]
    public async Task Another_read_is_refused_and_the_first_goes_on()
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        byte[] all = Bytes(1_000_000), got = new byte[all.Length], other = new byte[all.Length];
        await SendAll(client, all.AsMemory(0, 10));
        ReadResult before = await server.Input.ReadAsync().AsTask().WaitAsync(s_guard);
        ValueTask<int> first = server.ReadIntoAsync(got); // it takes those too: they were not let go
        Assert.False(first.IsCompleted);
        SequencePosition end = before.Buffer.End;
#pragma warning disable EVA1001, CA2012 // the subject of the test
        Assert.Throws<InvalidOperationException>(() => first.GetAwaiter().GetResult());
        Task<int> reading = first.AsTask();
        Assert.Throws<InvalidOperationException>(() => server.ReadIntoAsync(other).GetAwaiter().GetResult());
        Assert.Throws<InvalidOperationException>(() => server.Input.ReadAsync().GetAwaiter().GetResult());
        Assert.Throws<InvalidOperationException>(() => server.Input.TryRead(out ReadResult _));
        Assert.Throws<InvalidOperationException>(() => server.Input.AdvanceTo(end));
#pragma warning restore EVA1001, CA2012
        server.Input.CancelPendingRead(); // for the next one
        await SendAll(client, all.AsMemory(10));
        Assert.Equal(all.Length, await reading.WaitAsync(s_guard));
        Same(all, got);
        Assert.True((await server.Input.ReadAsync().AsTask().WaitAsync(s_guard)).IsCanceled);
        Task<ReadResult> waiting = server.Input.ReadAsync().AsTask();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await server.ReadIntoAsync(other));
        await SendAll(client, all.AsMemory(0, 10));
        Assert.Equal(10, (await waiting.WaitAsync(s_guard)).Buffer.Length);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>Memory that cannot be pinned: nothing is read, and nothing is lost.</summary>
    [UringFact]
    public async Task What_cannot_be_pinned_is_not_filled()
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        await SendAll(client, Bytes(1_000));
        await Until(() => server.BytesReceived == 1_000, "Nothing comes");
        await Assert.ThrowsAsync<NotSupportedException>(async () => await server.ReadIntoAsync(new CountedMemory(1 << 20) { Refuses = true }.Memory));
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await server.ReadIntoAsync(new byte[10], cancelled.Token));
        Same(Bytes(1_000), await Next(server, 1_000));
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await server.ReadIntoAsync(new byte[10]));
    }

    /// <summary>A read that nobody awaited: its memory is let go with the connection at the latest.</summary>
    [UringTheory]
    [InlineData(0)]
    [InlineData(1_000_000)]
    [InlineData(5 << 20)] // more than it is for
    public async Task What_nobody_awaited_is_let_go_all_the_same(int comes)
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        var memory = new CountedMemory(4 << 20);
#pragma warning disable CA2012 // the subject of the test
        ValueTask<int> forgotten = server.ReadIntoAsync(memory.Memory);
#pragma warning restore CA2012
        await SendAll(client, Bytes(comes));
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        Assert.Equal((1, 1), (memory.Pins, memory.Unpins));
        Assert.True(forgotten.IsCompleted);
    }

    // ---- What it costs ------------------------------------------------------------------------------------------------

    /// <summary>No object for a read, once a connection has made one.</summary>
    [UringFact]
    public async Task A_read_allocates_nothing()
    {
        const int Size = 1 << 20, Reads = 200;
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        var giver = new Thread(() =>
        {
            var buffer = new byte[Size];
            try
            {
                while (true)
                    client.Send(buffer);
            }
            catch (Exception e) when (e is SocketException or ObjectDisposedException)
            {
                // The test is over
            }
        });
        giver.Start();
        byte[] memory = GC.AllocateArray<byte>(Size, pinned: true);
        Task<long> measuring;
        using (ExecutionContext.SuppressFlow()) // the test's own context, which each wait would carry in an object
            measuring = Task.Run(Measure);
        long each = await measuring.WaitAsync(s_guard);
        Assert.True(each < 150, $"{each} bytes for each read"); // what the test host does meanwhile is counted too
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        Assert.True(await Task.Run(() => giver.Join(s_guard))); // not here: this goes on on the ring, which still has to close the socket

        async Task<long> Measure()
        {
            long least = long.MaxValue;
            for (int round = 0; round < 20 && least >= 150; round++) // the first ones run code that is not optimized yet, which allocates
            {
                long before = GC.GetTotalAllocatedBytes(precise: true);
                for (int i = 0; i < Reads; i++)
                    await server.ReadIntoAsync(memory);
                least = Math.Min(least, (GC.GetTotalAllocatedBytes(precise: true) - before) / Reads);
            }

            return least;
        }
    }

    /// <summary>
    /// What comes in many pieces before the reader looks at them: each has an object, which serves again. How many come together changes with the speed of the machine, and here it does not.
    /// </summary>
    [UringFact]
    public async Task Pieces_that_wait_for_the_reader_allocate_nothing()
    {
        const int Piece = 100, Rounds = 300;
        int[] pieces = [14, 15, 16, 16]; // as many as a connection keeps, or nearly: given back one by one, or kept by the reader, some were let go and as many made
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = _pool, ResumeOnThreadPool = true }).Listen(new IPEndPoint(IPAddress.Loopback, 0)); // it waits for the ring without await
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        client.Connect(listener.Address);
        var server = (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        byte[] memory = GC.AllocateArray<byte>((Piece * 16) + 1, pinned: true), piece = new byte[Piece];
        Task<long> measuring;
        using (ExecutionContext.SuppressFlow())
            measuring = Task.Run(Measure);
        long each = await measuring.WaitAsync(s_guard);
        Assert.True(each < 40, $"{each} bytes for each read"); // an object is of 88
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);

        async Task<long> Measure()
        {
            long least = long.MaxValue, came = 0;
            for (int round = 0; round < 10 && least >= 40; round++)
            {
                long before = GC.GetTotalAllocatedBytes(precise: true);
                for (int i = 0; i < Rounds; i++)
                {
                    int count = pieces[i % pieces.Length];
                    for (int p = 0; p < count; p++)
                    {
                        client.Send(piece);
                        came += Piece;
                        while (server.BytesReceived != came) // apart from the next one
                            Thread.SpinWait(20);
                    }

                    ValueTask<int> reading = server.ReadIntoAsync(memory.AsMemory(0, (Piece * count) + 1));
                    client.Send(piece.AsSpan(0, 1));
                    came++;
                    await reading;
                }

                least = Math.Min(least, (GC.GetTotalAllocatedBytes(precise: true) - before) / Rounds);
            }

            return least;
        }
    }

    private static async Task Until(Func<bool> condition, string otherwise)
    {
        for (long end = Environment.TickCount64 + (long)s_guard.TotalMilliseconds; !condition(); await Task.Delay(1))
            Assert.True(Environment.TickCount64 < end, otherwise);
    }
}
