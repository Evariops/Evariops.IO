using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using Evariops.IO.Rings.Tests;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>A test of connections on io_uring: skipped where the machine or its container refuses it.</summary>
public sealed class UringFactAttribute : FactAttribute
{
    public UringFactAttribute()
    {
        if (!RingTransport.IsAvailable())
            Skip = "io_uring is not available here.";
    }
}

/// <summary>The same, of a test that has several cases.</summary>
public sealed class UringTheoryAttribute : TheoryAttribute
{
    public UringTheoryAttribute()
    {
        if (!RingTransport.IsAvailable())
            Skip = "io_uring is not available here.";
    }
}

/// <summary>
/// What a server of one's own sees of the connections. How they receive, send, move and end is tested through Kestrel
/// (Evariops.IO.Rings.Kestrel.Tests), whose connections are these.
/// </summary>
public sealed class TransportTests
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);

    private static IRingListener Listen(RingTransportOptions? options = null) => new RingTransport(options).Listen(new IPEndPoint(IPAddress.Loopback, 0));

    private static async Task<Socket> ConnectAsync(IRingListener listener)
    {
        var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await client.ConnectAsync(listener.Address);
        return client;
    }

    private static async Task<(Socket Client, IRingConnection Server)> PairAsync(IRingListener listener)
    {
        Socket client = await ConnectAsync(listener);
        return (client, (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!);
    }

    private static async Task<byte[]> ReadToEndAsync(Socket client)
    {
        var all = new MemoryStream();
        var piece = new byte[64 * 1024];
        for (int n; (n = await client.ReceiveAsync(piece).WaitAsync(s_guard)) > 0;) // a NetworkStream is refused to a client that has ended its side already
            all.Write(piece, 0, n);
        return all.ToArray();
    }

    private static byte[] Bytes(int length)
    {
        var bytes = new byte[length];
        new Random(1).NextBytes(bytes);
        return bytes;
    }

    [UringFact]
    public void It_does_without_ASPNET_Core() =>
        Assert.DoesNotContain(typeof(RingTransport).Assembly.GetReferencedAssemblies(), static a => a.Name!.StartsWith("Microsoft.", StringComparison.Ordinal) && a.Name != "Microsoft.Win32.Primitives");

    // Kestrel's library had these files in it, and its test saw them. It is made of this one now, and no test did
    [Fact]
    public void The_library_references_no_lock_and_no_blocking_wait_but_one()
    {
        // The rooms that a port keeps for the datagrams it sends (RingDatagramPort.Rent): this queue locks when it grows
        const string Known = "System.Collections.Concurrent.ConcurrentQueue`1";
        Assert.Equal([Known], NoLocks.LocksIn(typeof(RingTransport).Assembly));
    }

    [Fact]
    public void No_connection_has_a_timer() => Assert.Empty(NoLocks.TimersIn(typeof(RingTransport).Assembly));

    [Fact]
    public void No_field_is_read_while_half_of_it_is_written()
    {
        const string Wait = "whoever waits, before it says so by an exchange; then whoever ends that wait", Setting = "the application, before it listens";
        IEnumerable<string> found = TornFields.In(typeof(RingTransport).Assembly,
            ("RingInput._awaiter", Wait), ("RingInput._registration", Wait), ("RingOutput._awaiter", Wait), ("RingOutput._registration", Wait),
            ("RingListener._awaiter", Wait), ("DirectRead._awaiter", Wait), ("DirectRead._registration", "the reader"), ("DirectRead._pin", "the reader; then, once the read is over, whoever puts _isPinned back to 0"), ("DatagramRoom.Path", "whoever sends them until they are posted, then the ring"),
            ("DatagramRoom._pinned", "whoever has the room, one thread at a time: who sends, then the ring once it is posted there, until the queue that keeps it"),
            ("RingConnectionOptions.MaxReadBufferSize", Setting), ("RingConnectionOptions.MaxWriteBufferSize", Setting),
            ("RingConnectionOptions.MaxUnsentSize", Setting), ("RingTransportOptions.MaxDatagramPorts", Setting), ("RingConnectionOptions.CloseTimeout", Setting), ("RingConnectionOptions.KeepAlive", Setting));
        Assert.True(!found.Any(), string.Join(Environment.NewLine, found));
    }

    [UringFact]
    public async Task What_a_client_sends_comes_back_whole_and_so_does_its_end()
    {
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        Assert.Equal(client.LocalEndPoint, server.RemoteAddress);
        Assert.Equal(listener.Address, server.LocalAddress);
        byte[] sent = Bytes(3_000_000);
        Task echoing = Task.Run(async () =>
        {
            while (true)
            {
                ReadResult read = await server.Input.ReadAsync();
                foreach (ReadOnlyMemory<byte> piece in read.Buffer)
                    server.Output.Write(piece.Span);
                server.Input.AdvanceTo(read.Buffer.End);
                await server.Output.FlushAsync();
                if (read.IsCompleted)
                    break;
            }

            await server.DisposeAsync();
        });
        Task sending = Task.Run(async () =>
        {
            await client.SendAsync(sent);
            client.Shutdown(SocketShutdown.Send);
        });
        byte[] back = await ReadToEndAsync(client);
        Assert.True(sent.AsSpan().SequenceEqual(back));
        await Task.WhenAll(echoing, sending).WaitAsync(s_guard);
        Assert.True(server.Closed.IsCancellationRequested);
    }

    /// <summary>What a server finds out after the moment that a connection tells was so while its client waited: what can be read was sent before it, and read after, also by another ring than the one that received it.</summary>
    [UringTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task What_can_be_read_had_come_by_the_moment_that_is_told(bool moves)
    {
        await using IRingListener listener = Listen();
        var pairs = new List<(Socket Client, IRingConnection Server)>();
        for (int i = 0; i < 8; i++)
            pairs.Add(await PairAsync(listener));
        RingThread[] rings = [.. pairs.Select(static p => ((RingConnection)p.Server).Ring).Distinct()];
        for (int round = 0; round < 100; round++)
        {
            long before = Stopwatch.GetTimestamp();
            foreach ((Socket client, _) in pairs)
                client.Send([1]);
            foreach ((_, IRingConnection server) in pairs)
            {
                ReadResult read = await server.Input.ReadAsync();
                Assert.InRange(server.CameBefore, before, Stopwatch.GetTimestamp());
                if (moves && rings.Length > 1)
                    ((RingConnection)server).MoveTo(rings[round % rings.Length]);
                Assert.InRange(server.CameBefore, before, Stopwatch.GetTimestamp());
                server.Input.AdvanceTo(read.Buffer.End);
            }
        }

        foreach ((Socket client, IRingConnection server) in pairs)
        {
            client.Dispose();
            await server.DisposeAsync();
        }
    }

    /// <summary>The server ends its side while its client still sends: the client reads all that was written, whenever it reads it.</summary>
    [UringFact]
    public async Task A_client_that_still_sends_gets_what_was_written_before_the_end()
    {
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        server.Output.Write("refused"u8);
        await server.Output.FlushAsync();
        server.EndSending();
        Task serving = Task.Run(async () =>
        {
            while (true)
            {
                ReadResult read = await server.Input.ReadAsync();
                server.Input.AdvanceTo(read.Buffer.End);
                if (read.IsCompleted)
                    break;
            }

            await server.DisposeAsync();
        });
        await client.SendAsync(Bytes(8_000_000)).WaitAsync(s_guard); // all of it, before it reads
        Assert.Equal("refused"u8.ToArray(), await ReadToEndAsync(client));
        client.Shutdown(SocketShutdown.Send); // its end, which the server reads up to
        await serving.WaitAsync(s_guard);
    }

    [UringFact]
    public async Task A_client_that_resets_its_connection_is_read_as_one_that_closes_it()
    {
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        ValueTask<ReadResult> reading = server.Input.ReadAsync();
        client.Close(0);
        ReadResult read = await reading.AsTask().WaitAsync(s_guard);
        Assert.True(read.IsCompleted && read.Buffer.IsEmpty);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    [UringFact]
    public async Task A_connection_that_is_cut_is_reset_and_its_reader_is_told_why()
    {
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        ValueTask<ReadResult> reading = server.Input.ReadAsync();
        server.Abort("too slow");
        OperationCanceledException told = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reading.AsTask().WaitAsync(s_guard));
        Assert.Equal("too slow", told.Message);
        await Assert.ThrowsAsync<SocketException>(() => ReadToEndAsync(client));
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    [UringFact]
    public async Task An_address_that_is_unbound_gives_no_more_connections_and_is_free()
    {
        IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        ValueTask<IRingConnection?> accepting = listener.AcceptAsync();
        await listener.UnbindAsync().AsTask().WaitAsync(s_guard);
        Assert.Null(await accepting.AsTask().WaitAsync(s_guard));
        await Assert.ThrowsAsync<SocketException>(() => ConnectAsync(listener));

        // The connection that was accepted goes on
        await client.SendAsync("still here"u8.ToArray());
        Assert.Equal("still here"u8.ToArray(), (await server.Input.ReadAsync().AsTask().WaitAsync(s_guard)).Buffer.ToArray());
        client.Dispose();
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        await listener.DisposeAsync();
    }

    /// <summary>What a peer that does not read makes the kernel hold: some megabytes, unless it is given a bound. A flush waits once that is there.</summary>
    [UringTheory]
    [InlineData(null)]
    [InlineData(64 * 1024)]
    public async Task What_the_kernel_holds_unsent_may_have_a_bound(int? most)
    {
        await using IRingListener listener = Listen(new RingTransportOptions { MaxUnsentSize = most });
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveBufferSize = 4096 };
        await client.ConnectAsync(listener.Address);
        await using IRingConnection server = (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        long written = 0;
        for (Task<FlushResult> flushing = Task.FromResult(default(FlushResult)); ;)
        {
            if (await Task.WhenAny(flushing, Task.Delay(500)) != flushing)
                break;
            flushing = server.Output.WriteAsync(new byte[16 * 1024]).AsTask();
            written += 16 * 1024;
        }

        Assert.InRange(written, most is null ? 1024 * 1024 : 64 * 1024, most is null ? long.MaxValue : 512 * 1024);
        server.Abort("The test is over.");
    }

    /// <summary>A flush waits as long for a client that reads slowly as for one that does not read: what they acknowledge tells them apart.</summary>
    [UringTheory]
    [InlineData(null)]
    [InlineData(128 * 1024)]
    public async Task What_a_client_takes_is_seen_while_a_flush_waits(int? mostUnsent)
    {
        const int Length = 8_000_000;
        await using IRingListener listener = Listen(new RingTransportOptions { MaxUnsentSize = mostUnsent });
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveBufferSize = 16 * 1024 };
        await client.ConnectAsync(listener.Address);
        IRingConnection server = (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        Assert.InRange(server.BytesAcknowledged ?? -1, 0, 1); // the kernel may count the beginning of the connection for one
        Task<FlushResult> flushing = server.Output.WriteAsync(new byte[Length]).AsTask();
        long before = await SettleAsync();
        Assert.InRange(before, 1, Length / 2);
        await Task.Delay(100);
        Assert.Equal(before, server.BytesAcknowledged); // it reads nothing

        var piece = new byte[4096];
        long read = 0, steps = 0;
        while (read < Length)
        {
            int count = await client.ReceiveAsync(piece).WaitAsync(s_guard);
            Assert.NotEqual(0, count);
            read += count;
            long now = server.BytesAcknowledged ?? -1;
            Assert.InRange(now, before, Length + 1);
            if (now > before && !flushing.IsCompleted)
                steps++;
            before = now;
        }

        Assert.InRange(steps, 10, long.MaxValue); // and not all of it at the end
        await flushing.WaitAsync(s_guard);
        Assert.InRange(await SettleAsync(), Length, Length + 1);
        client.Dispose();
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        Assert.Null(server.BytesAcknowledged);

        async Task<long> SettleAsync()
        {
            for (long last = -1; ; await Task.Delay(50))
            {
                long now = server.BytesAcknowledged ?? throw new InvalidOperationException("The connection is over.");
                if (now == last)
                    return now;
                last = now;
            }
        }
    }

    /// <summary>A read waits as long for a client that sends slowly as for one that sends nothing, and says nothing before all of it came: what came to the kernel tells them apart. By the ring's buffers, and straight to the application's memory.</summary>
    [UringTheory]
    [InlineData(10_000)]
    [InlineData(1_000_000)]
    public async Task What_a_client_sends_is_seen_while_a_read_waits(int length)
    {
        const int Pieces = 20;
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        Assert.Equal(0, server.BytesReceived);
        var got = new byte[length];
        byte[] sent = Bytes(length);
        Task<int> reading = server.ReadIntoAsync(got).AsTask();
        for (int at = 0; at < length; at += length / Pieces)
        {
            Assert.False(reading.IsCompleted);
            await client.SendAsync(sent.AsMemory(at, length / Pieces));
            for (long end = Environment.TickCount64 + 20_000; server.BytesReceived < at + (length / Pieces); await Task.Delay(1))
                Assert.True(Environment.TickCount64 < end, "What came is not counted");
            await Task.Delay(at == 0 ? 100 : 1);
            Assert.Equal(at + (length / Pieces), server.BytesReceived); // it sends nothing meanwhile
        }

        Assert.Equal(length, await reading.WaitAsync(s_guard));
        Assert.True(sent.AsSpan().SequenceEqual(got));

        await client.SendAsync(sent.AsMemory(0, 100)); // nobody reads it: it came all the same
        for (long end = Environment.TickCount64 + 20_000; server.BytesReceived < length + 100; await Task.Delay(1))
            Assert.True(Environment.TickCount64 < end, "What nobody read is not counted");
        client.Shutdown(SocketShutdown.Send);
        await Task.Delay(20);
        Assert.InRange(server.BytesReceived ?? -1, length + 100, length + 101);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        Assert.Null(server.BytesReceived);
    }

    /// <summary>It is asked from any thread, whatever becomes of the connection meanwhile: the descriptor of one that is closed may be that of another.</summary>
    [UringFact]
    public async Task A_connection_that_ends_may_be_asked_all_along()
    {
        await using IRingListener listener = Listen();
        for (int i = 0; i < 50; i++)
        {
            (Socket client, IRingConnection server) = await PairAsync(listener);
            Task<long> asking = Task.Run(() =>
            {
                long last = 0;
                while (server.BytesAcknowledged is { } now)
                {
                    last = now;
                    if (server.BytesReceived is not (null or 0 or 7 or 8)) // the same
                        return -1;
                }

                return last;
            });
            await client.SendAsync(new byte[7]);
            ReadResult read = await server.Input.ReadAsync().AsTask().WaitAsync(s_guard);
            server.Input.AdvanceTo(read.Buffer.End);
            await server.Output.WriteAsync(new byte[1000]);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
            Assert.InRange(await asking.WaitAsync(s_guard), 0, 1002); // the end may count for one too
            Assert.Equal(1000, (await ReadToEndAsync(client)).Length);
        }
    }

    /// <summary>
    /// A server that takes no connection for a while: it has a bounded number of them, receives nothing from those, and finds them all, the kernel's too, once it goes on.
    /// </summary>
    [UringFact]
    public async Task A_server_that_accepts_nobody_holds_nothing_for_them()
    {
        const int Backlog = 8, Clients = 60;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4 });
        await using IRingListener listener = Listen(new RingTransportOptions { Pool = pool, Backlog = Backlog });
        var clients = new Socket[Clients];
        using var late = new CancellationTokenSource();
        Task<bool>[] connecting = [.. Enumerable.Range(0, Clients).Select(async i =>
        {
            clients[i] = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            try
            {
                await clients[i].ConnectAsync(listener.Address, late.Token);
                await clients[i].SendAsync(new byte[] { (byte)i });
                return true;
            }
            catch (OperationCanceledException)
            {
                return false;
            }
        })];
        await Task.Delay(500);
        int connected = connecting.Count(static c => c.IsCompleted);
        Assert.InRange(connected, Backlog, 4 * Backlog); // those of the listener, and those of the kernel: a few more each, for they come several at once

        // All that connect, the first ones as the others, are served once it takes them
        int served = 0;
        Task serving = Task.Run(async () =>
        {
            while (await listener.AcceptAsync() is { } server)
            {
                _ = Task.Run(async () =>
                {
                    ReadResult read = await server.Input.ReadAsync();
                    server.Output.Write(read.Buffer.FirstSpan[..1]);
                    server.Input.AdvanceTo(read.Buffer.End);
                    await server.DisposeAsync();
                    Interlocked.Increment(ref served);
                });
            }
        });
        for (int i = 0; i < Clients; i++)
        {
            Assert.True(await connecting[i].WaitAsync(s_guard));
            Assert.Equal((byte)i, Assert.Single(await ReadToEndAsync(clients[i])));
        }

        await listener.UnbindAsync().AsTask().WaitAsync(s_guard);
        await serving.WaitAsync(s_guard);
        Array.ForEach(clients, static c => c.Dispose());
    }

    /// <summary>Those that were accepted and given to nobody are refused as the listener ends, whether their ring knew them or not, and so are they when its pool stops first.</summary>
    [UringTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task What_nobody_took_is_refused_at_the_end(bool poolFirst)
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        IRingListener listener = Listen(new RingTransportOptions { Pool = pool });
        Socket[] clients = [.. await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => ConnectAsync(listener)))];
        (Socket taken, IRingConnection server) = (clients[0], (await listener.AcceptAsync())!);
        await Task.Delay(100); // the others wait for it
        if (poolFirst)
            await pool.DisposeAsync().AsTask().WaitAsync(s_guard);
        await listener.DisposeAsync().AsTask().WaitAsync(s_guard);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        foreach (Socket client in clients)
        {
            using Socket _ = client;
            try
            {
                Assert.Equal(0, await client.ReceiveAsync(new byte[1]).WaitAsync(s_guard));
            }
            catch (SocketException e)
            {
                Assert.Equal(SocketError.ConnectionReset, e.SocketErrorCode);
            }
        }

        await pool.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    private static async Task WriteAsync(IRingConnection server, byte[] bytes)
    {
        server.Output.Write(bytes);
        await server.Output.FlushAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>A client that reads nothing does not hold a connection that the server is done with.</summary>
    [UringFact]
    public async Task A_silent_client_does_not_hold_the_end_of_its_connection()
    {
        await using IRingListener listener = Listen(new RingTransportOptions { MaxWriteBufferSize = null, CloseTimeout = TimeSpan.FromMilliseconds(300) });
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await WriteAsync(server, new byte[20_000_000]); // more than the kernel takes
        long start = Stopwatch.GetTimestamp();
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        Assert.InRange(Stopwatch.GetElapsedTime(start).TotalMilliseconds, 100, 10_000); // it was silent before the end already
        Assert.True(server.Closed.IsCancellationRequested);
    }

    /// <summary>Nor does one that never ends its side: the server that ended its own reads no more once it disposes the connection. No time is set, for none is needed.</summary>
    [UringTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_client_that_never_ends_its_side_does_not_hold_the_end_of_its_connection(bool hasLeftFirst)
    {
        await using IRingListener listener = Listen(new RingTransportOptions { CloseTimeout = null });
        for (int i = 0; i < 200; i++) // its two ends come in any order
        {
            (Socket client, IRingConnection server) = await PairAsync(listener);
            using Socket _ = client;
            server.Output.Write("refused"u8);
            server.EndSending();
            if (hasLeftFirst)
                Assert.Equal("refused"u8.ToArray(), await ReadToEndAsync(client));
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
            if (!hasLeftFirst)
                Assert.Equal("refused"u8.ToArray(), await ReadToEndAsync(client));
        }
    }

    /// <summary>One that is slow gets all of it, though it takes many times as long.</summary>
    [UringFact]
    public async Task A_slow_client_gets_all_of_it_after_the_end()
    {
        for (int attempt = 0; !await GetsAll(); attempt++)
            Assert.True(attempt < 10, "The client itself stops for as long as the server allows: this test says nothing");
    }

    /// <summary>False when the client stopped by itself, on a machine at work, for long enough to be cut.</summary>
    private static async Task<bool> GetsAll()
    {
        TimeSpan allowed = TimeSpan.FromMilliseconds(400), longest = TimeSpan.Zero;
        await using IRingListener listener = Listen(new RingTransportOptions { MaxWriteBufferSize = null, CloseTimeout = allowed });
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveBufferSize = 64 * 1024 };
        await client.ConnectAsync(listener.Address);
        IRingConnection server = (await listener.AcceptAsync())!;
        byte[] sent = Bytes(12_000_000);
        await WriteAsync(server, sent);
        Task disposing = server.DisposeAsync().AsTask();
        var got = new byte[sent.Length];
        long last = Stopwatch.GetTimestamp();
        try
        {
            for (int at = 0; at < got.Length;)
            {
                int n = await client.ReceiveAsync(got.AsMemory(at, Math.Min(got.Length - at, 100_000)));
                TimeSpan since = Stopwatch.GetElapsedTime(last);
                (last, longest) = (Stopwatch.GetTimestamp(), since > longest ? since : longest);
                if (n == 0)
                    break;
                at += n;
                if (at < 9_000_000)
                    await Task.Delay(20);
            }
        }
        catch (SocketException) when (longest > allowed / 2 || Stopwatch.GetElapsedTime(last) > allowed / 2)
        {
            await disposing.WaitAsync(s_guard);
            return false;
        }

        Assert.Equal(sent, got);
        Assert.Equal(0, await client.ReceiveAsync(new byte[1]).WaitAsync(s_guard));
        await disposing.WaitAsync(s_guard);
        return true;
    }
}
