using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>
/// The kernel refuses, or an operation fails: it is out of memory, a card cuts no datagrams, a peer is gone without a word. None of it happens on a machine at rest, and a server has to live through it.
/// </summary>
[Collection("Alone")] // the kernel refuses to everybody
public sealed class RefusalTests : IDisposable
{
    private const int EPERM = 1, EIO = 5, EAGAIN = 11, ENOMEM = 12, EPIPE = 32, ECONNRESET = 104, ENOBUFS = 105, ETIMEDOUT = 110;
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);

    public void Dispose() => Heal();

    private static void Heal()
    {
        RaceWindow.RefusesHook = null;
        RaceWindow.AnswerHook = null;
        RaceWindow.CallHook = null;
        RaceWindow.BuffersHook = null;
        RaceWindow.MissesHook = null;
        RaceWindow.RefusesCancelHook = null;
        RaceWindow.Hook = null;
    }

    private static async Task Until(Func<bool> condition, string otherwise)
    {
        for (long end = Environment.TickCount64 + (long)s_guard.TotalMilliseconds; !condition(); await Task.Delay(5))
            Assert.True(Environment.TickCount64 < end, otherwise);
    }

    // ---- Connections ------------------------------------------------------------------------------------------

    /// <summary>Whatever fails, and whenever, the connection it happens to ends, and it alone: nobody gets a wrong byte, nothing is kept, and the server goes on.</summary>
    [UringTheory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task What_fails_at_random_ends_its_own_connection_and_no_other(int seed)
    {
        const int Clients = 24, OneIn = 60;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 3 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool, MaxReadBufferSize = 64 * 1024, MaxWriteBufferSize = 64 * 1024 }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        var serving = new ConcurrentBag<Task>();
        Task accepting = Task.Run(async () =>
        {
            while (await listener.AcceptAsync() is { } connection)
                serving.Add(EchoAsync(connection));
        });

        int random = seed, failed = 0;
        int Next(int below) => (int)((uint)Interlocked.Add(ref random, 0x61C88647) * 2654435761u >> 8) % below;
        bool Fails() => Next(OneIn) == 0 && Interlocked.Increment(ref failed) > 0;
        RaceWindow.RefusesHook = _ => Fails();
        RaceWindow.CallHook = () => Fails() ? new[] { ENOMEM, ENOBUFS, EPIPE, ECONNRESET, ETIMEDOUT, EPERM }[Next(6)] : 0;
        RaceWindow.AnswerHook = (op, result, flags) =>
            op == StreamOp.Accept || (flags & 3) != 0 || (op == StreamOp.Receive && result > 0) // more of it comes, or there are bytes in it: the kernel says no such thing
            || !Fails() ? result : -new[] { ENOMEM, EIO, ECONNRESET, ETIMEDOUT }[Next(4)];

        int right = 0, cut = 0;
        await Task.WhenAll(Enumerable.Range(0, Clients).Select(c => Task.Run(async () =>
        {
            var its = new Random(seed * 1000 + c);
            for (int round = 0; round < 60; round++)
            {
                using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                var sent = new byte[its.Next(3) == 0 ? its.Next(300_000) : 1 + its.Next(5_000)];
                its.NextBytes(sent);
                var received = new MemoryStream();
                try
                {
                    await client.ConnectAsync(listener.Address).WaitAsync(s_guard);
                    Task sending = Task.Run(async () =>
                    {
                        for (int at = 0; at < sent.Length;)
                            at += await client.SendAsync(sent.AsMemory(at));
                        client.Shutdown(SocketShutdown.Send);
                    });
                    var buffer = new byte[32 * 1024];
                    for (int n; (n = await client.ReceiveAsync(buffer).WaitAsync(s_guard)) > 0;)
                        received.Write(buffer, 0, n);
                    await sending.WaitAsync(s_guard);
                }
                catch (SocketException)
                {
                    // It was cut
                }

                byte[] got = received.ToArray();
                Assert.True(sent.AsSpan().StartsWith(got), "Bytes that are not its own");
                Interlocked.Increment(ref got.Length == sent.Length ? ref right : ref cut);
            }
        }))).WaitAsync(TimeSpan.FromSeconds(60));
        Heal();
        Assert.True(failed > 50 && right > 0, $"{failed} failures, {right} right, {cut} cut");

        // Nothing failed for good, and nothing is left
        using (var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))
        {
            await client.ConnectAsync(listener.Address).WaitAsync(s_guard);
            await client.SendAsync("still there"u8.ToArray());
            var buffer = new byte[100];
            Assert.Equal(11, await client.ReceiveAsync(buffer).WaitAsync(s_guard));
        }

        await Until(() => ((RingListener)listener).Carried.All(static n => n == 0), "Connections that ended still count");
        await Task.WhenAll(serving).WaitAsync(s_guard);
        await listener.UnbindAsync();
        await accepting.WaitAsync(s_guard);
    }

    /// <summary>
    /// The peer has reset the connection, and a send is the first to be told. Who reads sees a client that left, as when the receive is told first: it had an exception, for the same thing.
    /// </summary>
    [UringTheory]
    [InlineData(ECONNRESET, false)]
    [InlineData(ECONNRESET, true)]
    [InlineData(EPIPE, false)]
    [InlineData(EPIPE, true)]
    public async Task A_reset_that_a_send_is_told_of_is_read_as_an_end(int error, bool onRing)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await client.ConnectAsync(listener.Address);
        IRingConnection server = (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        RaceWindow.AnswerHook = (op, result, _) => op == StreamOp.Send ? -error : result;
        RaceWindow.CallHook = () => error; // the ring may send what another thread writes
        await client.SendAsync("asked"u8.ToArray());
        ReadResult read = await server.Input.ReadAsync().AsTask().WaitAsync(s_guard);
        server.Input.AdvanceTo(read.Buffer.End);
        Task<ReadResult> reading = server.Input.ReadAsync().AsTask();
        if (onRing)
        {
            var written = new TaskCompletionSource<bool>();
            Assert.True(((RingConnection)server).Ring.TryPost(new OnRing(() => written.SetResult(Write()))));
            await written.Task.WaitAsync(s_guard);
        }
        else
        {
            Write();
        }

        read = await reading.WaitAsync(s_guard);
        Assert.True(read.IsCompleted && read.Buffer.IsEmpty);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);

        bool Write()
        {
            server.Output.Write("answer"u8);
            _ = server.Output.FlushAsync();
            return true;
        }
    }

    /// <summary>
    /// A connection is asked to live on another ring, which nobody wakes its own for, then to do something that does not wait: the ring slept on until something else woke it, for up to a second.
    /// </summary>
    [UringTheory]
    [InlineData(false)]
    [InlineData(true)] // it is asked before the connection is posted for the first
    public async Task What_is_asked_of_a_connection_that_is_to_move_does_not_wait(bool inBetween)
    {
        const int Rounds = 10;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        var took = TimeSpan.Zero;
        for (int round = 0; round < Rounds; round++)
        {
            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await client.ConnectAsync(listener.Address);
            var server = (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
            await Task.Delay(20);
            await Until(() => server.Ring.IsAsleep, "The ring does not sleep");
            RingThread other = pool.CodeRings.First(r => r != server.Ring);
            long start = System.Diagnostics.Stopwatch.GetTimestamp();
            if (inBetween)
            {
                RaceWindow.Hook = site =>
                {
                    if (site != RaceWindow.AskedQuietly)
                        return;
                    RaceWindow.Hook = null;
                    ((IRingConnection)server).Abort("enough");
                    SpinWait.SpinUntil(() => false, 5); // the ring that this woke finds nothing, and sleeps again
                };
                server.MoveTo(other);
            }
            else
            {
                server.MoveTo(other);
                ((IRingConnection)server).Abort("enough");
            }

            await server.EndedForServer.WaitAsync(s_guard);
            took += System.Diagnostics.Stopwatch.GetElapsedTime(start);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }

        Assert.True(took < TimeSpan.FromSeconds(2), $"{Rounds} connections took {took.TotalSeconds:n1} s to end"); // a second each, before
    }

    /// <summary>
    /// A connection is on its way to another ring as something is asked of it, twice. What had been asked was taken out before its new ring had it: whoever asked next posted it there by himself, that ring ended a
    /// connection that it did not know, and the process with it.
    /// </summary>
    [UringFact]
    public async Task What_is_asked_of_a_connection_on_its_way_waits_until_it_is_there()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        for (int round = 0; round < 20; round++)
        {
            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await client.ConnectAsync(listener.Address);
            var server = (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
            await Task.Delay(5);
            RingThread from = server.Ring, to = pool.CodeRings.First(r => r != from);
            int sentOn = 0;
            RaceWindow.Hook = site =>
            {
                if (site == RaceWindow.ConnectionLeaving)
                {
                    Task.Run(server.AskRead).Wait(); // from another thread: that posts it to the ring that it leaves
                }
                else if (site == RaceWindow.ConnectionSentOn && Interlocked.Increment(ref sentOn) == 1)
                {
                    ((IRingConnection)server).Abort("enough");
                    SpinWait.SpinUntil(() => false, 2); // the other ring has the time to see to it
                }
            };
            Task moving = Task.Run(() => server.MoveTo(to));
            await server.EndedForServer.WaitAsync(s_guard);
            await moving;
            RaceWindow.Hook = null;
            Assert.Equal(1, sentOn);
            Assert.Same(to, server.Ring);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }

        await Until(() => ((RingListener)listener).Carried.All(static n => n == 0), "Connections that ended still count");
    }

    /// <summary>
    /// The pool stops as a connection is about to leave a ring for another, that has stopped. It ends there, with whatever waits for it: a writer, which had left the rest to the ring, a reader.
    /// </summary>
    [UringTheory]
    [InlineData("nobody")]
    [InlineData("writer")]
    [InlineData("reader")]
    [InlineData("writer, later")]
    public async Task A_connection_whose_next_ring_has_stopped_ends(string waits)
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await client.ConnectAsync(listener.Address);
        var server = (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        await Task.Delay(20);
        RingThread to = pool.CodeRing(server.Ring == pool.CodeRing(0) ? 1 : 0);
        Task waiting = Task.CompletedTask;
        RaceWindow.Hook = site =>
        {
            if (site != RaceWindow.ConnectionLeaving)
                return;
            RaceWindow.Hook = null;
            to.Stop();
            Assert.True(SpinWait.SpinUntil(() => to.Exited.IsCompleted, s_guard));
            if (waits is "writer" or "reader") // from another thread, that asks the ring which the connection is leaving
                Task.Run(() => { waiting = Begin(); }).Wait();
        };
        server.MoveTo(to);
        await Until(() => server.Reason is not null, "The connection is not told that its ring has stopped");
        if (waits == "writer, later")
            waiting = Begin();
        await Task.WhenAny(waiting, Task.Delay(s_guard));
        Assert.True(waiting.IsCompleted, "Who waits for the connection waits for good");
        _ = waiting.Exception; // a read fails, and a flush says that the connection is over
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);

        await listener.DisposeAsync().AsTask().WaitAsync(s_guard);
        await pool.DisposeAsync();

        Task Begin() => waits == "reader" ? server.ReadIntoAsync(new byte[1000]).AsTask() : server.WriteLentAsync(new byte[32 << 20]).AsTask(); // the client takes nothing
    }

    /// <summary>Bytes come as the reader's wait is taken from it, and the connection is disposed of in between: they were given to a reader that had put back all that it had, and the ring never got its buffer again.</summary>
    [UringFact]
    public async Task What_comes_as_a_connection_is_disposed_of_goes_back_to_its_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        for (int round = 0; round < 300; round++) // more than a ring has buffers
        {
            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await client.ConnectAsync(listener.Address);
            var server = (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
            Task reading = server.Input.ReadAsync().AsTask();
            Task disposing = Task.CompletedTask;
            RaceWindow.Hook = site =>
            {
                if (site != RaceWindow.ReaderFound)
                    return;
                RaceWindow.Hook = null;
                Task.Run(() => { disposing = server.DisposeAsync().AsTask(); }).Wait();
            };
            await client.SendAsync(new byte[40_000]);
            await Assert.ThrowsAsync<InvalidOperationException>(() => reading.WaitAsync(s_guard));
            await disposing.WaitAsync(s_guard);
        }

        ReceiveBuffers buffers = pool.CodeRings.First().ReceiveBuffers!;
        Assert.InRange(buffers.Bytes, 0, 64L * 64 * 1024); // 16 MB, and nothing left to receive into, before
    }

    /// <summary>
    /// A server answers each client from one buffer, that it writes over as soon as an answer ended, and gives some answers up. Whatever fails, and whenever, no client gets a byte that is not of its answer.
    /// </summary>
    [UringTheory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task Memory_that_came_back_is_never_sent(int seed)
    {
        const int Clients = 12, OneIn = 40, Most = 12 << 20; // the kernel takes 2.6 MiB of a local connection at once
        await using var pool = new RingPool(new RingPoolOptions { Rings = 3 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        var serving = new ConcurrentBag<Task>();
        int random = seed, failed = 0, givenUp = 0;
        Task accepting = Task.Run(async () =>
        {
            while (await listener.AcceptAsync() is { } connection)
                serving.Add(AnswerAsync(connection));
        });

        int Next(int below) => (int)((uint)Interlocked.Add(ref random, 0x61C88647) * 2654435761u >> 8) % below;
        bool Fails() => Next(OneIn) == 0 && Interlocked.Increment(ref failed) > 0;
        RaceWindow.RefusesHook = _ => Fails();
        RaceWindow.CallHook = () => Fails() ? new[] { ENOMEM, EPIPE, ECONNRESET, ETIMEDOUT }[Next(4)] : 0;
        RaceWindow.AnswerHook = (op, result, flags) => op == StreamOp.Accept || (flags & 3) != 0 || (op == StreamOp.Receive && result > 0) || !Fails() ? result : -new[] { ENOMEM, EIO, ECONNRESET }[Next(3)];

        int right = 0, cut = 0;
        await Task.WhenAll(Enumerable.Range(0, Clients).Select(c => Task.Run(async () =>
        {
            var its = new Random(seed * 1000 + c);
            var buffer = new byte[256 * 1024];
            for (int round = 0; round < 8; round++)
            {
                using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                try
                {
                    await client.ConnectAsync(listener.Address).WaitAsync(s_guard);
                    for (int answer = 0; answer < 4; answer++)
                    {
                        byte what = (byte)(1 + its.Next(250));
                        int size = its.Next(3) == 0 ? its.Next(200_000) : its.Next(Most);
                        await client.SendAsync(new[] { what, (byte)size, (byte)(size >> 8), (byte)(size >> 16) });
                        for (int left = size; left > 0;)
                        {
                            int n = await client.ReceiveAsync(buffer.AsMemory(0, Math.Min(left, buffer.Length))).AsTask().WaitAsync(s_guard);
                            if (n == 0)
                                throw new SocketException(ECONNRESET);
                            Assert.Equal(-1, buffer.AsSpan(0, n).IndexOfAnyExcept(what));
                            left -= n;
                        }

                        Interlocked.Increment(ref right);
                    }
                }
                catch (SocketException)
                {
                    Interlocked.Increment(ref cut);
                }
            }
        }))).WaitAsync(TimeSpan.FromSeconds(60));
        Heal();
        Assert.True(failed > 10 && givenUp > 0 && right > 0 && cut > 0, $"{failed} failures, {givenUp} given up, {right} right, {cut} cut");
        await Until(() => ((RingListener)listener).Carried.All(static n => n == 0), "Connections that ended still count");
        await Task.WhenAll(serving).WaitAsync(s_guard);
        await listener.UnbindAsync();
        await accepting.WaitAsync(s_guard);

        async Task AnswerAsync(IRingConnection connection)
        {
            const byte Later = 0xFF; // nobody asks for it
            var its = new byte[Most];
            await using (connection)
            {
                try
                {
                    while (true)
                    {
                        ReadResult read = await connection.Input.ReadAsync();
                        if (read.Buffer.Length < 4)
                        {
                            connection.Input.AdvanceTo(read.Buffer.Start, read.Buffer.End);
                            if (read.IsCompleted)
                                return;
                            continue;
                        }

                        var asked = new byte[4];
                        read.Buffer.Slice(0, 4).CopyTo(asked);
                        connection.Input.AdvanceTo(read.Buffer.GetPosition(4));
                        Memory<byte> answer = its.AsMemory(0, asked[1] | (asked[2] << 8) | (asked[3] << 16));
                        answer.Span.Fill(asked[0]);
                        int half = answer.Length / 2;
                        using var token = new CancellationTokenSource();
                        ValueTask<FlushResult> writing = Next(2) == 0 ? connection.WriteLentAsync(answer, token.Token) : connection.WriteLentAsync([answer[..half], answer[half..]], token.Token);
                        if (Next(12) == 0)
                            await token.CancelAsync();
                        try
                        {
                            if ((await writing).IsCompleted)
                                return;
                        }
                        catch (OperationCanceledException)
                        {
                            Interlocked.Increment(ref givenUp);
                            return;
                        }
                        finally
                        {
                            answer.Span.Fill(Later);
                        }
                    }
                }
                catch (Exception e) when (e is IOException or OperationCanceledException)
                {
                    // What failed
                }
            }
        }
    }

    /// <summary>
    /// The kernel does not find an operation that it is asked to end when that one is between two tries, and says so. It is asked again: a connection that was cut, an address that was left, waited for good.
    /// </summary>
    [UringTheory]
    [InlineData("receive")]
    [InlineData("room")]
    [InlineData("accept")]
    [InlineData("datagrams")]
    public async Task What_the_kernel_misses_is_ended_all_the_same(string what)
    {
        StreamOp op = what switch { "room" => StreamOp.Room, "accept" => StreamOp.Accept, _ => StreamOp.Receive };
        int missed = 0;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        var transport = new RingTransport(new RingTransportOptions { Pool = pool });
        if (what == "datagrams")
        {
            IRingDatagramEndpoint endpoint = transport.Bind(new IPEndPoint(IPAddress.Loopback, 0), new Answers(1, 1, onRing: true));
            await Task.Delay(20); // it receives
            RaceWindow.MissesHook = Misses;
            await endpoint.DisposeAsync().AsTask().WaitAsync(s_guard);
        }
        else
        {
            await using IRingListener listener = transport.Listen(new IPEndPoint(IPAddress.Loopback, 0));
            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await client.ConnectAsync(listener.Address);
            var server = (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
            Task<FlushResult> writing = what == "room" ? server.WriteLentAsync(new byte[32 << 20]).AsTask() : Task.FromResult(default(FlushResult)); // the client takes nothing
            await Task.Delay(20);
            RaceWindow.MissesHook = Misses;
            if (what == "accept")
                await listener.UnbindAsync().AsTask().WaitAsync(s_guard);
            ((IRingConnection)server).Abort("enough");
            await writing.WaitAsync(s_guard);
            await server.EndedForServer.WaitAsync(s_guard);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }

        Assert.True(missed >= 3, $"It missed {missed}");

        bool Misses(StreamOp asked) => asked == op && ++missed <= 3;
    }

    /// <summary>The kernel takes nothing more as it is asked to end an operation: it is out of memory. It is asked again. What was to end waited for its client for good, and so did the stop of the pool.</summary>
    [UringTheory]
    [InlineData("receive")]
    [InlineData("room")]
    [InlineData("accept")]
    [InlineData("pool")]
    public async Task What_the_kernel_refuses_to_end_is_ended_later(string what)
    {
        int refused = 0;
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await client.ConnectAsync(listener.Address);
        var server = (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        Task<FlushResult> writing = what == "room" ? server.WriteLentAsync(new byte[32 << 20]).AsTask() : Task.FromResult(default(FlushResult)); // the client takes nothing
        await Task.Delay(20);
        long start = Environment.TickCount64;
        RaceWindow.RefusesHook = op => refused < 20 && op != StreamOp.Connect && ++refused > 0; // all that is asked from here on is to end something
        if (what == "accept")
            await listener.UnbindAsync().AsTask().WaitAsync(s_guard);
        else if (what == "pool")
            await pool.DisposeAsync().AsTask().WaitAsync(s_guard);
        else
            ((IRingConnection)server).Abort("enough");
        await writing.WaitAsync(s_guard);
        if (what != "accept")
            await server.EndedForServer.WaitAsync(s_guard);
        Assert.Equal(20, refused);
        Assert.InRange(Environment.TickCount64 - start, 0, 900); // the ring does not sleep on it for its whole second each time
        RaceWindow.RefusesHook = null;
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        await listener.DisposeAsync().AsTask().WaitAsync(s_guard);
        await pool.DisposeAsync();
    }

    /// <summary>An operation that has ended, or never was, is not asked to end: the kernel, which finds none, would be asked again for good.</summary>
    [UringFact]
    public async Task What_has_ended_is_not_asked_to_end()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await client.ConnectAsync(listener.Address);
        var server = (RingConnection)(await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        int asked = 0;
        RaceWindow.MissesHook = _ => ++asked < 0;
        var stream = new Awaits(server.Ring, (int)client.SafeHandle.DangerousGetHandle());
        Assert.True(server.Ring.TryPost(new OnRing(stream.Begin)));
        Assert.Equal((false, false, 0), await stream.Done.WaitAsync(s_guard)); // it was asked nothing, for an operation that never was, nor for one whose completion had come
        await Task.Delay(50);
        Assert.Equal(0, asked);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);

        // and one that ends by itself as it is asked to
        asked = 0;
        stream = new Awaits(server.Ring, (int)client.SafeHandle.DangerousGetHandle()) { AsksAtOnce = true };
        Assert.True(server.Ring.TryPost(new OnRing(stream.Begin)));
        await stream.Done.WaitAsync(s_guard);
        await Task.Delay(50);
        Assert.InRange(asked, 0, 2);
    }

    /// <summary>Awaits room in a socket that has some: it ends at once.</summary>
    private sealed class Awaits(RingThread ring, int descriptor) : IRingStream
    {
        private readonly TaskCompletionSource<(bool, bool, int)> _done = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _id;
        private bool _before;

        public bool AsksAtOnce { get; init; }

        public Task<(bool Before, bool After, int Result)> Done => _done.Task;

        public void Begin()
        {
            _id = ring.AddStream(this);
            _before = ring.Uring!.Cancel(_id, StreamOp.Room);
            Assert.True(ring.Uring!.AwaitRoom(descriptor, _id));
            if (AsksAtOnce)
                ring.Uring!.Cancel(_id, StreamOp.Room);
        }

        public void Completed(StreamOp op, int result, uint flags)
        {
            bool after = ring.Uring!.Cancel(_id, StreamOp.Room);
            ring.RemoveStream(_id);
            _done.SetResult((_before, after, Math.Min(result, 0)));
        }

        public void RingStopping()
        {
        }
    }

    /// <summary>
    /// A server receives what each client sends into one buffer, that it takes for something else as soon as a read ended, and gives some reads up. Whatever fails, and whenever, every byte that it gets is that client's, in
    /// its place, and nothing is written there afterwards.
    /// </summary>
    [UringTheory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task Nothing_is_written_to_memory_that_came_back(int seed)
    {
        const int Clients = 12, OneIn = 40, Most = 3 << 20;
        const byte Later = 0xFF;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 3 });
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        var serving = new ConcurrentBag<Task>();
        int random = seed, failed = 0, givenUp = 0, right = 0, wrong = 0;
        Task accepting = Task.Run(async () =>
        {
            while (await listener.AcceptAsync() is { } connection)
                serving.Add(TakeAsync(connection));
        });

        int Next(int below) => (int)((uint)Interlocked.Add(ref random, 0x61C88647) * 2654435761u >> 8) % below;
        bool Fails() => Next(OneIn) == 0 && Interlocked.Increment(ref failed) > 0;
        RaceWindow.RefusesHook = _ => Fails();
        RaceWindow.MissesHook = _ => Next(3) == 0;
        RaceWindow.AnswerHook = (op, result, flags) => op == StreamOp.Accept || (flags & 3) != 0 || (op == StreamOp.Receive && result > 0) || !Fails() ? result : -new[] { ENOMEM, EIO, ECONNRESET }[Next(3)];

        await Task.WhenAll(Enumerable.Range(0, Clients).Select(c => Task.Run(async () =>
        {
            var its = new Random(seed * 1000 + c);
            byte[] all = new byte[12 << 20];
            for (int round = 0; round < 8; round++)
            {
                byte first = (byte)its.Next(251);
                for (int i = 0; i < all.Length; i++)
                    all[i] = (byte)((first + i) % 251); // each byte says where it belongs
                using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                try
                {
                    await client.ConnectAsync(listener.Address).WaitAsync(s_guard);
                    for (int at = 0; at < all.Length;)
                    {
                        at += await client.SendAsync(all.AsMemory(at, Math.Min(all.Length - at, 1 + its.Next(400_000)))).AsTask().WaitAsync(s_guard);
                        if (its.Next(8) == 0)
                            await Task.Delay(1);
                    }

                    client.Shutdown(SocketShutdown.Send);
                    await client.ReceiveAsync(new byte[1]).WaitAsync(s_guard); // until the server is done with it
                }
                catch (SocketException)
                {
                    // It was cut
                }
            }
        }))).WaitAsync(TimeSpan.FromSeconds(60));
        Heal();
        Assert.Equal(0, wrong);
        Assert.True(failed > 5 && givenUp > 5 && right > 20, $"{failed} failures, {givenUp} given up, {right} right");
        await Until(() => ((RingListener)listener).Carried.All(static n => n == 0), "Connections that ended still count");
        await Task.WhenAll(serving).WaitAsync(s_guard);
        await listener.UnbindAsync();
        await accepting.WaitAsync(s_guard);

        async Task TakeAsync(IRingConnection connection)
        {
            var its = new byte[Most];
            long at = 0;
            int first = -1;
            await using (connection)
            {
                try
                {
                    while (true)
                    {
                        Assert.Equal(-1, its.AsSpan().IndexOfAnyExcept((byte)0, Later)); // since the last read ended
                        int length = 1 + Next(Next(3) == 0 ? 100_000 : Most), count;
                        using var token = new CancellationTokenSource();
                        ValueTask<int> reading = connection.ReadIntoAsync(its.AsMemory(0, length), token.Token);
                        if (Next(6) == 0)
                            await token.CancelAsync();
                        try
                        {
                            count = await reading;
                        }
                        catch (OperationCanceledException) when (token.IsCancellationRequested)
                        {
                            Interlocked.Increment(ref givenUp);
                            its.AsSpan().Fill(Later);
                            continue;
                        }

                        if (count > 0 && first < 0)
                            first = its[0];
                        for (int i = 0; i < count; i++)
                        {
                            if (its[i] != (byte)((first + at + i) % 251))
                            {
                                Interlocked.Increment(ref wrong);
                                return;
                            }
                        }

                        at += count;
                        its.AsSpan().Fill(Later);
                        if (count < length)
                            return;
                        Interlocked.Increment(ref right);
                    }
                }
                catch (Exception e) when (e is IOException or OperationCanceledException)
                {
                    // What failed
                }
            }
        }
    }

    /// <summary>The kernel has no memory for the operation that accepts: it is said, and asked again.</summary>
    [UringFact]
    public async Task A_server_that_could_not_accept_does_again()
    {
        int refused = 0;
        var said = new ConcurrentQueue<Exception>();
        RaceWindow.RefusesHook = op => op == StreamOp.Accept && Interlocked.Increment(ref refused) <= 3;
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Failed = said.Enqueue }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await client.ConnectAsync(listener.Address);
        await using IRingConnection server = (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        Assert.Equal(4, refused);
        await Until(() => said.Count == 3, "It was not said each time");
        Assert.All(said, e => Assert.Contains("could not be accepted", e.Message, StringComparison.Ordinal));
    }

    /// <summary>The code of a connection blocks its ring, and the others that live there with it: the server is told, once, for as long as that lasts.</summary>
    [UringFact]
    public async Task A_server_is_told_of_the_code_that_holds_a_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        var said = new ConcurrentQueue<Exception>();
        using var release = new ManualResetEventSlim();
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool, Failed = said.Enqueue }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await client.ConnectAsync(listener.Address);
        await using IRingConnection server = (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        Task holds = Holds();
        try
        {
            await client.SendAsync(new byte[1]);
            await Until(() => !said.IsEmpty, "It is not told");
            await Task.Delay(1200); // the other ring sleeps, and looks once a second
            Assert.Contains("and still does", Assert.IsType<TimeoutException>(Assert.Single(said)).Message, StringComparison.Ordinal);
        }
        finally
        {
            release.Set();
        }

        await holds.WaitAsync(s_guard);
        await Task.Delay(100);
        Assert.Single(said); // once, and not again as it returns

        async Task Holds()
        {
            await server.Input.ReadAsync();
            Assert.NotNull(RingThread.Current);
            release.Wait(s_guard);
        }
    }

    /// <summary>The kernel does not watch for room in the socket of a slow client: its connection ends, and does not wait for what nobody will tell.</summary>
    [UringTheory]
    [InlineData(true)]  // refused as it is asked
    [InlineData(false)] // or later
    public async Task A_connection_whose_room_nobody_tells_ends(bool atOnce)
    {
        if (atOnce)
            RaceWindow.RefusesHook = static op => op == StreamOp.Room;
        else
            RaceWindow.AnswerHook = static (op, result, _) => op == StreamOp.Room ? -ENOMEM : result;
        await using IRingListener listener = new RingTransport().Listen(new IPEndPoint(IPAddress.Loopback, 0));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await client.ConnectAsync(listener.Address);
        IRingConnection server = (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        Task reading = atOnce ? Task.CompletedTask : Task.Run(async () => // slowly: the kernel tells of the room that this makes, and is made to say something else
        {
            var buffer = new byte[1 << 20];
            try
            {
                while (await client.ReceiveAsync(buffer) > 0)
                    await Task.Delay(20);
            }
            catch (SocketException)
            {
                // It was cut
            }
        });
        await Task.Run(async () => // it sends by itself, and the ring only what finds no room
        {
            for (int i = 0; i < 40; i++)
            {
                server.Output.Write(new byte[1 << 20]);
                if ((await server.Output.FlushAsync().AsTask().WaitAsync(s_guard)).IsCompleted)
                    return;
            }

            Assert.Fail("The connection goes on");
        });
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        await reading.WaitAsync(s_guard);
        Assert.True(server.Closed.IsCancellationRequested);
    }

    private static async Task EchoAsync(IRingConnection connection)
    {
        await using (connection)
        {
            try
            {
                while (true)
                {
                    ReadResult read = await connection.Input.ReadAsync();
                    foreach (ReadOnlyMemory<byte> piece in read.Buffer)
                        connection.Output.Write(piece.Span);
                    connection.Input.AdvanceTo(read.Buffer.End);
                    if ((await connection.Output.FlushAsync()).IsCompleted || read.IsCompleted)
                        return;
                }
            }
            catch (IOException)
            {
                // What failed
            }
        }
    }

    // ---- Datagrams --------------------------------------------------------------------------------------------

    /// <summary>Answers each datagram with several, from the ring or from elsewhere.</summary>
    private sealed class Answers(int count, int size, bool onRing, bool isGiven = true) : IRingDatagramReceiver
    {
        public volatile RingDatagramPort? Port;

        public static byte Sample(int at) => (byte)(at * 7);

        public void Receive(RingDatagramPort port, Span<byte> datagrams, int each, RingDatagramMark mark, in RingDatagramPath from)
        {
            Port = port;
            RingDatagramPath to = from;
            if (onRing)
                Answer(port, to);
            else
                _ = Task.Run(() => Answer(port, to));
        }

        private void Answer(RingDatagramPort port, in RingDatagramPath to)
        {
            var all = new byte[count * size];
            for (int i = 0; i < all.Length; i++)
                all[i] = Sample(i);
            if (isGiven)
                port.Send(new Made(all), all.Length, size, to, RingDatagramMark.None);
            else
                Assert.Equal(all.Length, port.Send(all, size, to));
        }

        private sealed class Made(byte[] bytes) : System.Buffers.IMemoryOwner<byte>
        {
            public Memory<byte> Memory => bytes;

            public void Dispose()
            {
            }
        }

        public void EndReceive(RingDatagramPort port)
        {
        }
    }

    private static async Task AssertAnswered(Socket client, int count, int size)
    {
        var buffer = new byte[65_536];
        await client.SendAsync(new byte[1]);
        for (int d = 0; d < count; d++)
        {
            Assert.Equal(size, await client.ReceiveAsync(buffer).WaitAsync(s_guard));
            for (int i = 0; i < size; i++)
                Assert.Equal(Answers.Sample(d * size + i), buffer[i]);
        }
    }

    private static (IRingDatagramEndpoint Endpoint, Socket Client, ConcurrentQueue<Exception> Said) Bind(IRingDatagramReceiver receiver)
    {
        var said = new ConcurrentQueue<Exception>();
        IRingDatagramEndpoint endpoint = new RingTransport(new RingTransportOptions { MaxDatagramPorts = 1, Failed = said.Enqueue }).Bind(new IPEndPoint(IPAddress.Loopback, 0), receiver);
        var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        client.Connect(endpoint.Address);
        return (endpoint, client, said);
    }

    /// <summary>A card that cuts no datagrams says EIO: they leave one by one, those too, and nobody asks it again.</summary>
    [UringTheory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task Datagrams_leave_one_by_one_through_a_card_that_does_not_cut_them(bool onRing, bool isGiven)
    {
        bool byRing = onRing && isGiven;
        var receiver = new Answers(5, 1000, onRing, isGiven);
        (IRingDatagramEndpoint endpoint, Socket client, ConcurrentQueue<Exception> said) = Bind(receiver);
        await using IRingDatagramEndpoint _ = endpoint;
        using Socket __ = client;
        await AssertAnswered(client, 5, 1000);
        Assert.True(receiver.Port!.SendsTogether);
        int failures = 0, calls = 0;
        if (byRing)
            RaceWindow.AnswerHook = (op, result, _) => op == StreamOp.Send && Interlocked.Increment(ref failures) == 1 ? -EIO : result;
        else
            RaceWindow.CallHook = () => Interlocked.Increment(ref calls) == 1 ? EIO : 0;
        await client.SendAsync(new byte[1]);
        var buffer = new byte[2000];
        for (int d = 0; d < (byRing ? 10 : 5); d++) // from the ring they had left already, whatever the kernel is made to say
            Assert.Equal(1000, await client.ReceiveAsync(buffer).WaitAsync(s_guard));
        Heal();
        Assert.False(receiver.Port!.SendsTogether);
        await AssertAnswered(client, 5, 1000);
        Assert.Empty(said); // it is no failure of the server's
    }

    /// <summary>The socket is full for who sends from another thread: the ring waits until it is not, and what was given to it leaves.</summary>
    [UringFact]
    public async Task What_finds_no_room_in_the_socket_leaves_by_the_ring()
    {
        var receiver = new Answers(1, 1200, onRing: false);
        (IRingDatagramEndpoint endpoint, Socket client, ConcurrentQueue<Exception> said) = Bind(receiver);
        await using IRingDatagramEndpoint _ = endpoint;
        using Socket __ = client;
        RaceWindow.CallHook = () => EAGAIN;
        for (int i = 0; i < 20; i++)
            await AssertAnswered(client, 1, 1200);
        Assert.Empty(said);
    }

    /// <summary>A port that cannot receive for a moment says so, and does again.</summary>
    [UringTheory]
    [InlineData("buffers")]
    [InlineData("operation")]
    [InlineData("answer")]
    public async Task A_port_that_could_not_receive_does_again(string what)
    {
        int refused = 0;
        bool Refuses() => Interlocked.Increment(ref refused) <= 3;
        if (what == "buffers")
            RaceWindow.BuffersHook = Refuses;
        else if (what == "operation")
            RaceWindow.RefusesHook = op => op == StreamOp.Receive && Refuses();
        var receiver = new Answers(1, 100, onRing: true);
        (IRingDatagramEndpoint endpoint, Socket client, ConcurrentQueue<Exception> said) = Bind(receiver);
        await using IRingDatagramEndpoint _ = endpoint;
        using Socket __ = client;
        if (what == "answer")
        {
            await AssertAnswered(client, 1, 100);
            RaceWindow.AnswerHook = (op, result, flags) => op == StreamOp.Receive && (flags & 2) == 0 && Refuses() ? -ENOMEM : result;
            receiver.Port!.StopReceiving();
        }

        await Until(() => Volatile.Read(ref refused) > (what == "answer" ? 0 : 3), "It did not try again");
        Heal();
        await AssertAnswered(client, 1, 100);
        if (what != "operation")
            Assert.All(said, e => Assert.Contains("Trying again in 100 ms", Assert.IsType<IOException>(e).Message, StringComparison.Ordinal));
        Assert.Equal(what != "operation", !said.IsEmpty);
    }
}
