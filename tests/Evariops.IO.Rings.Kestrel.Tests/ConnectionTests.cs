using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;
using static Evariops.IO.Rings.Kestrel.Tests.Served;
using static Evariops.IO.Rings.Kestrel.Tests.Wire;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>
/// A connection as Kestrel and its middleware use it, without HTTP: its reader and its writer keep the contract of a
/// System.IO.Pipelines pipe, which everything above them was written for.
/// </summary>
public class ConnectionTests
{
    /// <summary>One accepted connection, and its client.</summary>
    internal sealed class Pair : IAsyncDisposable
    {
        public required RingPool Pool;
        public required IConnectionListener Listener;
        public required ConnectionContext Server;
        public required Socket Client;

        public PipeReader Input => Server.Transport.Input;

        public PipeWriter Output => Server.Transport.Output;

        public static async Task<Pair> Make(Action<RingKestrelOptions>? configure = null)
        {
            var pool = new RingPool(new RingPoolOptions { Rings = 1 });
            IConnectionListener listener = await Listen(pool, configure);
            // Of IPv4, as the listener: where the machine has IPv6, a socket of no given family gives its own address as ::ffff:127.0.0.1
            var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            await client.ConnectAsync(listener.EndPoint);
            ConnectionContext? server = await listener.AcceptAsync().AsTask().WaitAsync(Guard);
            return new Pair { Pool = pool, Listener = listener, Server = server!, Client = client };
        }

        public static async Task<IConnectionListener> Listen(RingPool pool, Action<RingKestrelOptions>? configure = null)
        {
            var builder = new HostBuilderWithRings(pool, configure);
            var factory = (RingTransportFactory)builder.Services.GetServices<IConnectionListenerFactory>().Last();
            var any = new IPEndPoint(IPAddress.Loopback, 0);
            Assert.True(factory.CanBind(any));
            return await factory.BindAsync(any);
        }

        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            await Server.DisposeAsync().AsTask().WaitAsync(Guard);
            await Listener.DisposeAsync().AsTask().WaitAsync(Guard);
            await Pool.DisposeAsync().AsTask().WaitAsync(Guard);
        }
    }

    private sealed class HostBuilderWithRings
    {
        public readonly IServiceProvider Services;

        public HostBuilderWithRings(RingPool pool, Action<RingKestrelOptions>? configure)
        {
            var host = Microsoft.AspNetCore.Builder.WebApplication.CreateEmptyBuilder(new Microsoft.AspNetCore.Builder.WebApplicationOptions());
            host.WebHost.UseKestrelCore();
            host.WebHost.UseRings(o =>
            {
                o.Pool = pool;
                configure?.Invoke(o);
            });
            Services = host.Build().Services;
        }
    }

    private static string Text(ReadOnlySequence<byte> bytes) => Encoding.ASCII.GetString(bytes.ToArray());

    // ---- The reader ------------------------------------------------------------------------------------------

    [RingsFact]
    public async Task What_was_examined_and_not_consumed_comes_back_with_what_follows()
    {
        await using Pair pair = await Pair.Make();
        await pair.Client.Write("abc");
        ReadResult read = await pair.Input.ReadAsync().AsTask().WaitAsync(Guard);
        Assert.Equal("abc", Text(read.Buffer));
        pair.Input.AdvanceTo(read.Buffer.GetPosition(1), read.Buffer.End); // wants more than "bc"
        Assert.False(pair.Input.TryRead(out _));
        Task<ReadResult> next = pair.Input.ReadAsync().AsTask();
        await Task.Delay(20);
        Assert.False(next.IsCompleted);
        await pair.Client.Write("def");
        read = await next.WaitAsync(Guard);
        Assert.Equal("bcdef", Text(read.Buffer));

        // Looked at in part only: the rest is news, a read has it at once
        pair.Input.AdvanceTo(read.Buffer.Start, read.Buffer.GetPosition(2));
        Assert.True(pair.Input.TryRead(out read));
        Assert.Equal("bcdef", Text(read.Buffer));
        pair.Input.AdvanceTo(read.Buffer.End);
    }

    // The bytes a waiting reader kept are copied out of the ring's buffers, and what follows is appended there: whatever is
    // consumed in between, positions and bytes stay right
    [RingsFact]
    public async Task A_reader_that_consumes_a_little_at_a_time_loses_nothing()
    {
        await using Pair pair = await Pair.Make();
        byte[] sent = Bytes(400_000);
        Task sending = Task.Run(async () =>
        {
            var random = new Random(3);
            for (int at = 0; at < sent.Length;)
            {
                int n = Math.Min(random.Next(1, 3000), sent.Length - at);
                await pair.Client.Write(sent.AsMemory(at, n));
                at += n;
            }

            pair.Client.Shutdown(SocketShutdown.Send);
        });
        var got = new List<byte>();
        var choice = new Random(4);
        while (true)
        {
            ReadResult read = await pair.Input.ReadAsync().AsTask().WaitAsync(Guard);
            long length = read.Buffer.Length;
            long take = read.IsCompleted ? length : choice.NextInt64(0, length + 1);
            got.AddRange(read.Buffer.Slice(0, take).ToArray());
            pair.Input.AdvanceTo(read.Buffer.GetPosition(take), choice.Next(3) == 0 ? read.Buffer.GetPosition(take) : read.Buffer.End);
            if (read.IsCompleted)
                break;
        }

        await sending;
        Same(sent, [.. got]);
    }

    [RingsFact]
    public async Task A_read_ends_when_it_is_cancelled_and_the_next_one_reads()
    {
        await using Pair pair = await Pair.Make();
        for (int i = 0; i < 100; i++)
        {
            // By CancelPendingRead: a result that says so, no exception
            Task<ReadResult> waits = pair.Input.ReadAsync().AsTask();
            pair.Input.CancelPendingRead();
            ReadResult read = await waits.WaitAsync(Guard);
            Assert.True(read.IsCanceled && read.Buffer.IsEmpty && !read.IsCompleted);
            pair.Input.AdvanceTo(read.Buffer.End);

            // By its token: an exception, and nothing left for the next read, even when bytes come at the same time
            using var token = new CancellationTokenSource();
            waits = pair.Input.ReadAsync(token.Token).AsTask();
            Task sending = pair.Client.Write("x");
            token.Cancel();
            try
            {
                read = await waits.WaitAsync(Guard);
                Assert.Equal("x", Text(read.Buffer));
                pair.Input.AdvanceTo(read.Buffer.Start);
            }
            catch (OperationCanceledException e)
            {
                Assert.Equal(token.Token, e.CancellationToken);
            }

            await sending;
            read = await pair.Input.ReadAsync().AsTask().WaitAsync(Guard);
            Assert.Equal("x", Text(read.Buffer));
            Assert.False(read.IsCanceled);
            pair.Input.AdvanceTo(read.Buffer.End);
        }

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await pair.Input.ReadAsync(new CancellationToken(canceled: true)));
    }

    // TLS and WebSockets give a token to each of their reads. Each made an object, 100 bytes per request over TLS, and the
    // collections that follow stop the ring for milliseconds. Only the ring's thread is counted: a ring that is kept from its
    // processor sends the reader to the thread pool for a while, whose threads do the work of other tests between two reads
    [RingsFact]
    public async Task Reads_that_wait_with_a_token_allocate_nothing()
    {
        await using Pair pair = await Pair.Make();
        using var token = new CancellationTokenSource();
        var connection = RingsOf(pair.Server);
        const int Reads = 1000;
        long allocated = 0;
        Task reading = Task.Run(async () =>
        {
            for (int onRing = 0; onRing <= Reads;)
            {
                bool begins = connection.Ring.IsCurrent;
                long before = GC.GetAllocatedBytesForCurrentThread();
                ReadResult read = await pair.Input.ReadAsync(token.Token);
                pair.Input.AdvanceTo(read.Buffer.End);
                if (begins && connection.Ring.IsCurrent && onRing++ > 0) // the first one makes what the others use again
                    allocated += GC.GetAllocatedBytesForCurrentThread() - before;
            }
        });
        var got = Stopwatch.StartNew();
        for (long i = 0; !reading.IsCompleted; i++)
        {
            await pair.Client.Write("x");
            do
                Assert.True(got.Elapsed < Guard);
            while (!reading.IsCompleted && connection.BytesReceived <= i);
        }

        await reading;
        Assert.True(allocated < Reads * 20L, $"{allocated} bytes for {Reads} reads");
    }

    // A body comes in some twenty pieces, each in a segment of its own. Only one was kept for the pieces that follow: the others
    // were most of what a request with a body of 1 MiB allocated
    [RingsFact]
    public async Task The_segments_of_a_body_serve_the_next_ones()
    {
        await using Pair pair = await Pair.Make();
        const int Rounds = 40, Pieces = 12;
        var segments = new HashSet<object>(ReferenceEqualityComparer.Instance);
        var got = Stopwatch.StartNew();
        for (int round = 0; round < Rounds; round++)
        {
            for (int piece = 1; piece <= Pieces; piece++)
            {
                await pair.Client.Write($"{(char)('a' + piece)}{round:00}");
                while (RingsOf(pair.Server).BytesReceived < (round * Pieces + piece) * 3)
                    Assert.True(got.Elapsed < Guard);
            }

            // The last one is counted a moment before it can be read. Not awaited: this would go on on the ring, and wait there
            ReadResult read;
            while (!pair.Input.TryRead(out read) || read.Buffer.Length < Pieces * 3)
            {
                Assert.True(got.Elapsed < Guard);
                if (!read.Buffer.IsEmpty)
                    pair.Input.AdvanceTo(read.Buffer.Start, read.Buffer.End);
            }

            Assert.Equal(string.Concat(Enumerable.Range(1, Pieces).Select(p => $"{(char)('a' + p)}{round:00}")), Text(read.Buffer));
            for (var segment = (ReadOnlySequenceSegment<byte>?)read.Buffer.Start.GetObject(); segment is not null; segment = segment.Next)
                segments.Add(segment);
            pair.Input.AdvanceTo(read.Buffer.End);
        }

        Assert.InRange(segments.Count, Pieces, 4 * Pieces);
    }

    // The mark that a read's token would take out serves the next read: the token of the first must not end the second
    [RingsFact]
    public async Task A_token_cancels_no_read_after_its_own()
    {
        await using Pair pair = await Pair.Make();
        for (int i = 0; i < 100; i++)
        {
            using CancellationTokenSource first = new(), second = new();
            Task<ReadResult> waits = pair.Input.ReadAsync(first.Token).AsTask();
            await pair.Client.Write("a");
            pair.Input.AdvanceTo((await waits.WaitAsync(Guard)).Buffer.End);

            waits = pair.Input.ReadAsync(second.Token).AsTask();
            first.Cancel();
            Assert.False(waits.IsCompleted);
            if (i % 2 == 0)
            {
                second.Cancel();
                Assert.Equal(second.Token, (await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waits.WaitAsync(Guard))).CancellationToken);
            }
            else
            {
                await pair.Client.Write("b");
                ReadResult read = await waits.WaitAsync(Guard);
                Assert.Equal("b", Text(read.Buffer));
                pair.Input.AdvanceTo(read.Buffer.End);
            }
        }
    }

    [RingsFact]
    public async Task The_end_of_the_client_comes_after_its_last_bytes_and_stays()
    {
        await using Pair pair = await Pair.Make();
        await pair.Client.Write("last");
        pair.Client.Shutdown(SocketShutdown.Send);
        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        pair.Server.ConnectionClosed.Register(closed.SetResult);
        await closed.Task.WaitAsync(Guard);
        for (int i = 0; i < 2; i++)
        {
            ReadResult read = await pair.Input.ReadAsync();
            Assert.True(read.IsCompleted);
            Assert.Equal("last", Text(read.Buffer));
            pair.Input.AdvanceTo(read.Buffer.Start);
        }
    }

    [RingsFact]
    public async Task A_reset_of_the_client_fails_the_read_as_kestrel_expects()
    {
        await using Pair pair = await Pair.Make();
        Task<ReadResult> waits = pair.Input.ReadAsync().AsTask();
        pair.Client.LingerState = new LingerOption(true, 0);
        pair.Client.Dispose();
        await Assert.ThrowsAsync<ConnectionResetException>(() => waits.WaitAsync(Guard));
        await Assert.ThrowsAsync<ConnectionResetException>(async () => await pair.Input.ReadAsync());
    }

    // What came before it is read first, and what waits for the end of the connection learns it all the same
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_reset_is_an_end_for_who_says_so(bool afterBytes)
    {
        await using Pair pair = await Pair.Make();
        IRingConnectionFeature ring = pair.Server.Features.Get<IRingConnectionFeature>()!;
        Assert.False(ring.EndsOnReset);
        ring.EndsOnReset = true;
        if (afterBytes)
        {
            await pair.Client.Write("last");
            ReadResult some = await pair.Input.ReadAsync().AsTask().WaitAsync(Guard);
            pair.Input.AdvanceTo(some.Buffer.Start, some.Buffer.End);
        }

        Task<ReadResult> waits = pair.Input.ReadAsync().AsTask();
        pair.Client.LingerState = new LingerOption(true, 0);
        pair.Client.Dispose();
        ReadResult read = await waits.WaitAsync(Guard);
        Assert.True(read.IsCompleted);
        Assert.Equal(afterBytes ? "last" : "", Text(read.Buffer));
        pair.Input.AdvanceTo(read.Buffer.End);
        Assert.True((await pair.Input.ReadAsync().AsTask().WaitAsync(Guard)).IsCompleted);
        await Task.Delay(Timeout.Infinite, pair.Server.ConnectionClosed).WaitAsync(Guard).ContinueWith(_ => { }, TaskScheduler.Default);
        Assert.True(pair.Server.ConnectionClosed.IsCancellationRequested);

        // Its writer learns it as ever: the flush says that nobody reads any more
        await pair.Output.WriteAsync(new byte[10]).AsTask().WaitAsync(Guard);
        await pair.Server.DisposeAsync().AsTask().WaitAsync(Guard);
        Assert.True(ring.Ended.IsCompleted);
    }

    // Kestrel aborts without a reason what its peer has left, and what was cut for a reason too: the first ends in order, the
    // second with a reset
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_abort_without_a_reason_is_an_orderly_end_unless_there_was_a_reason_before(bool reason)
    {
        await using Pair pair = await Pair.Make();
        var connection = RingsOf(pair.Server);
        byte[] sent = Bytes(300_000); // more than the client's kernel takes before it reads: the rest is with the server's
        await pair.Output.WriteAsync(sent);
        await Until(() => connection.BytesSent == sent.Length, "The bytes are not sent");
        Assert.True(connection.Ring.TryPost(new OnRing(() => // where what they ask can only come after both
        {
            if (reason)
                pair.Server.Abort(new ConnectionAbortedException("for a reason"));
            pair.Server.Abort(null!);
        })));
        await connection.Ended.WaitAsync(Guard);
        if (reason)
            await Assert.ThrowsAsync<SocketException>(async () => await pair.Client.Rest());
        else
            Same(sent, await pair.Client.Rest());
    }

    // Whoever accepts a connection may hand it to code that already runs on its ring, and that code write to it before the
    // ring takes the connection in. Its first send had no id then, and the kernel's answer to it ended the process
    [RingsFact]
    public async Task A_connection_written_to_before_its_ring_takes_it_in_sends_that_first()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        Assert.True(pool.TryCarryStreams());
        RingThread ring = pool.NextCodeRing();
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await client.ConnectAsync(listener.LocalEndpoint);
        Socket accepted = await listener.AcceptSocketAsync();
        var connection = new RingConnection(ring, Interop.Linux.Duplicate((int)accepted.Handle), 1 << 20, 1 << 16, servesOnRing: true, KestrelHost.OfCalls);
        accepted.Dispose();
        using var runs = new ManualResetEventSlim();
        using var posted = new ManualResetEventSlim();
        ring.Post(new OnRing(() =>
        {
            runs.Set();
            posted.Wait(Guard);
            connection.Output.Write("first"u8);
            _ = connection.Output.FlushAsync().AsTask();
        }));
        Assert.True(runs.Wait(Guard));
        connection.Begin(); // waits behind the code above
        posted.Set();
        Assert.Equal("first", Encoding.ASCII.GetString(await client.Exactly(5)));
        await client.Write("then");
        ReadResult read = await connection.Input.ReadAsync().AsTask().WaitAsync(Guard);
        Assert.Equal("then", Text(read.Buffer));
        connection.Input.AdvanceTo(read.Buffer.End);
        await connection.DisposeAsync().AsTask().WaitAsync(Guard);
    }

    private sealed class OnRing(Action what) : RingWorkItem
    {
        public override void Execute() => what();
    }

    // The kernel gives the last bytes to a receive that stays armed, and may go back to waiting without a look at the end
    // that came behind them: when they come in more pieces than it takes at once (33), or, before Linux 7.0, whenever both
    // are there as it looks. Nothing more ever comes from such a socket: the reader waited for ever, and so did the close
    [RingsTheory]
    [InlineData(1)]
    [InlineData(33)]
    [InlineData(34)]
    [InlineData(100)]
    public async Task A_cut_that_comes_with_the_last_bytes_is_seen(int pieces)
    {
        const int size = 512;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        pool.CodeRing(0).ReceiveBufferSize = size;
        await using IConnectionListener listener = await Pair.Listen(pool);
        await pool.Run(() => // the ring looks once all of it is there
        {
            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            client.Connect(listener.EndPoint);
            client.Send(new byte[pieces * size]);
            client.LingerState = new LingerOption(true, 0); // closed with a reset
            return ValueTask.CompletedTask;
        }).WaitAsync(Guard);

        ConnectionContext server = (await listener.AcceptAsync().AsTask().WaitAsync(Guard))!;
        await Assert.ThrowsAsync<ConnectionResetException>(async () =>
        {
            while (true)
                server.Transport.Input.AdvanceTo((await server.Transport.Input.ReadAsync().AsTask().WaitAsync(Guard)).Buffer.End);
        });
        Assert.Equal(pieces * size, server.Features.GetRequiredFeature<IRingConnectionFeature>().BytesReceived);
        await server.DisposeAsync().AsTask().WaitAsync(Guard);
    }

    // A message to everyone: sent from the code that writes it, each send delayed all those behind it, on one processor, while
    // the ring of these connections slept (a third of the messages of Kestrel's sockets with 1,000 of them)
    [RingsFact]
    public async Task What_one_piece_of_code_writes_to_many_connections_is_sent_by_their_ring()
    {
        await using Many many = await Many.Make(200);
        for (long end = Environment.TickCount64 + (long)Guard.TotalMilliseconds; ;)
        {
            long sent = await many.Round(together: true);
            if (sent > 100)
                return;
            Assert.True(Environment.TickCount64 < end, $"The ring sent {sent} messages of 200."); // a round may be cut short by whoever takes the processor
        }
    }

    // Tasks that the thread pool runs one after the other, each for its own connection, look the same from there. The pool has
    // other work, and waking the ring for each of its answers costs more than sending them (9 to 42 % of the messages of SignalR).
    // A ring that was awake by itself sends for them, and goes on as long as it finds a crowd each time it wakes
    // (RingThread.ShouldServeOthers): one series of rounds in twenty, on a machine with twice as many busy threads as processors.
    // Woken for the tasks, the ring sent in 95 rounds of 100. So most of the series tell, not a single one
    [RingsFact]
    public async Task What_many_tasks_write_to_a_connection_each_is_sent_by_them()
    {
        int byThem = 0;
        var byTheRing = new List<int>();
        while (byThem < 5)
        {
            await using Many many = await Many.Make(200);
            int rounds = 0;
            for (int round = 0; round < 10; round++)
                rounds += await many.Round(together: false) > 0 ? 1 : 0;
            if (rounds < 5)
                byThem++;
            else
                byTheRing.Add(rounds);
            Assert.True(byTheRing.Count < 5, $"The ring sent in {string.Join(", ", byTheRing)} rounds of 10; {byThem} series were sent by the tasks");
        }
    }

    /// <summary>Connections of one ring that all get the same message.</summary>
    private sealed class Many : IAsyncDisposable
    {
        private readonly List<ConnectionContext> _servers = [];
        private readonly List<Socket> _clients = [];
        private RingPool _pool = null!;
        private IConnectionListener _listener = null!;

        public static async Task<Many> Make(int count)
        {
            var many = new Many { _pool = new RingPool(new RingPoolOptions { Rings = 1 }) };
            many._listener = await Pair.Listen(many._pool);
            for (int i = 0; i < count; i++)
            {
                var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                many._clients.Add(client);
                await client.ConnectAsync(many._listener.EndPoint);
                many._servers.Add((await many._listener.AcceptAsync().AsTask().WaitAsync(Guard))!);
            }

            return many;
        }

        /// <summary>Everyone gets a message, from one piece of code or from a task each: how many the ring sent, once it slept.</summary>
        public async Task<long> Round(bool together)
        {
            RingThread ring = _pool.CodeRing(0);
            await Settled(ring);
            long before = ring.Completions;
            using var written = new CountdownEvent(_servers.Count);
            if (together)
                ThreadPool.UnsafeQueueUserWorkItem(_ => _servers.ForEach(Write), null);
            else
                _servers.ForEach(s => ThreadPool.UnsafeQueueUserWorkItem(_ => Write(s), null));
            Assert.True(written.Wait(Guard));
            byte[] message = new byte[100];
            foreach (Socket client in _clients)
            {
                for (int read = 0; read < message.Length;)
                    read += await client.ReceiveAsync(message.AsMemory(read)).AsTask().WaitAsync(Guard);
            }

            await Settled(ring);
            return ring.Completions - before;

            void Write(ConnectionContext server)
            {
                server.Transport.Output.GetSpan(100)[..100].Fill(7);
                server.Transport.Output.Advance(100);
                _ = server.Transport.Output.FlushAsync(); // the socket has room: done at once
                written.Signal();
            }
        }

        /// <summary>The ring sleeps, and has counted all it did.</summary>
        private static async Task Settled(RingThread ring)
        {
            for (long seen = -1; seen != ring.Completions || !ring.IsAsleep;)
            {
                seen = ring.Completions;
                await Task.Delay(5);
            }
        }

        public async ValueTask DisposeAsync()
        {
            _clients.ForEach(c => c.Dispose());
            await Task.WhenAll(_servers.Select(s => s.DisposeAsync().AsTask())).WaitAsync(Guard);
            await _listener.DisposeAsync().AsTask().WaitAsync(Guard);
            await _pool.DisposeAsync().AsTask().WaitAsync(Guard);
        }
    }

    // Past its limit the connection leaves the bytes to the kernel, so that the client waits; it goes on by itself once the
    // reader has caught up, whatever the way it does
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_reader_behind_stops_the_receives_until_it_has_caught_up(bool completes)
    {
        await using Pair pair = await Pair.Make(o => o.MaxReadBufferSize = 100_000);
        byte[] sent = Bytes(20_000_000);
        Task sending = Task.Run(async () =>
        {
            await pair.Client.Write(sent);
            pair.Client.Shutdown(SocketShutdown.Send);
        });
        var feature = pair.Server.Features.Get<IRingConnectionFeature>()!;
        await Task.Delay(200);
        long held = feature.BytesReceived;
        Assert.InRange(held, 100_000, 2_000_000);
        await Task.Delay(50);
        Assert.Equal(held, feature.BytesReceived);
        if (completes)
        {
            await pair.Input.CompleteAsync(); // it will read no more: the client is not held up
            await sending.WaitAsync(Guard);
            return;
        }

        var got = new MemoryStream();
        await pair.Input.CopyToAsync(got).WaitAsync(Guard);
        await sending;
        Same(sent, got.ToArray());
    }

    // A message larger than the limit (a frame, a header) is asked for by a reader that consumes nothing until it has all of
    // it: what it looked at does not count, as with a pipe. It would wait for ever otherwise
    [RingsTheory]
    [InlineData(1000)]
    [InlineData(100_000)]
    public async Task A_reader_that_wants_a_whole_message_larger_than_the_limit_gets_it(int limit)
    {
        await using Pair pair = await Pair.Make(o => o.MaxReadBufferSize = limit);
        byte[] message = Bytes(3_000_000);
        for (int i = 0; i < 2; i++)
        {
            Task sending = Task.Run(() => pair.Client.Write(message));
            while (true)
            {
                ReadResult read = await pair.Input.ReadAsync().AsTask().WaitAsync(Guard);
                if (read.Buffer.Length < message.Length)
                {
                    pair.Input.AdvanceTo(read.Buffer.Start, read.Buffer.End);
                    continue;
                }

                Same(message, read.Buffer.ToArray());
                pair.Input.AdvanceTo(read.Buffer.End);
                break;
            }

            await sending;
        }
    }

    // The end is written, then the mark of a reader that waits is looked for; that reader leaves its mark, then looks at the end.
    // The first of the two had no fence between them: both could miss the other, and the read never ended (6 answers of 268,455
    // read by an HttpClient outside of a request, whose server closes the connection)
    [RingsFact]
    public async Task The_end_reaches_a_reader_that_begins_to_wait_at_that_moment()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        RingThread ring = pool.CodeRing(0);
        var connection = new RingConnection(ring, -1, 1 << 20, 1 << 16, servesOnRing: true, KestrelHost.OfCalls);
        const int Rounds = 300_000, Batch = 1000;
        var inputs = new RingInput[Batch];
        using var barrier = new Barrier(2);
        int round = -1;
        var ends = new Thread(() =>
        {
            for (int batch = 0; batch < Rounds / Batch; batch++)
            {
                barrier.SignalAndWait();
                for (int i = 0; i < Batch; i++)
                {
                    while (Volatile.Read(ref round) < i)
                    {
                    }

                    inputs[i].End(null);
                }

                barrier.SignalAndWait();
            }
        });
        ends.Start();
        var reads = new Task<ReadResult>[Batch];
        for (int batch = 0; batch < Rounds / Batch; batch++)
        {
            for (int i = 0; i < Batch; i++)
                inputs[i] = new RingInput(connection, 1 << 20);
            round = -1;
            barrier.SignalAndWait();
            for (int i = 0; i < Batch; i++)
            {
                Volatile.Write(ref round, i);
                Thread.SpinWait(i % 8); // the two meet at one of these distances, whatever the machine
                reads[i] = inputs[i].ReadAsync().AsTask();
            }

            barrier.SignalAndWait();
            foreach (ReadResult read in await Task.WhenAll(reads).WaitAsync(Guard))
                Assert.True(read.IsCompleted);
        }

        ends.Join();
    }

    // The loop that receives from a WebSocket waits for a message as the request returns, which completes the reader: it was
    // never told, and nothing behind its await ever ran
    [RingsFact]
    public async Task A_reader_completed_as_it_waits_ends_its_read_and_reads_no_more()
    {
        await using Pair pair = await Pair.Make();
        await pair.Client.Write("abc");
        ReadResult read = await pair.Input.ReadAsync().AsTask().WaitAsync(Guard);
        pair.Input.AdvanceTo(read.Buffer.Start, read.Buffer.End);
        Task<ReadResult> waits = pair.Input.ReadAsync().AsTask();
        Assert.False(waits.IsCompleted);
        await pair.Input.CompleteAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => waits.WaitAsync(Guard));

        // As with a pipe: an empty result at once would have a loop run for nothing
        Assert.Throws<InvalidOperationException>(() => pair.Input.TryRead(out _));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await pair.Input.ReadAsync());
    }

    // The mark of a read that waits is one object for all the connections: a second read took it for bytes received, and the
    // bytes of the others came with it
    [RingsFact]
    public async Task A_second_read_as_one_waits_is_refused_and_changes_nothing()
    {
        await using Pair pair = await Pair.Make(), other = await Pair.Make();
        Task<ReadResult> waits = pair.Input.ReadAsync().AsTask(), elsewhere = other.Input.ReadAsync().AsTask();
        for (int i = 0; i < 3; i++)
        {
            Assert.Throws<InvalidOperationException>(() => pair.Input.TryRead(out _));
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await pair.Input.ReadAsync());
        }

        await other.Client.Write("theirs");
        Assert.Equal("theirs", Text((await elsewhere.WaitAsync(Guard)).Buffer));
        Assert.False(waits.IsCompleted);
        await pair.Client.Write("ours");
        Assert.Equal("ours", Text((await waits.WaitAsync(Guard)).Buffer));
    }

    // ---- The writer ------------------------------------------------------------------------------------------

    [RingsFact]
    public async Task Whatever_the_pieces_written_the_client_gets_them_in_order()
    {
        await using Pair pair = await Pair.Make();
        byte[] sent = Bytes(3_000_000);
        Task<byte[]> got = Task.Run(pair.Client.Rest);
        var random = new Random(5);
        for (int at = 0; at < sent.Length;)
        {
            int n = Math.Min(random.Next(4) switch { 0 => random.Next(1, 10), 1 => random.Next(1, 5000), 2 => random.Next(1, 70_000), _ => random.Next(1, 200_000) }, sent.Length - at);
            Memory<byte> room = pair.Output.GetMemory(random.Next(2) == 0 ? n : 0);
            n = Math.Min(n, room.Length);
            sent.AsMemory(at, n).CopyTo(room);
            pair.Output.Advance(n);
            at += n;
            if (random.Next(3) == 0)
                await pair.Output.FlushAsync().AsTask().WaitAsync(Guard);
            if (random.Next(10) == 0)
                await Task.Yield();
        }

        await pair.Output.CompleteAsync(); // what was not flushed leaves too
        Same(sent, await got.WaitAsync(Guard));
    }

    // The ring sends the last of what a slow client had to take, and stops being the sender: the writer may send from its
    // own thread from there on. The ring is held at that very point, until the writer's bytes fill the socket and wait for
    // room: they must still be there once the ring goes on. (It then wrote down that it had nothing to send, where the
    // writer had put what it was sending: the rest of the response was lost, or the process with it.)
    [RingsFact]
    public async Task What_the_next_sender_holds_is_not_lost_to_the_one_that_leaves()
    {
        await using Pair pair = await Pair.Make(o => o.ResumeOnThreadPool = true);
        byte[] sent = Bytes(16 << 20); // more than the sockets hold
        RingThread ring = pair.Pool.CodeRings.Single();
        using var left = new ManualResetEventSlim();
        using var goOn = new ManualResetEventSlim();
        int inside = 0;
        ValueTask<FlushResult> first = pair.Output.WriteAsync(sent);
        Assert.False(first.IsCompleted); // the ring sends the rest
        RaceWindow.Hook = site =>
        {
            Interlocked.Increment(ref inside);
            if (site == RaceWindow.SenderLeft && RingThread.Current == ring && !left.IsSet)
            {
                left.Set();
                goOn.Wait(Guard);
            }

            Interlocked.Decrement(ref inside);
        };
        try
        {
            Same(sent, await pair.Client.Exactly(sent.Length).WaitAsync(Guard));
            await first.AsTask().WaitAsync(Guard);
            Assert.True(left.Wait(Guard));
            ValueTask<FlushResult> second = pair.Output.WriteAsync(sent);
            Assert.False(second.IsCompleted);
            goOn.Set();
            Same(sent, await pair.Client.Exactly(sent.Length).WaitAsync(Guard));
            await second.AsTask().WaitAsync(Guard);
        }
        finally
        {
            RaceWindow.Hook = null;
            goOn.Set();
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref inside) == 0, Guard)); // the events outlive every call
        }
    }

    // The ring finds room for what a flush waits with, and that flush is given up at this very moment. The next one waits for
    // more: the kernel must take all of the application's memory first. The ring must not end that wait for the first one's room
    [RingsFact]
    public async Task Room_found_for_one_flush_does_not_end_the_next()
    {
        // There is room once all has left, and not before: the ring, which stops there, would keep what is left from the client
        await using Pair pair = await Pair.Make(o => (o.ResumeOnThreadPool, o.MaxWriteBufferSize) = (true, 1));
        var connection = RingsOf(pair.Server);
        byte[] sent = Bytes(16 << 20), memory = GC.AllocateArray<byte>(32 << 20, pinned: true); // each more than the sockets hold
        RingThread ring = pair.Pool.CodeRings.Single();
        using var found = new ManualResetEventSlim();
        using var goOn = new ManualResetEventSlim();
        using var token = new CancellationTokenSource();
        int inside = 0;
        Task first = pair.Output.WriteAsync(sent, token.Token).AsTask();
        RaceWindow.Hook = site =>
        {
            Interlocked.Increment(ref inside);
            if (site == RaceWindow.RoomFound && RingThread.Current == ring && !found.IsSet)
            {
                found.Set();
                goOn.Wait(Guard);
            }

            Interlocked.Decrement(ref inside);
        };
        try
        {
            Same(sent, await pair.Client.Exactly(sent.Length).WaitAsync(Guard));
            Assert.True(found.Wait(Guard));
            token.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(Guard));
            Assert.True(connection.Direct.TryWriteMemory(pair.Output, memory));
            Task second = pair.Output.FlushAsync().AsTask();
            goOn.Set();
            await Until(() => connection.BytesSent > sent.Length, "The second is not sent");
            Assert.False(second.IsCompleted);
            Same(memory, await pair.Client.Exactly(memory.Length).WaitAsync(Guard));
            await second.WaitAsync(Guard);
            Assert.True(connection.Direct.IsLentBack);
        }
        finally
        {
            RaceWindow.Hook = null;
            goOn.Set();
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref inside) == 0, Guard)); // the events outlive every call
        }
    }

    // The application gives up a write of its own memory, to a peer that takes nothing: that memory is with the ring, which will
    // send more of it as soon as it can. The write is not over before the ring let go of it, and has the connection cut for
    // that. What no flush handed over is taken back at once, and never sent
    [RingsTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Memory_comes_back_once_the_ring_let_go_of_it(bool isHandedOver)
    {
        await using Pair pair = await Pair.Make();
        var connection = RingsOf(pair.Server);
        byte[] memory = new byte[32 << 20]; // more than the sockets hold
        using var token = new CancellationTokenSource();
        using var goOn = new ManualResetEventSlim();
        Assert.True(connection.Direct.TryWriteMemory(pair.Output, memory));
        Assert.False(connection.Direct.TryWriteMemory(pair.Output, memory)); // the last one is not back
        if (!isHandedOver)
            token.Cancel();
        Task flush = pair.Output.FlushAsync(token.Token).AsTask();
        Assert.Equal(!isHandedOver, flush.IsCompleted);
        using var held = new ManualResetEventSlim();
        Assert.True(connection.Ring.TryPost(new OnRing(() =>
        {
            held.Set();
            goOn.Wait(Guard);
        })));
        try
        {
            Assert.True(held.Wait(Guard)); // else the ring cuts the connection before it is held
            token.Cancel();
            await Task.Delay(50);
            Assert.Equal(!isHandedOver, flush.IsCompleted);
            Assert.False(connection.Direct.IsLentBack);
            if (isHandedOver)
                goOn.Set();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => flush.WaitAsync(Guard));
            Assert.Equal(isHandedOver, connection.Direct.IsLentBack);
            ValueTask back = connection.Direct.EndLent(isFlushed: false);
            Assert.True(back.IsCompleted);
            await back;
            Assert.True(connection.Direct.IsLentBack);
            if (!isHandedOver)
                pair.Output.Complete(); // the server's part: what it wrote and did not flush leaves, before the ring cut anything
        }
        finally
        {
            goOn.Set();
        }

        await connection.Ended.WaitAsync(Guard);
        Assert.Equal(!isHandedOver, connection.BytesSent == 0);
    }

    // The connection is cut while its writer is about to hand over what it wrote: nobody sends any more, and what the writer
    // handed over then was nobody's. A file stayed open, and the application would never have had its memory back
    [RingsTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task What_is_handed_over_as_the_connection_is_cut_goes_back(bool isMemory)
    {
        await using Pair pair = await Pair.Make();
        var connection = RingsOf(pair.Server);
        string path = Path.Combine(AppContext.BaseDirectory, $"cut-{Guid.NewGuid():n}");
        File.WriteAllBytes(path, new byte[100_000]);
        Microsoft.Win32.SafeHandles.SafeFileHandle file = File.OpenHandle(path);
        byte[] memory = new byte[100_000];
        int writer = Environment.CurrentManagedThreadId;
        RaceWindow.Hook = site =>
        {
            if (site != RaceWindow.ChainHandedOver || Environment.CurrentManagedThreadId != writer)
                return;
            RaceWindow.Hook = null;
            pair.Server.Abort();
#pragma warning disable EVA1001 // what blocks here is the subject of the test
            Assert.True(connection.Ended.Wait(Guard));
#pragma warning restore EVA1001
        };
        try
        {
            Assert.True(isMemory ? connection.Direct.TryWriteMemory(pair.Output, memory)
                : connection.Direct.TryWriteFile(pair.Output, file, 0, 100_000));
            Assert.True((await pair.Output.FlushAsync().AsTask().WaitAsync(Guard)).IsCompleted);
        }
        finally
        {
            RaceWindow.Hook = null;
        }

        if (isMemory)
        {
            await connection.Direct.EndLent(isFlushed: true).AsTask().WaitAsync(Guard);
            Assert.True(connection.Direct.IsLentBack);
            return;
        }

        file.Dispose();
        Assert.DoesNotContain(path, Directory.GetFiles("/proc/self/fd").Select(f => new FileInfo(f).LinkTarget));
        File.Delete(path);
    }

    /// <summary>What the server does with what is written once it cut the connection: it counts it, and takes it no further.</summary>
    private sealed class Counts(PipeWriter output) : PipeWriter
    {
        public long Counted;

        public override void Advance(int bytes) => Counted += bytes;

        public override Memory<byte> GetMemory(int sizeHint = 0) => output.GetMemory(sizeHint);

        public override Span<byte> GetSpan(int sizeHint = 0) => output.GetSpan(sizeHint);

        public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default) => output.FlushAsync(cancellationToken);

        public override void CancelPendingFlush() => output.CancelPendingFlush();

        public override void Complete(Exception? exception = null) => output.Complete(exception);
    }

    // The connection ends between the memory asked for and "this is written". The piece passed for refused, and was written again
    // as bytes: "too many bytes written", for a client that had left
    [RingsFact]
    public async Task A_piece_that_the_server_counted_is_not_refused()
    {
        await using Pair pair = await Pair.Make();
        string path = Path.Combine(AppContext.BaseDirectory, $"counted-{Guid.NewGuid():n}");
        File.WriteAllBytes(path, new byte[100_000]);
        using (Microsoft.Win32.SafeHandles.SafeFileHandle file = File.OpenHandle(path))
        {
            var server = new Counts(pair.Output);
            Assert.True(RingsOf(pair.Server).Direct.TryWriteFile(server, file, 0, 100_000));
            Assert.Equal(100_000, server.Counted);
        }

        File.Delete(path);
    }

    // Written from the ring and from the thread pool in turn: a block of which the ring sends the first part takes the next
    // one meanwhile, wherever that is flushed from
    [RingsFact]
    public async Task A_writer_that_moves_between_the_ring_and_the_thread_pool_keeps_its_bytes()
    {
        await using Pair pair = await Pair.Make();
        byte[] sent = Bytes(2_000_000);
        Task<byte[]> got = Task.Run(pair.Client.Rest);
        var random = new Random(6);
        RingThread ring = pair.Pool.CodeRings.Single();
        for (int at = 0; at < sent.Length;)
        {
            if (random.Next(2) == 0)
                await new ToRing(ring);
            Memory<byte> room = pair.Output.GetMemory(random.Next(1, 600));
            int n = Math.Min(Math.Min(random.Next(1, 600), room.Length), sent.Length - at);
            if (random.Next(3) == 0)
                await Task.Yield(); // the memory is held while the ring sends what precedes it
            sent.AsMemory(at, n).CopyTo(room);
            pair.Output.Advance(n);
            at += n;
            if (random.Next(4) != 0)
                await pair.Output.FlushAsync();
        }

        await pair.Output.CompleteAsync();
        Same(sent, await got.WaitAsync(Guard));
    }

    /// <summary>Awaited, goes on on the ring's thread, without its context.</summary>
    private sealed class ToRing(RingThread ring) : RingWorkItem, System.Runtime.CompilerServices.INotifyCompletion
    {
        private Action? _go;

        public ToRing GetAwaiter() => this;

        public bool IsCompleted => false;

        public void GetResult()
        {
        }

        public void OnCompleted(Action go)
        {
            _go = go;
            ring.Post(this);
        }

        public override void Execute() => ring.RunSoon((Action<object?>)(static s => ((Action)s!)()), _go, null, request: false);
    }

    [RingsFact]
    public async Task A_flush_waits_for_a_client_that_does_not_read_and_can_be_cancelled()
    {
        await using Pair pair = await Pair.Make();
        async Task<FlushResult> Fill(CancellationToken token = default)
        {
            while (true)
            {
                pair.Output.Write(new byte[100_000]);
                ValueTask<FlushResult> flush = pair.Output.FlushAsync(token);
                if (!flush.IsCompleted)
                    return await flush;
                await flush;
            }
        }

        // By CancelPendingFlush: a result that says so
        Task<FlushResult> waits = Fill();
        await Task.Delay(100);
        Assert.False(waits.IsCompleted);
        pair.Output.CancelPendingFlush();
        FlushResult flushed = await waits.WaitAsync(Guard);
        Assert.True(flushed.IsCanceled && !flushed.IsCompleted);

        // By its token: an exception
        using (var token = new CancellationTokenSource())
        {
            waits = Fill(token.Token);
            await Task.Delay(50);
            Assert.False(waits.IsCompleted);
            token.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waits.WaitAsync(Guard));
        }

        // Neither lost a byte, and the client's reads let the writer go on
        waits = Fill();
        await Task.Delay(50);
        Assert.False(waits.IsCompleted);
        long expected = 0;
        Task<byte[]> rest = Task.Run(pair.Client.Rest);
        flushed = await waits.WaitAsync(Guard);
        Assert.False(flushed.IsCanceled || flushed.IsCompleted);
        await pair.Output.CompleteAsync();
        expected = (await rest.WaitAsync(Guard)).Length;
        Assert.Equal(0, expected % 100_000);
        Assert.Equal(expected, pair.Server.Features.Get<IRingConnectionFeature>()!.BytesSent);
    }

    [RingsFact]
    public async Task The_bytes_not_flushed_are_counted_as_a_pipe_counts_them()
    {
        await using Pair pair = await Pair.Make();
        Assert.True(pair.Output.CanGetUnflushedBytes);
        pair.Output.Write(new byte[10]);
        Assert.Equal(10, pair.Output.UnflushedBytes);
        pair.Output.Write(new byte[500_000]); // part of it leaves already: it is not flushed for all that
        Assert.Equal(500_010, pair.Output.UnflushedBytes);
        Task<byte[]> rest = Task.Run(pair.Client.Rest);
        await pair.Output.FlushAsync().AsTask().WaitAsync(Guard);
        Assert.Equal(0, pair.Output.UnflushedBytes);
        await pair.Output.CompleteAsync();
        Assert.Equal(500_010, (await rest.WaitAsync(Guard)).Length);
        Assert.Throws<ArgumentOutOfRangeException>(() => pair.Output.Advance(1));
        Assert.ThrowsAny<InvalidOperationException>(() => pair.Output.GetMemory(1));
    }

    [RingsFact]
    public async Task A_client_that_left_ends_the_writer_s_flushes()
    {
        await using Pair pair = await Pair.Make();
        pair.Client.LingerState = new LingerOption(true, 0);
        pair.Client.Dispose();
        FlushResult flushed = default;
        await Until(() =>
        {
            pair.Output.Write(new byte[1000]);
            flushed = pair.Output.FlushAsync().AsTask().GetAwaiter().GetResult();
            return flushed.IsCompleted;
        }, "The writer never learns that its client left");
    }

    // ---- The connection ----------------------------------------------------------------------------------------

    [RingsFact]
    public async Task An_aborted_connection_ends_its_reader_and_its_writer()
    {
        await using Pair pair = await Pair.Make();
        Task<ReadResult> read = pair.Input.ReadAsync().AsTask();
        while (pair.Output.FlushAsync() is { IsCompleted: true })
            pair.Output.Write(new byte[1_000_000]);
        pair.Server.Abort(new ConnectionAbortedException("enough"));
        Assert.Equal("enough", (await Assert.ThrowsAsync<ConnectionAbortedException>(() => read.WaitAsync(Guard))).Message);
        await Until(() => pair.Output.FlushAsync().AsTask() is { IsCompleted: true, Result.IsCompleted: true }, "The writer goes on after the end");
        await Assert.ThrowsAsync<SocketException>(pair.Client.Rest);
    }

    [RingsFact]
    public async Task The_features_of_a_connection_can_be_read_replaced_and_taken_away()
    {
        await using Pair pair = await Pair.Make();
        IFeatureCollection features = pair.Server.Features;
        Assert.Equal(pair.Server.ConnectionId, features.Get<IConnectionIdFeature>()!.ConnectionId);
        Assert.Same(pair.Server.Transport, features.Get<IConnectionTransportFeature>()!.Transport);
        Assert.Same(pair.Server.Items, features.Get<IConnectionItemsFeature>()!.Items);
        Assert.NotNull(features.Get<IMemoryPoolFeature>()!.MemoryPool);
        Assert.Equal(pair.Client.LocalEndPoint, features.Get<IConnectionEndPointFeature>()!.RemoteEndPoint);
        Assert.Equal(pair.Client.LocalEndPoint, features.Get<IConnectionSocketFeature>()!.Socket.RemoteEndPoint);
        Assert.Null(features.Get<IHttpRequestFeature>());

        int revision = features.Revision;
        features.Set<string>("mine");
        Assert.Equal("mine", features.Get<string>());
        Assert.True(features.Revision > revision);
        features.Set<IConnectionItemsFeature>(null);
        Assert.Null(features.Get<IConnectionItemsFeature>());
        Type[] all = [.. features.Select(f => f.Key)];
        Assert.Equal(all.Distinct(), all);
        Assert.Contains(typeof(string), all);
        Assert.DoesNotContain(typeof(IConnectionItemsFeature), all);
        Assert.Contains(typeof(IConnectionIdFeature), all);
        features[typeof(IConnectionItemsFeature)] = pair.Server;
        Assert.Same(pair.Server, features[typeof(IConnectionItemsFeature)]);
    }

    // The server writes what TLS encrypts into the blocks of this memory, and each makes a record: 256 for 1 MiB with those of
    // 4 KiB. All of 64 KiB would do for the answers, but a client that sends its requests bit by bit would hold as much
    [RingsFact]
    public async Task The_memory_of_tls_grows_with_what_its_connection_carries()
    {
        await using Pair pair = await Pair.Make();
        var connection = RingsOf(pair.Server);
        MemoryPool<byte> pool = pair.Server.Features.Get<IMemoryPoolFeature>()!.MemoryPool;
        using (IMemoryOwner<byte> before = pool.Rent())
            Assert.Equal((4096, 4096), (before.Memory.Length, pool.MaxBufferSize)); // the server's own, as long as TLS is not there
        pair.Server.Features.Set<ITlsConnectionFeature>(new Secured());

        Assert.Equal([16, 64, 64], Rented(3)); // for a response: nothing came
        Assert.Equal([16, 64], Rented(2));     // the first ones were given back
        await Receive(200);
        Assert.Equal([4, 16, 64], Rented(3));
        await Receive(4097);
        Assert.Equal([16, 64], Rented(2));
        await Receive(16_385);
        Assert.Equal([64], Rented(1));

        MemoryPool<byte> later = pair.Server.Features.Get<IMemoryPoolFeature>()!.MemoryPool; // for the streams of HTTP/2
        Assert.NotSame(pool, later);
        Assert.Equal(4096, later.MaxBufferSize);

        IMemoryOwner<byte> once = pool.Rent();
        once.Dispose();
        once.Dispose();
        Assert.Equal([16, 64], Rented(2)); // it was counted once

        int[] Rented(int count)
        {
            IMemoryOwner<byte>[] blocks = [.. Enumerable.Range(0, count).Select(_ => pool.Rent(4096))];
            Array.ForEach(blocks, b => b.Memory.Span.Fill(1));
            Array.ForEach(blocks, b => b.Dispose());
            return [.. blocks.Select(b => b.Memory.Length / 1024)];
        }

        async Task Receive(int bytes)
        {
            long until = connection.BytesReceived + bytes;
            await pair.Client.Write(new string('x', bytes));
            Assert.True(SpinWait.SpinUntil(() => connection.BytesReceived == until, Guard));
        }
    }

    private sealed class Secured : ITlsConnectionFeature
    {
        public X509Certificate2? ClientCertificate { get; set; }

        public Task<X509Certificate2?> GetClientCertificateAsync(CancellationToken cancellationToken) => Task.FromResult(ClientCertificate);
    }

    // An answer of 16 KiB over TLS is a full record and the start of another. Sent alone, the first cost a system call of its
    // own: a third of the requests per second. Without TLS an answer of that size is whole, and leaves at once
    [RingsTheory]
    [InlineData(16_406, true, true)]
    [InlineData(20_000, true, false)]
    [InlineData(16_384, false, true)]
    [InlineData(16_406, false, false)]
    public async Task A_full_record_waits_on_the_ring_for_what_follows(int length, bool secured, bool waits)
    {
        await using Pair pair = await Pair.Make();
        var connection = RingsOf(pair.Server);
        Assert.NotNull(pair.Server.Features.Get<IMemoryPoolFeature>()!.MemoryPool);
        if (secured)
            pair.Server.Features.Set<ITlsConnectionFeature>(new Secured());
        var sent = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        Task serving = Task.Run(async () =>
        {
            do
            {
                ReadResult read = await pair.Input.ReadAsync();
                pair.Input.AdvanceTo(read.Buffer.End);
            }
            while (!connection.Ring.IsCurrent); // it did not wait: the byte was there already

            pair.Output.Write(new byte[length]);
            _ = pair.Output.FlushAsync();
            sent.SetResult(connection.BytesSent);
            pair.Output.Write(new byte[300]);
            await pair.Output.FlushAsync();
        });
        var since = Stopwatch.StartNew();
        while (!sent.Task.IsCompleted)
        {
            Assert.True(since.Elapsed < Guard);
            await pair.Client.Write("x");
            await Task.Delay(1);
        }

        Assert.Equal(waits ? 0 : length, await sent.Task);
        await serving.WaitAsync(Guard);
        byte[] some = new byte[8192];
        for (int got = 0; got < length + 300;)
            got += await pair.Client.ReceiveAsync(some.AsMemory()).AsTask().WaitAsync(Guard);
    }

    [RingsFact]
    public async Task A_listener_unbound_gives_no_more_connections_and_refuses_those_nobody_took()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        IConnectionListener listener = await Pair.Listen(pool);
        using var taken = new Socket(SocketType.Stream, ProtocolType.Tcp);
        await taken.ConnectAsync(listener.EndPoint);
        ConnectionContext one = (await listener.AcceptAsync().AsTask().WaitAsync(Guard))!;
        using var left = new Socket(SocketType.Stream, ProtocolType.Tcp);
        await left.ConnectAsync(listener.EndPoint);
        await Until(() => ((KestrelListener)listener).Rings.WaitingCount == 1, "The second connection never comes");
        Assert.Equal(2, pool.CodeRings.Single().StreamCount); // the listener, and the one that was taken: nobody receives from the other
        await listener.UnbindAsync().AsTask().WaitAsync(Guard);
        Assert.Null(await listener.AcceptAsync().AsTask().WaitAsync(Guard));
        await Assert.ThrowsAsync<SocketException>(left.Rest);

        // The one that was taken goes on
        await taken.Write("still");
        ReadResult read = await one.Transport.Input.ReadAsync().AsTask().WaitAsync(Guard);
        Assert.Equal("still", Text(read.Buffer));
        one.Transport.Input.AdvanceTo(read.Buffer.End);
        await one.DisposeAsync().AsTask().WaitAsync(Guard);
        await listener.DisposeAsync().AsTask().WaitAsync(Guard);
        await Until(() => pool.CodeRings.Single().StreamCount == 0, "Something stays on the ring");
    }

    [RingsFact]
    public async Task An_accept_that_waits_ends_with_the_listener()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        IConnectionListener listener = await Pair.Listen(pool);
        Task<ConnectionContext?> waits = listener.AcceptAsync().AsTask();
        await Task.Delay(20);
        Assert.False(waits.IsCompleted);
        await listener.UnbindAsync();
        Assert.Null(await waits.WaitAsync(Guard));
        await listener.DisposeAsync();
    }

    // The server answers and closes while the client still sends. What the socket held then was received after the shutdown, and the close
    // found nothing to tell the client, which had seen the socket full: it waited for room, on a connection that was no more
    [RingsFact]
    public async Task A_client_whose_large_body_is_refused_hears_of_it_at_once()
    {
        const int Clients = 16, Rounds = 4;
        await using Served server = await Start(context => context.Request.Body.CopyToAsync(Stream.Null), kestrel: k => k.Limits.MaxRequestBodySize = 1 << 20);
        for (int round = 0; round < Rounds; round++)
        {
            (TimeSpan Sent, string Answer)[] clients = await Task.WhenAll(Enumerable.Range(0, Clients).Select(_ => Task.Factory.StartNew(() =>
            {
                using var client = new Socket(SocketType.Stream, ProtocolType.Tcp) { SendTimeout = 5_000, ReceiveTimeout = 5_000 };
                client.Connect(server.At);
                long start = Stopwatch.GetTimestamp();
                client.Send("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 1000000000\r\n\r\n"u8);
                var bytes = new byte[256 << 10];
                try
                {
                    while (true)
                        client.Send(bytes);
                }
                catch (SocketException)
                {
                    TimeSpan sent = Stopwatch.GetElapsedTime(start); // it tells, not the error: .NET calls some resets a timeout
                    return (sent, Encoding.ASCII.GetString(bytes, 0, client.Receive(bytes)));
                }
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default))); // threads of their own: the server needs those of the pool
            Assert.All(clients, c => Assert.True(c.Sent < TimeSpan.FromSeconds(4), $"A client was left sending for {c.Sent.TotalSeconds:F1} s"));
            Assert.All(clients, c => Assert.StartsWith("HTTP/1.1 413 ", c.Answer));
        }
    }
}
