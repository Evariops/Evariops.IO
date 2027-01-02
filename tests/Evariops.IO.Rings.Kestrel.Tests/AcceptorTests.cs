using System.Net;
using System.Net.Sockets;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>The rings that accept the connections of an address (<see cref="RingListener"/>).</summary>
[Collection("Alone")]
public sealed class AcceptorTests
{
    private static async Task<(RingPool Pool, KestrelListener Listener, IPEndPoint At)> Listen(int rings)
    {
        var pool = new RingPool(new RingPoolOptions { Rings = rings });
        var options = new RingKestrelOptions { Pool = pool };
        var factory = new RingTransportFactory(Microsoft.Extensions.Options.Options.Create(options), new Memories(), NullLoggerFactory.Instance);
        var listener = (KestrelListener)await factory.BindAsync(new IPEndPoint(IPAddress.Loopback, 0));
        return (pool, listener, new IPEndPoint(IPAddress.Loopback, ((IPEndPoint)listener.EndPoint).Port));
    }

    private sealed class Memories : IMemoryPoolFactory<byte>
    {
        public System.Buffers.MemoryPool<byte> Create(MemoryPoolOptions? options = null) => System.Buffers.MemoryPool<byte>.Shared;
    }

    /// <summary>
    /// A listener whose first clients are in the socket's queue before any ring accepts: the first one finds them all at once and accepts them
    /// without a sleep, however slow the machine is. Clients that rush in while it accepts may be slower than it, and it then sleeps.
    /// </summary>
    private static async Task<(RingPool Pool, KestrelListener Listener, IPEndPoint At, Socket[] Clients)> ListenToARush(int rings, int clients, IPAddress? address = null, int? onThreads = null, ILogger? log = null, int? descriptors = null)
    {
        var pool = new RingPool(new RingPoolOptions { Rings = rings });
        if (onThreads is { } refused)
            RefuseUring(pool, refused);
        Assert.True(pool.TryCarryStreams());
        var options = new RingTransportOptions { Pool = pool };
        Assert.True(clients <= options.Backlog);
        Socket socket = RingListener.Bind(new IPEndPoint(address ?? IPAddress.Loopback, 0), options, joins: false);
        var at = new IPEndPoint(IPAddress.Loopback, ((IPEndPoint)socket.LocalEndPoint!).Port);
        Socket[] waiting = await Connect(at, clients);
        if (descriptors is { } left)
        {
            for (int i = 0; i < rings; i++) // each opens files of its own as it starts
            {
                var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                pool.CodeRing(i).Post(new Starts(started));
                await started.Task.WaitAsync(Served.Guard);
            }

            var used = Directory.GetFiles("/proc/self/fd").Select(static f => int.Parse(Path.GetFileName(f), System.Globalization.CultureInfo.InvariantCulture)).ToHashSet();
            int few = 0;
            for (int free = 0; free < left; few++) // counted one by one: what earlier tests left open may lie right behind the first that is free
                free += used.Contains(few) ? 0 : 1;
            int most = few;
            while (most - Math.Clamp(most / 16, 32, 1024) < few)
                most++;
            RingListener.MostDescriptors = most;
        }

        var host = new KestrelListenerHost(System.Buffers.MemoryPool<byte>.Shared, log ?? NullLogger.Instance);
        return (pool, new KestrelListener(new RingListener(new RingLoads(pool), socket, options, host), host), at, waiting);
    }

    /// <summary>Makes a code ring when there is no locked memory left for its io_uring: it runs on worker threads, and carries no socket.</summary>
    private static void RefuseUring(RingPool pool, int codeRing)
    {
        RaceWindow.Hook = site =>
        {
            if (site == RaceWindow.UringCreating)
                throw new UringUnavailableException("io_uring_setup ran out of locked memory (simulated)");
        };
        try
        {
            Assert.True(pool.CodeRing(codeRing).OnThreads);
        }
        finally
        {
            RaceWindow.Hook = null;
        }
    }

    private static async Task<Socket[]> Connect(IPEndPoint at, int count)
    {
        Socket[] clients = [.. Enumerable.Range(0, count).Select(_ => new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))];
        await Task.WhenAll(clients.Select(c => c.ConnectAsync(at))).WaitAsync(Served.Guard);
        return clients;
    }

    private static async Task AcceptAll(KestrelListener listener, List<ConnectionContext> accepted)
    {
        while (await listener.AcceptAsync() is { } connection)
        {
            lock (accepted)
                accepted.Add(connection);
        }
    }

    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)] // [::], where IPv4 comes too
    public async Task Others_accept_too_once_connections_rush_in(bool any)
    {
        const int Clients = 400; // 64 for each ring that joins
        (RingPool pool, KestrelListener listener, IPEndPoint at, Socket[] first) = await ListenToARush(rings: 16, Clients, any ? IPAddress.IPv6Any : null);
        var accepted = new List<ConnectionContext>();
        Task accepting = AcceptAll(listener, accepted);
        await Wire.Until(() => accepted.Count == Clients, "Not every connection that waited is accepted");
        Assert.Equal(4, listener.Rings.AcceptorCount); // one for four rings, and no more

        // Whichever of them has it, each connection is accepted once
        Socket[] after = await Connect(at, Clients);
        await Wire.Until(() => accepted.Count == 2 * Clients, "Not every connection is accepted by the rings that share the address");
        await listener.UnbindAsync().AsTask().WaitAsync(Served.Guard);
        await accepting.WaitAsync(Served.Guard);
        Assert.Equal(2 * Clients, accepted.Count);
        await Assert.ThrowsAnyAsync<SocketException>(async () =>
        {
            using var late = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await late.ConnectAsync(at);
        });

        foreach (Socket client in first.Concat(after))
            client.Dispose();
        foreach (ConnectionContext connection in accepted)
            await connection.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);
    }

    // The ring that was to join had stopped by the time it was asked to: the exception went up through the thread of the one that asked, and ended the process
    [RingsFact]
    public async Task A_ring_that_stops_as_it_joins_leaves_the_others_to_accept()
    {
        const int Clients = 400;
        (RingPool pool, KestrelListener listener, IPEndPoint at, Socket[] clients) = await ListenToARush(rings: 16, Clients);
        var accepted = new List<ConnectionContext>();
        int joins = 0;
        RaceWindow.Hook = site =>
        {
            if (site != RaceWindow.AcceptorJoining)
                return;
            joins++;
            int first = listener.Rings.FirstRing.Index - pool.RingCount;
            RingThread joining = pool.CodeRing((first + 4) % pool.CodeRingCount); // the same one each time, for it never has its place
            joining.Stop();
            SpinWait.SpinUntil(() => joining.Exited.IsCompleted, Served.Guard);
        };
        Task accepting = AcceptAll(listener, accepted);
        try
        {
            await Wire.Until(() => accepted.Count == Clients, "Not every connection that waited is accepted");
        }
        finally
        {
            RaceWindow.Hook = null;
        }

        Assert.True(joins > 1);
        Assert.Equal(1, listener.Rings.AcceptorCount);
        await listener.UnbindAsync().AsTask().WaitAsync(Served.Guard); // it is counted no more
        await accepting.WaitAsync(Served.Guard);
        using (var again = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))
            again.Bind(at); // its socket is closed: the address is free
        foreach (Socket client in clients)
            client.Dispose();
        foreach (ConnectionContext connection in accepted)
            await connection.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);
    }

    // Nothing told that a server under a rush accepted with one ring where it should have had four
    [RingsFact]
    public async Task A_ring_that_cannot_join_is_said_once_and_the_others_go_on()
    {
        const int Clients = 400; // six times 64: as many attempts
        var log = new Served.Said();
        RaceWindow.Hook = static site =>
        {
            if (site == RaceWindow.AcceptorBinding)
                throw new SocketException((int)SocketError.TooManyOpenSockets);
        };
        using var over = new Unhooked();
        (RingPool pool, KestrelListener listener, IPEndPoint at, Socket[] clients) = await ListenToARush(rings: 16, Clients, log: log);
        var accepted = new List<ConnectionContext>();
        Task accepting = AcceptAll(listener, accepted);
        await Wire.Until(() => accepted.Count == Clients, "Not every connection that waited is accepted");
        Assert.Equal(1, listener.Rings.AcceptorCount);
        string said = Assert.Single(log.ToString().Split("Warning: ", StringSplitOptions.RemoveEmptyEntries));
        Assert.StartsWith($"No other ring could join those that accept the connections to {at}", said, StringComparison.Ordinal);
        Assert.Contains(nameof(SocketException), said, StringComparison.Ordinal); // and why
        await listener.UnbindAsync().AsTask().WaitAsync(Served.Guard);
        await accepting.WaitAsync(Served.Guard);
        foreach (Socket client in clients)
            client.Dispose();
        foreach (ConnectionContext connection in accepted)
            await connection.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);
    }

    // The ring whose turn it is to join was refused its io_uring: the one behind it accepts in its place, and no connection goes to it
    [RingsFact]
    public async Task A_ring_that_runs_on_worker_threads_neither_accepts_nor_carries()
    {
        const int Clients = 400;
        (RingPool pool, KestrelListener listener, _, Socket[] clients) = await ListenToARush(rings: 16, Clients, onThreads: 4); // the second to accept
        var accepted = new List<ConnectionContext>();
        Task accepting = AcceptAll(listener, accepted);
        await Wire.Until(() => accepted.Count == Clients, "Not every connection that waited is accepted");
        Assert.Equal(4, listener.Rings.AcceptorCount);
        Assert.DoesNotContain(accepted, connection => Served.RingsOf(connection).Ring.OnThreads);
        await listener.UnbindAsync().AsTask().WaitAsync(Served.Guard);
        await accepting.WaitAsync(Served.Guard);
        foreach (Socket client in clients)
            client.Dispose();
        foreach (ConnectionContext connection in accepted)
            await connection.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);
    }

    // The rings stop accepting when nobody takes what they accepted, and go on once somebody does. With so few at a time they do that all along: a ring that was
    // not told to go on would leave the clients that follow in the queue of its socket, for good
    [RingsFact]
    public async Task Rings_that_wait_for_the_server_go_on_with_it()
    {
        const int Clients = 1500;
        var pool = new RingPool(new RingPoolOptions { Rings = 16 });
        Assert.True(pool.TryCarryStreams());
        var options = new RingTransportOptions { Pool = pool, Backlog = 128 };
        Socket socket = RingListener.Bind(new IPEndPoint(IPAddress.Loopback, 0), options, joins: false);
        var at = (IPEndPoint)socket.LocalEndPoint!;
        options.Backlog = 3; // of the rings alone: a socket that keeps so few refuses clients, which try again a second later
        var host = new KestrelListenerHost(System.Buffers.MemoryPool<byte>.Shared, NullLogger.Instance);
        var listener = new KestrelListener(new RingListener(new RingLoads(pool), socket, options, host), host);
        var random = new Random(1);
        int most = 0;
        var accepted = new List<ConnectionContext>();
        Task accepting = Task.Run(async () =>
        {
            while (await listener.AcceptAsync() is { } connection)
            {
                accepted.Add(connection);
                most = Math.Max(most, listener.Rings.WaitingCount);
                if (random.Next(4) == 0)
                    await Task.Delay(random.Next(2));
            }
        });
        var clients = new List<Socket>();
        while (clients.Count < Clients)
        {
            clients.AddRange(await Connect(at, 50)); // several at once, and no more than the sockets keep
            await Wire.Until(() => accepted.Count == clients.Count, "A connection is left in the queue of a socket");
        }

        Assert.InRange(most, 1, 60);
        await listener.UnbindAsync().AsTask().WaitAsync(Served.Guard);
        await accepting.WaitAsync(Served.Guard);
        clients.ForEach(static c => c.Dispose());
        foreach (ConnectionContext connection in accepted)
            await connection.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);
    }

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int setrlimit(int resource, in Interop.RLimit limit);

    // No descriptor is left: it is said, and the clients that wait are served once there are some again. The kernel looks at the limit as it is given the
    // operation, and not at each client
    [RingsFact]
    public async Task A_server_without_descriptors_accepts_again_once_it_has_some()
    {
        const int RLIMIT_NOFILE = 7, EMFILE = 24;
        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        Assert.True(pool.TryCarryStreams());
        pool.CodeRing(0);
        pool.CodeRing(1);
        var options = new RingTransportOptions { Pool = pool };
        Socket socket = RingListener.Bind(new IPEndPoint(IPAddress.Loopback, 0), options, joins: false);
        var log = new Served.Said();
        var host = new KestrelListenerHost(System.Buffers.MemoryPool<byte>.Shared, log);
        Socket[] clients = await Connect((IPEndPoint)socket.LocalEndPoint!, 5);
        Assert.Equal(0, Interop.Linux.getrlimit(RLIMIT_NOFILE, out Interop.RLimit limit));
        KestrelListener listener;
        try
        {
            Assert.Equal(0, setrlimit(RLIMIT_NOFILE, limit with { rlim_cur = 3 }));
            listener = new KestrelListener(new RingListener(new RingLoads(pool), socket, options, host), host);
            for (int i = 0; i < 5000 && log.ToString().Length == 0; i++)
                Thread.Sleep(1);
        }
        finally
        {
            Assert.Equal(0, setrlimit(RLIMIT_NOFILE, limit));
        }

        Assert.Contains(Interop.Linux.ErrorMessage(EMFILE), log.ToString(), StringComparison.Ordinal);
        for (int i = 0; i < clients.Length; i++)
        {
            ConnectionContext connection = (await listener.AcceptAsync().AsTask().WaitAsync(Served.Guard))!;
            await connection.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        }

        Array.ForEach(clients, static c => c.Dispose());
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);
    }

    private sealed class Holds(int milliseconds, TaskCompletionSource over) : RingWorkItem
    {
        public override void Execute() => RingThread.Current!.RunSoon((Action<object?>)(static s => ((Holds)s!).Hold()), this, null, request: false); // as code of a connection

        private void Hold()
        {
            Thread.Sleep(milliseconds);
            over.SetResult();
        }
    }

    private sealed class Starts(TaskCompletionSource started) : RingWorkItem
    {
        public override void Execute() => started.SetResult();
    }

    private sealed class Wakes : RingWorkItem
    {
        public override void Execute()
        {
        }
    }

    private sealed class Unhooked : IDisposable
    {
        public void Dispose()
        {
            RaceWindow.Hook = null;
            RingListener.MostDescriptors = 0;
        }
    }

    // A thousand clients that stayed were the end of a server that could have 1,024 files: .NET opens one for each thread that it makes, and ends the process when it cannot
    [RingsTheory]
    [InlineData(1)]
    [InlineData(8)]
    public async Task The_last_descriptors_are_not_for_connections(int rings)
    {
        const int Clients = 200, Free = 50;
        using var over = new Unhooked();
        var log = new Served.Said();
        (RingPool pool, KestrelListener listener, _, Socket[] clients) = await ListenToARush(rings, Clients, log: log, descriptors: Free);
        var accepted = new List<ConnectionContext>();
        Task accepting = AcceptAll(listener, accepted);
        try
        {
            long failures = 0;
            await Wire.Until(() => (failures = pool.CodeRings.Sum(static r => r.AcceptFailures)) > 0, "It never said that few descriptors are left");
            await Wire.Until(() => accepted.Count >= Free / 2, "Few are accepted"); // it says so before the loop has them all
            await Task.Delay(250);
            AssertTheLastAreFree();
            Assert.Contains("could not be accepted", log.ToString(), StringComparison.Ordinal);
            if (rings > 1) // nor while code holds the ring that accepts, in whose place another does
            {
                var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                listener.Rings.FirstRing.Post(new Holds(700, held));
                for (RingThread another = pool.CodeRings.First(r => r != listener.Rings.FirstRing); !held.Task.IsCompleted; await Task.Delay(2))
                    another.Post(new Wakes()); // whichever is awake sees to the others
                AssertTheLastAreFree();
            }

            for (int gone = 0; gone < Clients; gone++) // those that waited come as others leave
            {
                await Wire.Until(() => accepted.Count > gone, $"{gone} have left, and no other came");
                clients[gone].Dispose();
                await accepted[gone].DisposeAsync().AsTask().WaitAsync(Served.Guard);
            }

            await listener.UnbindAsync().AsTask().WaitAsync(Served.Guard);
            await accepting.WaitAsync(Served.Guard);
            await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
            await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        }
        finally
        {
            Array.ForEach(clients, static c => c.Dispose());
            await listener.UnbindAsync().AsTask().WaitAsync(Served.Guard); // one that failed would go on accepting, and take the descriptors of the next test
        }

        // Their numbers say it, and not how many connections there are: one more comes for each file that the rest of the process closes meanwhile. Each ring may have asked for one before another took the last
        void AssertTheLastAreFree()
        {
            int kept = RingListener.MostDescriptors - Math.Clamp(RingListener.MostDescriptors / 16, 32, 1024), last, count;
            lock (accepted)
                (last, count) = (accepted.Max(static c => Served.RingsOf(c).Descriptor), accepted.Count);
            Assert.True(last <= kept + rings + 1 && count < Clients, $"{count} connections, the last of which has descriptor {last}: those from {kept} on are kept");
        }
    }

    /// <summary>Another program of the same user, which would share the address: before, it had half of the connections, and neither of the two was told.</summary>
    [RingsFact]
    public async Task An_address_is_its_server_s_alone_until_one_of_its_rings_joins()
    {
        const int Clients = 300;
        (RingPool pool, KestrelListener listener, IPEndPoint at) = await Listen(rings: 8);
        Assert.Equal(SocketError.AddressAlreadyInUse, Assert.Throws<SocketException>(() => Sharing(at)).SocketErrorCode);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);

        Socket[] clients;
        (pool, listener, at, clients) = await ListenToARush(rings: 8, Clients);
        var accepted = new List<ConnectionContext>();
        Task accepting = AcceptAll(listener, accepted);
        await Wire.Until(() => accepted.Count == Clients, "Not every connection that waited is accepted");
        Assert.Equal(2, listener.Rings.AcceptorCount); // one joined, though the first had bound the address alone
        await listener.UnbindAsync().AsTask().WaitAsync(Served.Guard);
        await accepting.WaitAsync(Served.Guard);
        Array.ForEach(clients, static c => c.Dispose());
        foreach (ConnectionContext connection in accepted)
            await connection.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);

        static void Sharing(IPEndPoint at)
        {
            using var other = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            other.SetRawSocketOption(1 /* SOL_SOCKET */, 15 /* SO_REUSEPORT */, [1, 0, 0, 0]);
            other.Bind(at);
        }
    }

    // Rings that share an address must not let another server take it without a word
    [RingsFact]
    public async Task An_address_in_use_is_refused()
    {
        (RingPool pool, KestrelListener listener, IPEndPoint at) = await Listen(rings: 8);
        Assert.Equal(1, listener.Rings.AcceptorCount); // the others join when connections rush in, and not before
        var second = new RingTransportFactory(Microsoft.Extensions.Options.Options.Create(new RingKestrelOptions { Pool = pool }), new Memories(), NullLoggerFactory.Instance);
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
        const int Clients = 100;
        (RingPool pool, KestrelListener listener, _, Socket[] clients) = await ListenToARush(rings: 8, Clients);
        var accepted = new List<ConnectionContext>();
        Task accepting = AcceptAll(listener, accepted);
        await Wire.Until(() => accepted.Count == Clients, "Not every connection that waited is accepted");
        Assert.Equal(2, listener.Rings.AcceptorCount);
        Task disposing = pool.DisposeAsync().AsTask();
        await accepting.WaitAsync(Served.Guard);
        foreach (ConnectionContext connection in accepted)
            await connection.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        await disposing.WaitAsync(Served.Guard);
        await listener.DisposeAsync().AsTask().WaitAsync(Served.Guard);
        Array.ForEach(clients, c => c.Dispose());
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

        int[] counts = [.. server.Connections.GroupBy(c => Served.RingsOf(c).Ring).Select(g => g.Count())];
        Assert.Equal(Rings, counts.Length);
        Assert.All(counts, c => Assert.InRange(c, Each - 2, Each + 2)); // a ring that ran something at that moment was passed over
        Array.ForEach(clients, c => c.Dispose());
    }
}
