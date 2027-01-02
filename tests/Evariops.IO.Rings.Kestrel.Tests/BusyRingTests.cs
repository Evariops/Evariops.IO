using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>A ring whose peers answer at once: its completions never end, and the rest of its work must not wait for that.</summary>
public sealed class BusyRingTests : IDisposable
{
    // The ring handled completions for as long as there were some. A connection just accepted, or a response written on the
    // thread pool, waited up to half a second in its inbox under load; here, where completions never end, for ever
    [RingsFact]
    public async Task A_ring_whose_completions_never_end_still_does_what_is_posted_to_it()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        RingThread ring = pool.CodeRing(0);
        using var endless = new Endless(ring);
        ring.Post(new Item(endless.Start));
        try
        {
            await endless.Running.WaitAsync(TimeSpan.FromSeconds(10));
            for (int i = 0; i < 100; i++)
            {
                var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                ring.Post(new Item(done.SetResult));
                await done.Task.WaitAsync(TimeSpan.FromSeconds(10));
            }

            // Nothing is posted: its alarms, its regulation and those who watch it need it to turn all the same
            long turns = Volatile.Read(ref ring.Turns), before = endless.Completions;
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref ring.Turns) > turns + 100, TimeSpan.FromSeconds(10)), "the ring does not turn");
            Assert.True(endless.Completions > before, "the ring was not busy: this test shows nothing");
        }
        finally
        {
            await endless.Stop().WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    // One ring accepts for the whole server. A request that computed or slept on it kept every new client out, and a new
    // connection could be given to a ring that such a request held
    [RingsFact]
    public async Task New_connections_are_served_while_code_holds_a_ring()
    {
        using var release = new ManualResetEventSlim();
        RingThread? held = null;
        await using Served server = await Served.Start(context =>
        {
            if (context.Request.Path == "/hold" && RingThread.Current is { } ring)
            {
                Volatile.Write(ref held, ring);
                for (long end = Environment.TickCount64 + 20_000; !release.IsSet && Environment.TickCount64 < end;)
                    Thread.SpinWait(100); // nobody is told of this
            }

            return context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring");
        }, pool: new RingPool(new RingPoolOptions { Rings = 2, InlineBackoffFactor = 4 }));

        using (Socket first = await server.Connect())
        {
            await first.Get();
            await first.Answer();
            Assert.Equal(2, server.Pool.CodeRings.Count()); // whoever accepts has another ring to stand in for it from then on
        }

        for (int ring = 0; ring < 2; ring++)
        {
            // A connection of that ring, held by it at last: a request may be served on the thread pool at first
            release.Reset();
            held = null;
            Task? holding = null;
            for (int attempt = 0; held is null; attempt++)
            {
                Assert.True(attempt < 200, "No request holds that ring");
                Socket client = await server.Connect();
                _kept.Add(client);
                await client.Get();
                await client.Answer();
                if (Served.RingsOf(server.Connections[^1]).Ring != server.Pool.CodeRings.ElementAt(ring))
                    continue;
                await client.Get("/hold");
                holding = client.Answer();
                await Wire.Until(() => held is { IsHeld: true } || holding.IsCompleted, "The request does not begin"); // for less than 400 µs, its ring looks at work, and is given connections
            }

            try
            {
                for (int i = 0; i < 10; i++)
                {
                    using Socket late = await server.Connect();
                    await late.Get();
                    Task answer = late.Answer(); // the ring is held for 20 s
                    Assert.True(await Task.WhenAny(answer, Task.Delay(10_000)) == answer, $"Connection {i} got no answer while ring {held.Index} was held, {server.Connections.Length} accepted. "
                        + $"Thread pool: {ThreadPool.ThreadCount} threads, {ThreadPool.PendingWorkItemCount} waiting.\n{server.Pool.DebugState}");
                    await answer;
                    Assert.NotEqual(held, Served.RingsOf(server.Connections[^1]).Ring);
                }
            }
            finally
            {
                release.Set();
            }

            await holding!;
        }
    }

    /// <summary>
    /// Code that waits without the ring being told (it put its context aside) or computes for long stops the connections of its ring, for good perhaps. Nobody could see it without a tool:
    /// the application's own log says it, once, and which ring. What waits and says so holds none.
    /// </summary>
    [RingsFact]
    public async Task The_log_says_once_that_code_holds_a_ring_for_long()
    {
        using var release = new ManualResetEventSlim();
        RingThread? held = null, waited = null;
        await using Served server = await Served.Start(context =>
        {
            if (context.Request.Path == "/waits" && RingThread.Current is { } told)
            {
                Volatile.Write(ref waited, told);
                Task.Delay(1500).Wait();
            }
            else if (context.Request.Path == "/hold" && RingThread.Current is { } ring)
            {
                Volatile.Write(ref held, ring);
                SynchronizationContext? own = SynchronizationContext.Current;
                SynchronizationContext.SetSynchronizationContext(null);
                release.Wait(Served.Guard);
                SynchronizationContext.SetSynchronizationContext(own);
            }

            return context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring");
        }, pool: new RingPool(new RingPoolOptions { Rings = 2, InlineBackoffFactor = 4 }));
        await Ask("/waits", () => waited is not null);
        Assert.DoesNotContain("held ring", server.Log.ToString());
        Task holding = Ask("/hold", () => held is not null);
        try
        {
            await Wire.Until(() => Count(server.Log.ToString()) > 0, "Nothing is said");
            for (int i = 0; i < 100; i++) // the other ring looks at it again and again
            {
                using Socket other = await server.Connect();
                await other.Get();
                await other.Answer();
            }

            Assert.Equal(1, Count(server.Log.ToString()));
            Assert.Contains($"Code for the request GET /hold has held ring {held!.Index} for", server.Log.ToString()); // asked by another ring, while the request runs
        }
        finally
        {
            release.Set();
        }

        await holding;
        await Task.Delay(100); // the ring says nothing more as that code returns
        Assert.Equal(1, Count(server.Log.ToString()));

        static int Count(string log) => log.Split("held ring").Length - 1;

        async Task Ask(string path, Func<bool> onRing)
        {
            for (int attempt = 0; !onRing(); attempt++)
            {
                Assert.True(attempt < 200, $"{path} is never served on a ring");
                using Socket client = await server.Connect();
                await client.Get();
                await client.Answer();
                await client.Get(path);
                await client.Answer().WaitAsync(Served.Guard);
            }
        }
    }

    /// <summary>
    /// The rings of a quiet server sleep, and look at the others once a second: most of the code that held one for a second or two was never said. The ring that it held says it, and which: the request, by
    /// its endpoint, or by its path without one; or the method, once that has awaited something. Until then it runs in the server's own, whose name led nowhere.
    /// </summary>
    [RingsTheory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Code_that_held_a_ring_and_has_returned_is_said_too(bool hasAwaited, bool hasEndpoint)
    {
        RingThread? held = null;
        long before = 0;
        async Task Serves(HttpContext context)
        {
            if (context.Request.Path.StartsWithSegments("/hold"))
            {
                if (hasAwaited)
                    await Task.Yield();
                if (RingThread.Current is { } ring)
                {
                    before = ring.HeldTicks;
                    Volatile.Write(ref held, ring);
                    Thread.Sleep(1100);
                }
            }

            await context.Response.WriteAsync("ok");
        }

        await using Served server = await Served.Start(Serves, pool: new RingPool(new RingPoolOptions { Rings = 4, InlineBackoffFactor = 4 }), services: static b => b.Services.AddRouting(), pipeline: app =>
        {
            if (hasEndpoint)
                app.UseRouting().UseEndpoints(e => e.MapGet("/hold/{id}", (RequestDelegate)Serves).WithDisplayName("The held one"));
        });
        int sure = 0, doubtful = 0; // the ring takes off the collector's pauses, and the time that its thread waited for a processor: on a machine at work, one may have been shorter for it, and was said or not
        for (long start = Environment.TickCount64; sure < 3; await Task.Delay(5)) // a ring that was held takes no such code for some seconds
        {
            Assert.True(Environment.TickCount64 - start < Served.Guard.TotalMilliseconds, "It never holds a ring");
            using Socket client = await server.Connect();
            await client.Get();
            await client.Answer();
            await client.Get("/hold/1");
            await client.Answer().WaitAsync(Served.Guard);
            if (Interlocked.Exchange(ref held, null) is not { } ring)
                continue;
            long counted = 0;
            for (int i = 0; i < 100 && (counted = Volatile.Read(ref ring.HeldTicks) - before) < Stopwatch.Frequency / 2; i++)
                await Task.Delay(10); // it counts once the answer has left; on a machine at work, perhaps nothing
            if (counted > Stopwatch.Frequency * 1.05)
                sure++;
            else
                doubtful++; // however short: another ring may have seen it, and said it, before all of that was known
        }

        await Wire.Until(() => Lines().Length >= sure, $"Fewer than {sure} are said");
        await Task.Delay(100);
        Assert.InRange(Lines().Length, sure, sure + doubtful);
        // Once code that had awaited has returned, the server has gone on: its method alone is known, if it has a state machine to tell it. While it still holds the ring, another one reads the request, unless
        // its connection has gone to live elsewhere
        string request = $"for the request {(hasEndpoint ? "The held one" : "GET /hold/1")}", method = $"in {typeof(BusyRingTests).FullName}.";
        Assert.All(Lines(), line =>
        {
            bool isNamed = line.Contains(request, StringComparison.Ordinal);
            Assert.Equal(isNamed, line.Contains("for the request", StringComparison.Ordinal)); // its own, and no other
            Assert.True(hasAwaited ? !isNamed || line.Contains("has held", StringComparison.Ordinal) : isNamed, line);
#if !RUNTIME_ASYNC
            Assert.Equal(hasAwaited, line.Contains(method, StringComparison.Ordinal));
#endif
        });

        string[] Lines() => AboutHolds(server);
    }

    private static string[] AboutHolds(Served server) => [.. server.Log.ToString().Split('\n').Where(static l => l.Contains("held ring", StringComparison.Ordinal))];

    /// <summary>
    /// Whether the ring counted a hold of more than a second since. What the collector takes, and the wait for a processor, are not the code's: on a machine at work, one that lasted for longer may be too short to be said.
    /// </summary>
    private static async Task<bool> IsToBeSaid(RingThread ring, long before)
    {
        for (int i = 0; i < 100; i++)
        {
            if (Volatile.Read(ref ring.HeldTicks) - before > Stopwatch.Frequency * 1.05)
                return true;
            await Task.Delay(10); // it counts once the answer has left
        }

        return false;
    }

    /// <summary>A client sends two requests at once. The first held the ring after an await, and the second follows it there, in the same piece: it is not the one to name.</summary>
    [RingsFact]
    public async Task A_request_is_not_named_for_what_the_one_before_it_did()
    {
        RingThread? held = null;
        long before = 0;
        await using Served server = await Served.Start(async context =>
        {
            if (context.Request.Path == "/first")
            {
                await Task.Yield();
                if (RingThread.Current is { } ring)
                {
                    before = ring.HeldTicks;
                    Volatile.Write(ref held, ring);
                    Thread.Sleep(1200);
                }
            }

            await context.Response.WriteAsync("ok");
        }, pool: new RingPool(new RingPoolOptions { Rings = 4, InlineBackoffFactor = 4 }));
        bool isSure = false;
        for (long start = Environment.TickCount64; !isSure; await Task.Delay(5))
        {
            Assert.True(Environment.TickCount64 - start < Served.Guard.TotalMilliseconds, "It never holds a ring for long");
            using Socket client = await server.Connect();
            await client.Get();
            await client.Answer();
            await client.Write("GET /first HTTP/1.1\r\nHost: a\r\n\r\nGET /second HTTP/1.1\r\nHost: a\r\n\r\n");
            await client.Exactly(2 * "HTTP/1.1 200 OK\r\n".Length).WaitAsync(Served.Guard);
            await Task.Delay(20);
            isSure = Interlocked.Exchange(ref held, null) is { } ring && await IsToBeSaid(ring, before);
        }

        await Wire.Until(() => server.Log.ToString().Contains("held ring", StringComparison.Ordinal), "Nothing is said");
        Assert.DoesNotContain("/second", string.Join('\n', AboutHolds(server)), StringComparison.Ordinal);
    }

    /// <summary>One after the other on the same ring: each hold has the name of its own request.</summary>
    [RingsFact]
    public async Task Each_hold_of_a_ring_names_its_own_request()
    {
        RingThread? held = null;
        long before = 0;
        await using Served server = await Served.Start(context =>
        {
            if (context.Request.Path.StartsWithSegments("/hold") && RingThread.Current is { } ring)
            {
                before = ring.HeldTicks;
                Volatile.Write(ref held, ring);
                Thread.Sleep(1200);
            }

            return context.Response.WriteAsync("ok");
        }, pool: new RingPool(new RingPoolOptions { Rings = 1, InlineBackoffFactor = 2 }));
        foreach (string path in (string[])["/hold/a", "/hold/b"])
        {
            bool isSure = false;
            for (long start = Environment.TickCount64; !isSure; await Task.Delay(5))
            {
                Assert.True(Environment.TickCount64 - start < Served.Guard.TotalMilliseconds, "It never holds the ring for long");
                using Socket client = await server.Connect();
                await client.Get();
                await client.Answer();
                await client.Get(path);
                await client.Answer().WaitAsync(Served.Guard);
                isSure = Interlocked.Exchange(ref held, null) is { } ring && await IsToBeSaid(ring, before);
            }

            await Wire.Until(() => AboutHolds(server) is [.., var last] && last.Contains($"GET {path} ", StringComparison.Ordinal), $"{path} is not said");
        }
    }

    /// <summary>A path is a client's: it writes no line of its own in the log, and does not fill it.</summary>
    [Fact]
    public void What_a_client_sent_is_cleaned_before_it_goes_to_the_log()
    {
        Assert.Equal("GET /a??Error: b?", Name("/a\r\nError: b\u2028"));
        Assert.Equal("GET /" + new string('x', 99) + "…", Name("/" + new string('x', 5000)));
        Assert.Null(Name("")); // between two requests, the server has none
        Assert.Null(KestrelListenerHost.NameOf(null));
        Assert.Null(KestrelListenerHost.NameOf(new object()));

        static string? Name(string path)
        {
            var features = new FeatureCollection();
            features.Set<IHttpRequestFeature>(new HttpRequestFeature { Method = "GET", Path = path });
            return KestrelListenerHost.NameOf(features);
        }
    }

    // A ring that works looks held for a moment too, and more so when the machine is loaded: between that one and the one
    // that code holds for good, the choice went to whichever had fewer connections
    [RingsFact]
    public async Task A_new_connection_goes_to_a_ring_that_works_rather_than_to_one_that_is_stuck()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        await using var another = new RingPool(new RingPoolOptions { Rings = 1 });
        RingThread stuck = pool.CodeRing(0), works = pool.CodeRing(1), accepting = another.CodeRing(0); // one that carries no connection
        var loads = new RingLoads(pool);
        for (int i = 0; i < 200; i++)
            loads.Add(accepting, listening: works);
        for (int i = 0; i < 90; i++)
            loads.Remove(stuck); // it has fewer
        using var over = new ManualResetEventSlim();
        stuck.Post(new Holding(stuck, over));
        try
        {
            await Wire.Until(() => stuck.IsStuck(Stopwatch.GetTimestamp()), "The code does not hold its ring");
            for (int seen = 0, i = 0; seen < 20; i++)
            {
                Assert.True(i < 1000, "The working ring is never seen at work");
                using var piece = new ManualResetEventSlim();
                var holding = new Holding(works, piece);
                works.Post(holding);
                SpinWait.SpinUntil(() => works.IsHeld);
                RingThread chosen = loads.Add(accepting, listening: works);
                bool worked = works.IsHeld && !works.IsStuck(Stopwatch.GetTimestamp());
                piece.Set();
                await holding.Over.WaitAsync(TimeSpan.FromSeconds(10)); // it reads the event no more
                loads.Remove(chosen);
                if (!worked)
                    continue; // this thread was kept from its processor meanwhile
                Assert.NotSame(stuck, chosen);
                seen++;
            }
        }
        finally
        {
            over.Set();
        }
    }

    /// <summary>A piece of code that holds its ring until it is told.</summary>
    private sealed class Holding(RingThread ring, ManualResetEventSlim until) : RingWorkItem
    {
        private readonly TaskCompletionSource _over = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Over => _over.Task;

        public override void Execute()
        {
            RingThread.OuterPiece since = ring.EnterCode(this);
            for (long end = Environment.TickCount64 + 20_000; !until.IsSet && Environment.TickCount64 < end;)
                Thread.SpinWait(100);
            ring.LeaveCode(since);
            _over.SetResult();
        }
    }

    private readonly List<Socket> _kept = [];

    public void Dispose() => _kept.ForEach(s => s.Dispose());

    internal sealed class Item(Action action) : RingWorkItem
    {
        public override void Execute() => action();
    }

    /// <summary>
    /// Two sockets the kernel watches for the ring. What one receives is taken, and answered by a byte for the other, which
    /// is watched already: the next completion is there before the ring looks for it.
    /// </summary>
    internal sealed class Endless(RingThread ring) : IDisposable
    {
        private readonly TaskCompletionSource _running = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Side[] _sides = [new(), new()];
        private bool _stopping;
        private long _completions;

        public Task Running => _running.Task;

        public long Completions => Volatile.Read(ref _completions);

        public void Start()
        {
            for (int i = 0; i < 2; i++)
            {
                _sides[i].Of = (this, i);
                _sides[i].Id = ring.AddStream(_sides[i]);
                Watch(_sides[i]);
            }

            ring.Uring!.Submit();
            _sides[0].Peer.Send([1]);
        }

        public Task Stop()
        {
            Volatile.Write(ref _stopping, true);
            return _stopped.Task;
        }

        private void Watch(Side side) => Assert.True(ring.Uring!.AwaitBytes((int)side.Watched.Handle, side.Id));

        private void Received(int i)
        {
            Side side = _sides[i], other = _sides[1 - i];
            Volatile.Write(ref _completions, _completions + 1);
            if (_completions == 1_000)
                _running.SetResult();
            side.Watched.Receive(new byte[1]);
            if (Volatile.Read(ref _stopping))
            {
                ring.RemoveStream(side.Id); // the other goes when its own byte comes
                if (ring.StreamCount > 0)
                    other.Peer.Send([1]);
                else
                    _stopped.SetResult();
                return;
            }

            Watch(side);
            other.Peer.Send([1]);
        }

        public void Dispose()
        {
            foreach (Side side in _sides)
                side.Dispose();
        }

        private sealed class Side : IRingStream, IDisposable
        {
            public Side()
            {
                using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
                listener.Listen();
                Peer = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
                Peer.Connect(listener.LocalEndPoint!);
                Watched = listener.Accept();
            }

            public Socket Peer { get; }

            public Socket Watched { get; }

            public int Id { get; set; }

            public (Endless Endless, int Index) Of { get; set; }

            public void Completed(StreamOp op, int result, uint flags) => Of.Endless.Received(Of.Index);

            public void RingStopping()
            {
            }

            public void Dispose()
            {
                Peer.Dispose();
                Watched.Dispose();
            }
        }
    }
}
