using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Microsoft.AspNetCore.Http;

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
                if (((RingConnection)server.Connections[^1]).Ring != server.Pool.CodeRings.ElementAt(ring))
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
                    Assert.NotEqual(held, ((RingConnection)server.Connections[^1]).Ring);
                }
            }
            finally
            {
                release.Set();
            }

            await holding!;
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
