using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Http;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>Connections that go to live on another ring (RingThread.Balance, RingConnection.MoveTo): when they do, and that nobody sees it.</summary>
[Collection("Alone")] // rings that sleep, beside one that does not: on a machine that others keep busy, none does
public sealed class MovingTests
{
    private const int Rings = 4;

    private static RingThread RingOf(Served server, int connection) => Served.RingsOf(server.Connections[connection]).Ring;

    /// <summary>Connections, in the order the server has them, that have each been served once.</summary>
    private static Task<Socket[]> Connect(Served server, int count) => Connect(server, 0, count);

    /// <summary>The same, beside those the server had.</summary>
    private static async Task<Socket[]> Connect(Served server, int before, int count)
    {
        var clients = new Socket[count];
        for (int i = 0; i < count; i++)
        {
            clients[i] = await server.Connect();
            await clients[i].Get();
            await clients[i].Answer();
        }

        Assert.Equal(before + count, server.Connections.Length);
        return clients;
    }

    private static Task<Served> Start(RequestDelegate serve) => Served.Start(serve, pool: new RingPool(new RingPoolOptions { Rings = Rings }));

    private static void Compute(double microseconds)
    {
        for (long end = Stopwatch.GetTimestamp() + (long)(microseconds * Stopwatch.Frequency / 1e6); Stopwatch.GetTimestamp() < end;)
            Thread.SpinWait(10);
    }

    // They were served one after the other by the ring that received them, whatever the others had to do: 9,400 requests of 100 us a second for
    // eight connections, with sixteen processors
    [RingsFact]
    public async Task Connections_that_crowd_one_ring_spread_over_those_that_sleep()
    {
        if (Environment.ProcessorCount == 1)
            return; // a ring sleeps there each time its clients run: it is never short of sleep
        await using Served server = await Start(context =>
        {
            Compute(100);
            return context.Response.WriteAsync("done");
        });
        Socket[] clients = await Connect(server, Rings * Rings); // a few on each
        try
        {
            RingThread crowded = RingOf(server, 0);
            int[] busy = [.. Enumerable.Range(0, clients.Length).Where(i => RingOf(server, i) == crowded)];
            Assert.Equal(Rings, busy.Length);

            // As many rings at work as the machine can keep so: their clients need the other half of its processors. With fewer, a ring that
            // still has two connections sleeps while these wait for a processor
            int expected = Math.Clamp(Environment.ProcessorCount / 2, 2, busy.Length);
            bool Spread() => busy.Select(i => RingOf(server, i)).Distinct().Count() >= expected;
            long end = Environment.TickCount64 + (long)Served.Guard.TotalMilliseconds;
            await Task.WhenAll(busy.Select(i => Task.Run(async () =>
            {
                while (!Spread() && Environment.TickCount64 < end)
                {
                    await clients[i].Get();
                    Assert.Equal("done", Encoding.ASCII.GetString((await clients[i].Answer()).Body));
                }
            })));
            Assert.True(Spread(), $"{expected} rings expected, still on {string.Join(", ", busy.Select(i => RingOf(server, i).Index))}.\n{server.Pool.DebugState}");
            Assert.True(crowded.Given > 0);
        }
        finally
        {
            Array.ForEach(clients, c => c.Dispose());
        }
    }

    // Two that take turns: as one is given, the other is with its client, and the ring has nothing else to do. It took the connection back at once,
    // before the one it had woken could look, and gave it again at the same point of the same requests: 16,000 times in 30 seconds, in vain
    [RingsFact]
    public async Task What_a_ring_gives_while_it_has_nothing_else_to_do_is_taken()
    {
        if (Environment.ProcessorCount < 4)
            return; // the clients leave no processor to a second ring
        await using Served server = await Start(context =>
        {
            Compute(100);
            return context.Response.WriteAsync("done");
        });
        for (int round = 0; round < 5; round++)
        {
            Socket[] clients = await Connect(server, server.Connections.Length, Rings * 2);
            try
            {
                int last = server.Connections.Length - clients.Length;
                RingThread crowded = RingOf(server, last);
                int[] busy = [.. Enumerable.Range(0, clients.Length).Where(i => RingOf(server, last + i) == crowded)];
                Assert.True(busy.Length >= 2);
                busy = busy[..2];
                long given = crowded.Given;
                bool Apart() => RingOf(server, last + busy[0]) != RingOf(server, last + busy[1]);
                long end = Environment.TickCount64 + (long)Served.Guard.TotalMilliseconds;
                await Task.WhenAll(busy.Select(i => Task.Run(async () =>
                {
                    while (!Apart() && Environment.TickCount64 < end)
                    {
                        await clients[i].Get();
                        await clients[i].Answer();
                    }
                })));
                Assert.True(Apart(), $"Still together.\n{server.Pool.DebugState}");
                Assert.InRange(crowded.Given - given, 1, 100); // once is enough, unless a send keeps the connection there at that moment
            }
            finally
            {
                Array.ForEach(clients, c => c.Dispose());
            }
        }
    }

    // A ring looked for one that sleeps, and found none any more. Meanwhile another gave something, was told that a ring was on its way, and slept on
    // that: nobody came, and the request waited for the second that a sleep lasts
    [RingsFact]
    public async Task What_a_ring_gives_never_waits_for_one_that_is_not_coming()
    {
        var goesOn = new bool[Rings * 2];
        var began = new bool[Rings * 2];
        await using Served server = await Start(async context =>
        {
            if (int.TryParse(context.Request.Path.Value!.AsSpan(1), out int mine))
            {
                Volatile.Write(ref began[mine], true);
                while (Volatile.Read(ref goesOn[mine]))
                    await Task.Yield(); // one piece of code after the other: its ring does not sleep meanwhile
            }

            await context.Response.WriteAsync("done");
        });
        Socket[] clients = await Connect(server, Rings * 2);
        int[][] on = [.. Enumerable.Range(0, clients.Length).GroupBy(i => RingOf(server, i)).Select(ring => ring.ToArray())];
        Assert.Equal(Rings, on.Length);
        Assert.All(on, ring => Assert.Equal(2, ring.Length));
        (int[] looker, int[] giver, int sleeper, int other) = (on[0], on[1], on[2][0], on[3][0]);
        RingThread looks = RingOf(server, looker[0]), gives = RingOf(server, giver[0]), sleeps = RingOf(server, sleeper);

        void Keep(int client)
        {
            Volatile.Write(ref goesOn[client], true);
            clients[client].Send(Encoding.ASCII.GetBytes($"GET /{client} HTTP/1.1\r\nHost: a\r\n\r\n"));
        }

        void Until(Func<bool> condition, string what)
        {
            for (long end = Environment.TickCount64 + 10_000; !condition(); Thread.Yield())
            {
                if (Environment.TickCount64 > end)
                    throw new TimeoutException(what);
            }
        }

        bool AnySleeps() => Enumerable.Range(0, Rings).Any(i => server.Pool.CodeRingAt(i) is { OffersItself: true });
        Exception? failed = null;
        int step = 0;
        long since = 0;
        RaceWindow.Hook = site =>
        {
            try
            {
                if (RingThread.Current != looks)
                    return;
                if (site == RaceWindow.SleeperSeen && step == 0)
                {
                    step = 1; // all the others wake, for their own clients
                    Array.ForEach([giver[0], sleeper, other], Keep);
                    Until(() => Volatile.Read(ref began[giver[0]]) && Volatile.Read(ref began[sleeper]) && Volatile.Read(ref began[other]) && !AnySleeps(), "They do not wake");
                }
                else if (site == RaceWindow.NobodyToWake && step == 1)
                {
                    step = 2; // one of them sleeps again, another gives it something, and sleeps in its turn
                    Volatile.Write(ref goesOn[sleeper], false);
                    Until(() => sleeps.OffersItself, "It does not sleep");
                    Keep(giver[1]);
                    Until(() => Volatile.Read(ref gives.Given) > 0, "It does not give");
                    Array.Clear(goesOn);
                    Thread.Sleep(50); // its other answer has left
                    Until(() => gives.OffersItself, "It does not sleep on what it gave");
                    since = Environment.TickCount64;
                }
            }
            catch (Exception e)
            {
                failed = e;
                Array.Clear(goesOn);
            }
        };
        try
        {
            Array.ForEach(looker, Keep);
            foreach (int client in (int[])[.. looker, .. giver, sleeper, other])
                Assert.Equal("done", Encoding.ASCII.GetString((await clients[client].Answer()).Body));
            long took = Environment.TickCount64 - since;
            RaceWindow.Hook = null;
            Assert.Null(failed);
            Assert.Equal(2, step);
            Assert.Equal(0, server.Pool.CodeRings.Sum(r => r.WaitTimeouts));
            Assert.True(took < 700, $"What was given waited {took} ms");
        }
        finally
        {
            RaceWindow.Hook = null;
            Array.Clear(goesOn);
            Array.ForEach(clients, c => c.Dispose());
        }
    }

    // It would keep any other as busy, and go from one to the next for ever
    [RingsFact]
    public async Task A_connection_that_keeps_its_ring_busy_by_itself_stays()
    {
        const int Pieces = 5000;
        await using Served server = await Start(async context =>
        {
            if (context.Request.Path == "/pieces")
            {
                for (int i = 0; i < Pieces; i++)
                    await Task.Yield(); // each is a piece of code that the ring has at once: it does not sleep meanwhile
            }

            await context.Response.WriteAsync("done");
        });
        Socket[] clients = await Connect(server, 2 * Rings);
        try
        {
            RingThread ring = RingOf(server, 0);
            long given = ring.Given;
            for (int i = 0; i < 5; i++)
            {
                await clients[0].Get("/pieces");
                await clients[0].Answer();
            }

            Assert.Same(ring, RingOf(server, 0));
            Assert.Equal(given, ring.Given);
        }
        finally
        {
            Array.ForEach(clients, c => c.Dispose());
        }
    }

    // The rest of a request, posted to the ring its connection leaves. Run for the other ring, from this one's thread, it would go into the
    // other's own queue, where two threads then write
    [RingsFact]
    public async Task What_was_posted_to_the_ring_a_connection_left_runs_there()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        RingThread left = pool.CodeRing(0), next = pool.CodeRing(1);
        var context = new RingRequestContext(left, ofConnection: true);
        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        left.Post(new Holding(held, release));
        Assert.True(held.Wait(Served.Guard));
        var ran = new TaskCompletionSource<RingThread?>(TaskCreationOptions.RunContinuationsAsynchronously);
        context.Post(_ => ran.SetResult(RingThread.Current), null);
        context.Ring = next;
        release.Set();
        Assert.Same(left, await ran.Task.WaitAsync(Served.Guard));
    }

    /// <summary>Keeps a ring until it is told: not code of the application, which the ring would be said to be held by.</summary>
    private sealed class Holding(ManualResetEventSlim held, ManualResetEventSlim release) : RingWorkItem
    {
        public override void Execute()
        {
            held.Set();
            release.Wait(Served.Guard);
        }
    }

    // Sent from ring to ring without a pause, while it receives, sends, waits for a slow reader, awaits other threads and computes
    [RingsFact]
    public async Task Nobody_sees_a_connection_move()
    {
        const int Clients = 12, Requests = 150;
        byte[] large = Wire.Bytes(700_000, seed: 7);
        await using Served server = await Start(async context =>
        {
            switch (context.Request.Path.Value)
            {
                case "/echo":
                    var body = new MemoryStream();
                    await context.Request.Body.CopyToAsync(body);
                    context.Response.ContentLength = body.Length;
                    await context.Response.Body.WriteAsync(body.GetBuffer().AsMemory(0, (int)body.Length));
                    break;
                case "/large":
                    context.Response.ContentLength = large.Length;
                    await context.Response.Body.WriteAsync(large); // more than the sockets hold: the writer waits for its reader
                    break;
                case "/pieces":
                    for (int i = 0; i < 5; i++)
                    {
                        await context.Response.WriteAsync($"{i} ");
                        await context.Response.Body.FlushAsync();
                        if (i % 2 == 0)
                            await Task.Yield();
                        else
                            await Task.Delay(1);
                    }

                    break;
                default:
                    Compute(30);
                    await context.Response.WriteAsync("done");
                    break;
            }
        });
        Socket[] clients = await Connect(server, Clients);
        RingThread[] rings = [.. server.Pool.CodeRings];
        Assert.Equal(Rings, rings.Length);
        using var over = new CancellationTokenSource();
        int moves = 0;
        Task mover = Task.Factory.StartNew(() =>
        {
            var random = new Random(3);
            var last = new RingThread[Clients];
            while (!over.IsCancellationRequested)
            {
                int at = random.Next(Clients);
                var connection = Served.RingsOf(server.Connections[at]);
                if (last[at] is { } before && before != connection.Ring)
                    moves++;
                last[at] = connection.Ring;
                connection.MoveTo(rings[random.Next(Rings)]);
                Thread.SpinWait(random.Next(2000));
            }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        try
        {
            await Task.WhenAll(clients.Select((client, n) => Task.Run(async () =>
            {
                var random = new Random(n);
                for (int i = 0; i < Requests; i++)
                {
                    switch (random.Next(4))
                    {
                        case 0:
                            byte[] sent = Wire.Bytes(random.Next(1, 200_000), seed: i);
                            await client.Write($"POST /echo HTTP/1.1\r\nHost: a\r\nContent-Length: {sent.Length}\r\n\r\n");
                            await client.Write(sent);
                            Wire.Same(sent, (await client.Answer()).Body);
                            break;
                        case 1:
                            await client.Get("/large");
                            if (random.Next(2) == 0)
                                await Task.Delay(2);
                            Wire.Same(large, (await client.Answer()).Body);
                            break;
                        case 2:
                            await client.Get("/pieces");
                            Assert.Equal("0 1 2 3 4 ", Encoding.ASCII.GetString((await client.Answer()).Body));
                            break;
                        default:
                            await client.Get();
                            Assert.Equal("done", Encoding.ASCII.GetString((await client.Answer()).Body));
                            break;
                    }
                }
            })));
        }
        finally
        {
            over.Cancel();
            await mover;
            Array.ForEach(clients, c => c.Dispose());
        }

        Assert.True(moves > Clients, $"{moves} moves: this test shows nothing");
        await Task.WhenAll(server.Connections.Select(c => c.Ended)).WaitAsync(Served.Guard);
    }

    // On its way from one ring to another, a connection is known to neither: it ends all the same
    [RingsFact]
    public async Task A_connection_that_moves_as_everything_stops_ends()
    {
        for (int round = 0; round < 20; round++)
        {
            Served server = await Start(context => context.Response.WriteAsync("done"));
            Socket[] clients = await Connect(server, 2 * Rings);
            IRingConnectionFeature[] connections = server.Connections;
            RingThread[] rings = [.. server.Pool.CodeRings];
            using var over = new CancellationTokenSource();
            Task mover = Task.Factory.StartNew(() =>
            {
                var random = new Random(round);
                while (!over.IsCancellationRequested)
                    Served.RingsOf(connections[random.Next(connections.Length)]).MoveTo(rings[random.Next(rings.Length)]);
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            try
            {
                Array.ForEach(clients[..Rings], c => c.Dispose()); // the clients leave some, the pool ends the others
                if (round % 2 == 0)
                    await server.Pool.DisposeAsync().AsTask().WaitAsync(Served.Guard);
                await Task.WhenAll(connections[..Rings].Select(c => c.Ended)).WaitAsync(Served.Guard);
                await server.DisposeAsync();
                await Task.WhenAll(connections.Select(c => c.Ended)).WaitAsync(Served.Guard);
            }
            finally
            {
                over.Cancel();
                await mover;
                Array.ForEach(clients, c => c.Dispose());
            }
        }
    }
}
