using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Http;
using static Evariops.IO.Rings.Kestrel.Tests.Served;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>
/// The application's code on a ring: an await brings a request back there, and a request that blocks does not keep the ring
/// from its other connections, nor from what the request waits for.
/// </summary>
public class RequestTests
{
    /// <summary>
    /// A server on one ring, and two connections whose requests it serves there. /block runs what is given, at most once on the
    /// ring: code that blocked goes to the thread pool for a while.
    /// </summary>
    private static async Task<(Served Server, Socket Quick, Socket Blocked)> StartWarm(Func<HttpContext, Task> block, Action<Microsoft.AspNetCore.Server.Kestrel.Core.KestrelServerOptions>? kestrel = null, RingPool? pool = null)
    {
        Served server = await Start(context =>
        {
            if (context.Request.Path == "/block")
                return block(context);
            context.Request.Headers.TryGetValue("x", out _);
            return context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring");
        }, pool: pool ?? Brief(), kestrel: k =>
        {
            k.AllowSynchronousIO = true;
            kestrel?.Invoke(k);
        });
        Socket quick = await server.Connect(), blocked = await server.Connect();
        await OnRing(blocked); // Kestrel begins a connection on the thread pool, and serves there a first request that has come by then
        await OnRing(quick);
        return (server, quick, blocked);
    }

    /// <summary>A pool of one ring, that takes requests again soon after a piece of code held it: what a test waits for as it starts.</summary>
    private static RingPool Brief() => new(new RingPoolOptions { Rings = 1, InlineBackoffFactor = 4 });

    /// <summary>Asks until ten answers in a row come from a ring: code that runs for the first time is compiled there, which may hold it.</summary>
    private static async Task OnRing(Socket client)
    {
        long start = Stopwatch.GetTimestamp();
        for (int inRow = 0; inRow < 10;)
        {
            Assert.True(Stopwatch.GetElapsedTime(start) < Guard, "The ring never serves ten requests in a row");
            inRow = await Ask(client) == "ring" ? inRow + 1 : 0;
        }
    }

    private static async Task<string> Ask(Socket client, string path = "/")
    {
        await client.Get(path);
        return Encoding.ASCII.GetString((await client.Answer()).Body);
    }

    private static RingThread RingOf(Served server) => server.Pool.CodeRings.Single();

    // On one processor, requests of one connection that block followed each other on the only thread of the pool, each there
    // before the other had ended: the other connections waited until the pool made a thread, 0.6 s
    [RingsTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Requests_that_block_on_the_thread_pool_let_what_was_queued_before_go_first(bool warm)
    {
        var late = new List<bool>();
        await using Served server = await Start(context =>
        {
            Assert.Null(RingThread.Current);
            late.Add(PoolTurn.IsOver(context.Features)); // what the one before took of the thread would count against this one
            Thread.Sleep(30);
            return context.Response.WriteAsync("ok");
        }, transport: t => t.ResumeOnThreadPool = true);
        using Socket client = await server.Connect();
        if (warm) // the connection waits for its requests, as most do; a new one is served where it was accepted
        {
            await client.Get();
            await client.Answer();
            await Task.Delay(50);
        }

        await client.Write(string.Concat(Enumerable.Repeat("GET / HTTP/1.1\r\nHost: a\r\n\r\n", 3)) + "GET / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
        Assert.Equal(4, Encoding.ASCII.GetString(await client.Rest()).Split("HTTP/1.1 200").Length - 1);
        Assert.All(late, Assert.False);
    }

    [RingsFact]
    public async Task A_request_goes_on_on_its_ring_after_what_it_awaits()
    {
        await using Served server = await Start(async context =>
        {
            RingThread? ring = RingThread.Current;
            await Task.Yield();
            bool stays = RingThread.Current == ring;
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding | ConfigureAwaitOptions.ContinueOnCapturedContext);
            stays &= RingThread.Current == ring;
            await context.Response.WriteAsync(ring is null ? "pool" : stays ? "ring" : "left");
        });
        using Socket client = await server.Connect();
        await OnRing(client);
    }

    // Most awaits of an application end on another thread: a timer's, a driver's, the thread pool's. The rest of the request
    // came back to nobody then, and every connection had its ring woken by a thread of the pool. It comes back to a ring that
    // has others to serve; a quiet one is not woken for it
    [RingsFact]
    public async Task A_request_comes_back_from_other_threads_to_a_ring_that_serves_others()
    {
        int back = 0;
        await using Served server = await Start(async context =>
        {
            RingThread? ring = RingThread.Current;
            await Task.Delay(1);
            if (ring is not null && RingThread.Current == ring)
                Interlocked.Increment(ref back);
            await context.Response.WriteAsync("ok");
        }, pool: Brief());
        await Task.WhenAll(Enumerable.Range(0, 32).Select(async _ =>
        {
            using Socket client = await server.Connect();
            long start = Stopwatch.GetTimestamp();
            while (Volatile.Read(ref back) < 100)
            {
                Assert.True(Stopwatch.GetElapsedTime(start) < Guard, $"{back} requests came back to their ring");
                await Ask(client);
            }
        }));
    }

    [RingsFact]
    public async Task What_a_request_leaves_on_a_ring_is_not_seen_by_the_next_one()
    {
        var local = new AsyncLocal<string?>();
        await using Served server = await Start(async context =>
        {
            string? seen = local.Value;
            local.Value = "of a request";
            await Task.Yield();
            Assert.Equal("of a request", local.Value);
            await context.Response.WriteAsync(seen ?? (RingThread.Current is null ? "pool" : "ring"));
        });
        using Socket client = await server.Connect(), other = await server.Connect();
        await OnRing(client);
        await OnRing(other);
    }

    // Asked until it began on the ring, which the compilation of what serves it may hold
    private static async Task Retry(Func<Task<bool>> attempt)
    {
        for (int i = 0; !await attempt(); i++)
            Assert.True(i < 20, "The request that blocks never began on the ring");
    }

    // Everything a request waits for here needs its ring, or the thread that it holds. The ring was frozen for good, with all
    // its connections
    [RingsTheory]
    [InlineData("yield")]
    [InlineData("delay")]
    [InlineData("file")]
    [InlineData("body")]
    [InlineData("slow client")]
    [InlineData("other request")]
    [InlineData("lock")]
    [InlineData("mutex")] // a handle of the application's: the ring's thread waits for it itself
    [InlineData("handle")]
    [InlineData("handles")]
    public Task A_request_that_blocks_gets_what_it_waits_for_while_the_ring_serves_the_others(string what) => Retry(async () =>
    {
        string path = Path.Combine(AppContext.BaseDirectory, $"blocked-{Guid.NewGuid():n}.bin");
        await File.WriteAllBytesAsync(path, Wire.Bytes(100_000));
        RingPool pool = Brief();
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        using var released = new SemaphoreSlim(0);
        using var mutex = new Mutex();
        var gate = new object();
        bool onRing = false;

        static async Task<int> Yields()
        {
            for (int i = 0; i < 20; i++)
                await Task.Yield();
            await Task.Delay(5);
            await Task.Yield();
            return 1;
        }

        static async Task<int> Delays()
        {
            for (int i = 0; i < 3; i++)
                await Task.Delay(5);
            return 1;
        }

        async Task<int> Reads()
        {
            await Task.Delay(5); // still going on once the request blocks
            int read = 0;
            for (int i = 0; i < 20; i++)
                read = await file.ReadAsync(0, new byte[100_000]).ConfigureAwait(i % 2 == 0);
            return read;
        }

        async Task<int> ReadsNow()
        {
            int read = await file.ReadAsync(0, new byte[100_000]);
            return read + await Reads() - 100_000;
        }

        (Served server, Socket quick, Socket blocked) = await StartWarm(async context =>
        {
            onRing = RingThread.Current is not null;
            int answer = 1;
            switch (what)
            {
                case "yield":
                    answer = Yields().Result;
                    break;
                case "delay":
                    answer = Delays().GetAwaiter().GetResult();
                    break;
                case "file":
                    answer = ReadsNow().Result;
                    break;
                case "body":
                    answer = 0;
                    for (int n; (n = context.Request.Body.Read(new byte[10_000])) > 0;)
                        answer += n;
                    break;
                case "slow client":
                    context.Response.ContentLength = 8 << 20;
                    context.Response.Body.Write(Wire.Bytes(8 << 20));
                    return;
                case "other request":
                    released.Wait();
                    break;
                case "lock":
                    lock (gate)
                        answer = 1;
                    break;
                case "mutex":
                    mutex.WaitOne();
                    mutex.ReleaseMutex(); // by the thread that took it, or it throws
                    break;
                case "handle":
                    ((IAsyncResult)Yields()).AsyncWaitHandle.WaitOne();
                    break;
                case "handles":
                    using (var never = new ManualResetEvent(false))
                        answer = WaitHandle.WaitAny([never, ((IAsyncResult)Yields()).AsyncWaitHandle, never]);
                    break;
            }

            await context.Response.WriteAsync($"{answer}");
        }, pool: pool);
        await using (server)
        using (quick)
        using (blocked)
        {
            using var holds = new ManualResetEventSlim();
            using var letGo = new ManualResetEventSlim();
            Thread? holder = null;
            if (what is "lock" or "mutex")
            {
                holder = new Thread(() =>
                {
                    if (what == "mutex")
                        mutex.WaitOne();
                    lock (gate)
                    {
                        holds.Set();
                        letGo.Wait(Guard);
                    }

                    if (what == "mutex")
                        mutex.ReleaseMutex();
                });
                holder.Start();
                holds.Wait(Guard);
            }

            byte[] body = Wire.Bytes(300_000);
            if (what == "body")
                await blocked.Write($"POST /block HTTP/1.1\r\nHost: a\r\nContent-Length: {body.Length}\r\n\r\n");
            else
                await blocked.Get("/block");

            // The others are served meanwhile, and what the request waits for comes only after that
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < 100; i++)
                await Ask(quick);
            Assert.True(Stopwatch.GetElapsedTime(start).TotalSeconds < 5, "The other connections waited");
            released.Release();
            letGo.Set();
            if (what == "body")
                await blocked.Write(body);
            (string head, byte[] got) = await blocked.Answer();
            holder?.Join();
            Assert.StartsWith("HTTP/1.1 200", head, StringComparison.Ordinal);
            if (what == "slow client")
                Wire.Same(Wire.Bytes(8 << 20), got);
            else
                Assert.Equal(what switch { "file" => "100000", "body" => $"{body.Length}", _ => "1" }, Encoding.ASCII.GetString(got));
            await Wire.Until(() => !RingOf(server).IsBlocked, "The ring is blocked still"); // its last bytes left before it was told
            await Ask(quick);
            await Ask(blocked);
            if (onRing)
                Assert.InRange(RingOf(server).Blocks, 1, 1000); // "body": once per read that finds nothing
        }

        File.Delete(path);
        return onRing;
    });

    [RingsFact]
    public Task A_wait_with_a_timeout_ends_at_its_time() => Retry(async () =>
    {
        using var never = new SemaphoreSlim(0);
        double waited = 0;
        bool onRing = false;
        (Served server, Socket quick, Socket blocked) = await StartWarm(context =>
        {
            onRing = RingThread.Current is not null;
            long start = Stopwatch.GetTimestamp();
            bool got = never.Wait(300);
            waited = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            return context.Response.WriteAsync(got ? "released" : "timed out");
        });
        await using (server)
        using (quick)
        using (blocked)
        {
            await blocked.Get("/block");
            int served = 0;
            for (Task<(string, byte[] Body)> answer = blocked.Answer(); !answer.IsCompleted; served++)
                await Ask(quick);
            Assert.InRange(waited, 290, 3000); // the runtime's own waits are up to 4 ms early (its clock has steps of that)
            Assert.True(served > 100, $"{served} requests served meanwhile");
            Assert.Equal(onRing ? 1 : 0, RingOf(server).Blocks);
            return onRing;
        }
    });

    // Code that lives on the ring (RingPool.Run) never runs inside another's: it waits until the request returns, as it does
    // for any piece of code, then goes on in the order it came
    [RingsFact]
    public Task Code_of_the_ring_waits_for_the_end_of_the_request_that_blocks() => Retry(async () =>
    {
        using var released = new SemaphoreSlim(0);
        bool inside = false;
        bool? onRing = null;
        (Served server, Socket quick, Socket blocked) = await StartWarm(context =>
        {
            onRing = RingThread.Current is not null;
            Volatile.Write(ref inside, true);
            released.Wait();
            Volatile.Write(ref inside, false);
            return context.Response.WriteAsync("ok");
        });
        await using (server)
        using (quick)
        using (blocked)
        {
            await blocked.Get("/block");
            await Wire.Until(() => onRing == false || RingOf(server).IsBlocked, "The request never blocked");
            if (onRing == false)
            {
                released.Release();
                return false;
            }

            var order = new List<int>();
            Task[] code = [.. Enumerable.Range(0, 20).Select(i => server.Pool.Run(async () =>
            {
                Assert.False(Volatile.Read(ref inside));
                await Task.Yield();
                Assert.False(Volatile.Read(ref inside));
                order.Add(i); // one at a time: the ring's thread
            }))];
            for (int i = 0; i < 50; i++)
                await Ask(quick);
            Assert.All(code, c => Assert.False(c.IsCompleted));
            released.Release();
            await Task.WhenAll(code).WaitAsync(Guard);
            Assert.Equal(Enumerable.Range(0, 20), order);
            await blocked.Answer();
            return true;
        }
    });

    // Blocking has a price, for the ring and for whoever it serves: what follows runs on the thread pool for a while, as after
    // any code that holds the ring
    [RingsFact]
    public Task Requests_that_block_go_to_the_thread_pool_after_the_first() => Retry(async () =>
    {
        int onRing = 0;
        (Served server, Socket quick, Socket blocked) = await StartWarm(context =>
        {
            if (RingThread.Current is not null)
                onRing++;
            Task.Delay(30).Wait();
            return context.Response.WriteAsync("ok");
        }, pool: new RingPool(new RingPoolOptions { Rings = 1 }));
        await using (server)
        using (quick)
        using (blocked)
        {
            for (int i = 0; i < 20; i++)
                await Ask(blocked, "/block");
            Assert.InRange(onRing, 0, 1);
            Assert.Equal(onRing, RingOf(server).Blocks);
            return onRing == 1;
        }
    });

    // A pool disposed while a request blocks on one of its rings: its connections end, and the ring leaves once the request does
    [RingsFact]
    public Task A_pool_is_disposed_while_a_request_blocks() => Retry(async () =>
    {
        using var released = new SemaphoreSlim(0);
        bool? onRing = null;
        (Served server, Socket quick, Socket blocked) = await StartWarm(context =>
        {
            onRing = RingThread.Current is not null;
            released.Wait();
            return context.Response.WriteAsync("ok");
        });
        await using (server)
        using (quick)
        using (blocked)
        {
            await blocked.Get("/block");
            await Wire.Until(() => onRing == false || RingOf(server).IsBlocked, "The request never blocked");
            if (onRing == false)
            {
                released.Release();
                return false;
            }

            Task disposed = server.Pool.DisposeAsync().AsTask();
            try
            {
                await quick.Get();
                await quick.Rest(); // its connection was cut
            }
            catch (SocketException)
            {
            }

            released.Release();
            await disposed.WaitAsync(Guard);
            return true;
        }
    });
}
