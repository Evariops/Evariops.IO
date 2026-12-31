using System.Diagnostics;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.CompilerServices;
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

    /// <summary>What another thread completes, once it is awaited: a task may be over before, and its awaiter never leave.</summary>
    internal readonly struct FromElsewhere : INotifyCompletion
    {
        public FromElsewhere GetAwaiter() => this;

        public bool IsCompleted => false;

        public void GetResult()
        {
        }

        public void OnCompleted(Action continuation)
        {
            SynchronizationContext? context = SynchronizationContext.Current;
            ThreadPool.QueueUserWorkItem(_ =>
            {
                if (context is null)
                    continuation();
                else
                    context.Post(static c => ((Action)c!)(), continuation);
            });
        }
    }

    // Events, the tokens of a model: each piece of such a response comes from another thread. The request came back to its ring for each,
    // a post and often a wake-up: a third of the requests per second that Kestrel's sockets serve
    [RingsFact]
    public async Task A_request_comes_back_from_other_threads_once()
    {
        int cameBack = 0, most = 0;
        await using Served server = await Start(async context =>
        {
            int back = 0;
            for (int i = 0; i < 10; i++)
            {
                await new FromElsewhere();
                if (RingThread.Current is not null)
                    back++;
            }

            if (back > 0)
                Interlocked.Increment(ref cameBack);
            for (int seen = Volatile.Read(ref most); back > seen;)
                seen = Interlocked.CompareExchange(ref most, back, seen) is var now && now == seen ? back : now;
            await context.Response.WriteAsync("ok");
        }, pool: Brief());
        await Task.WhenAll(Enumerable.Range(0, 64).Select(async _ =>
        {
            using Socket client = await server.Connect();
            long start = Stopwatch.GetTimestamp();
            while (Volatile.Read(ref cameBack) < 100)
            {
                Assert.True(Stopwatch.GetElapsedTime(start) < Guard, $"{cameBack} requests came back to their ring");
                await Ask(client);
            }
        }));
        Assert.Equal(1, most);
    }

    // What will not stay on the ring had better not begin there: 13 % fewer requests than on the sockets for two pieces of work
    // elsewhere, and 10 % more. But where only some requests are of that kind, the others need the ring
    [RingsFact]
    public async Task A_connection_begins_on_the_thread_pool_while_its_requests_do_not_stay_on_the_ring()
    {
        await using Served server = await Start(context => Task.CompletedTask);
        var connection = new RingRequestContext(server.Pool.CodeRings.First(), ofConnection: true);

        bool Request(int comesBack)
        {
            if (!connection.Resumes(hasContext: false))
                return false;
            for (int i = 0; i < comesBack; i++)
                Assert.Equal(i == 0, connection.MayReturn());
            return true;
        }

        void Away()
        {
            Assert.True(connection.Resumes(hasContext: true)); // it would come back by itself
            for (int i = 0; i < 16; i++)
                Assert.False(Request(0));
        }

        for (int i = 0; i < 20; i++)
        {
            Assert.True(Request(1)); // one return is no reason
            Assert.True(Request(i % 4 == 0 ? 5 : 0)); // nor is one request in a while
        }

        Assert.True(Request(5));
        Assert.True(Request(0));
        Assert.True(Request(2)); // two of three are
        Away();
        Assert.True(Request(5)); // the one that shows whether it is still so
        Away();
        for (int i = 0; i < 20; i++)
            Assert.True(Request(1)); // it is not any more

        // Code whose connection is not known does not come back: nothing would count for whom
        Assert.False(new RingRequestContext(server.Pool.CodeRings.First(), ofConnection: false).MayReturn());
    }

    [RingsFact]
    public async Task The_next_requests_of_such_a_connection_are_served_on_the_thread_pool_then_on_the_ring_again()
    {
        await using Served server = await Start(context =>
        {
            if (context.Request.Path == "/leaves") // as one that other threads resume twice
            {
                RingRequestContext requests = RingsOf(context.Features.Get<IRingConnectionFeature>()!).Requests;
                for (int i = 0; i < 2; i++)
                    requests.MayReturn();
            }

            return context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring");
        }, pool: Brief());
        using Socket client = await server.Connect(), other = await server.Connect();
        await OnRing(client);
        await OnRing(other);
        for (int inRow = 0; inRow < 2;)
            inRow = await Ask(client, "/leaves") == "ring" ? inRow + 1 : 0;
        for (int i = 0; i < 16; i++)
            Assert.Equal("pool", await Ask(client));
        await OnRing(client);
        await OnRing(other);
    }

    // Once on the thread pool without the ring's context, a request that read its body went on where the bytes came: on the ring,
    // which nobody told when it blocked there. It waited for itself, for good
    [RingsFact]
    public async Task A_request_that_left_its_ring_comes_back_with_its_context()
    {
        bool isTold = true;
        int cameBack = 0;
        await using Served server = await Start(async context =>
        {
            if (context.Request.Path != "/leaves")
            {
                await context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring");
                return;
            }

            SynchronizationContext.SetSynchronizationContext(null); // as ConfigureAwait(false) does
            await new FromElsewhere();
            await context.Request.Body.ReadExactlyAsync(new byte[3]).ConfigureAwait(false);
            if (RingThread.Current is not null)
            {
                cameBack++;
                isTold &= SynchronizationContext.Current is RingRequestContext;
            }

            await context.Response.WriteAsync("ok");
        }, pool: Brief());
        using Socket client = await server.Connect();
        for (int i = 0; cameBack < 5; i++)
        {
            Assert.True(i < 20, "The requests never come back: this test says nothing");
            await OnRing(client);
            await client.Write("POST /leaves HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n\r\n");
            await Task.Delay(50); // the request waits
            await client.Write("abc");
            await client.Answer();
            Assert.True(isTold, "A request is on the ring, which would not know that it blocks");
        }

        await OnRing(client); // the next requests of the connection are served there as ever
    }

    private sealed class OnRingThread(Action code) : RingWorkItem
    {
        public override void Execute() => code();
    }

    // The layers of an await go on one after the other, each made due by the one before. Behind what all the other connections had
    // due, every layer of every connection was under way at once, and .NET had none of the objects they wait with to use again. A
    // piece of code that yields for ever still lets the others go on
    [RingsFact]
    public async Task What_follows_from_a_piece_of_code_runs_right_after_it_but_not_for_ever()
    {
        await using Served server = await Start(context => Task.CompletedTask, pool: new RingPool(new RingPoolOptions { Rings = 1 }));
        RingThread ring = RingOf(server);
        var order = new List<string>();
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Due(string name, int more) => ring.RunSoon((Action<object?>)(_ =>
        {
            order.Add(name);
            if (more > 0)
                Due(name, more - 1);
            else if (order.Count == 26)
                done.SetResult();
        }), null, null, request: false);
        Assert.True(ring.TryPost(new OnRingThread(() =>
        {
            Due("three layers", 2);
            Due("yields", 20);
            Due("one", 0);
            Due("another", 0);
        })));
        await done.Task.WaitAsync(Guard);
        Assert.Equal(["three layers", "three layers", "three layers", .. Enumerable.Repeat("yields", 9), "one", "another"], order.Take(14));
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
            // One when the ring is frozen, which answers when the wait ends. How many otherwise is up to the machine: the thread pool
            // serves them, 3,700 when it is idle and 30 when it has four times more to do than processors
            Assert.True(served > 5, $"{served} requests served meanwhile");
            Assert.Equal(onRing ? 1 : 0, RingOf(server).Blocks);
            return onRing;
        }
    });

    // The compiler puts what waits (Monitor, Condition) into what calls it once that is hot, and the stack of the wait no longer
    // names it. On .NET 11 the ring then waited by itself, looking at its connections in between: 133 requests of the others
    // served in 0.3 s, not 3,700
    [RingsTheory]
    [InlineData("semaphore")]
    [InlineData("task")]
    [InlineData("reader-writer lock")]
    [InlineData("mutex")] // belongs to the thread that gets it, hot or not: the ring's own waits for it
    public Task A_wait_whose_code_is_hot_leaves_the_ring_to_the_others(string what) => Retry(async () =>
    {
        using var never = new SemaphoreSlim(0);
        using var gate = new ReaderWriterLockSlim();
        using var mutex = new Mutex();
        var pending = new TaskCompletionSource();
        bool Waits(int milliseconds) => what switch
        {
            "semaphore" => never.Wait(milliseconds),
            "task" => pending.Task.Wait(milliseconds),
            "mutex" => mutex.WaitOne(milliseconds),
            _ => gate.TryEnterReadLock(milliseconds),
        };

        using var over = new ManualResetEventSlim();
        using var held = new ManualResetEventSlim();
        var holder = new Thread(() =>
        {
            gate.EnterWriteLock();
            mutex.WaitOne();
            held.Set();
            over.Wait(Guard);
            mutex.ReleaseMutex();
            gate.ExitWriteLock();
        });
        holder.Start();
        held.Wait(Guard);
        try
        {
            for (int i = 0; i < 400; i++)
                Assert.False(Waits(1)); // compiled anew in the background meanwhile
            bool onRing = false;
            (Served server, Socket quick, Socket blocked) = await StartWarm(context =>
            {
                onRing = RingThread.Current is not null;
                return context.Response.WriteAsync(Waits(100) ? "released" : "timed out");
            });
            await using (server)
            using (quick)
            using (blocked)
            {
                await Ask(blocked, "/block");
                if (onRing)
                    Assert.Equal((1, what == "mutex" ? 1 : 0), (RingOf(server).Blocks, RingOf(server).BlocksInTurns));
                return onRing;
            }
        }
        finally
        {
            over.Set();
            holder.Join();
        }
    });

    // The thread pool's queue has a lock, for when it grows. A request that queues work waited for it, and what the ring served meanwhile, on the same thread, had to queue
    // as well: the lock came back, and the ring slept for good. It takes a pool whose threads are all busy, and that the owner of the lock is stopped for a millisecond
    [RingsFact]
    public Task A_request_that_waits_for_the_queue_of_the_thread_pool_does_not_stop_its_ring() => Retry(async () =>
    {
        const BindingFlags Hidden = BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static;
        object work = typeof(ThreadPool).GetField("s_workQueue", Hidden)!.GetValue(null)!, queue = work.GetType().GetField("workItems", Hidden)!.GetValue(work)!;
        object grows = queue.GetType().GetField("_crossSegmentLock", Hidden)!.GetValue(queue)!;
        using var held = new ManualResetEventSlim();
        using var free = new ManualResetEventSlim();
        ThreadPool.GetMinThreads(out int least, out int leastIo);
        ThreadPool.GetMaxThreads(out int most, out int mostIo);
        bool onRing = false;
        (Served server, Socket quick, Socket blocked) = await StartWarm(context =>
        {
            onRing = RingThread.Current is not null;
            if (!onRing)
                return context.Response.WriteAsync("elsewhere");
            int busy = 0;
            for (int i = 0; i < Environment.ProcessorCount; i++)
            {
                ThreadPool.UnsafeQueueUserWorkItem(_ =>
                {
                    Interlocked.Increment(ref busy);
                    free.Wait(Guard);
                }, null);
            }

            for (int seen = -1; seen != Volatile.Read(ref busy); Thread.Sleep(50)) // until no thread is left to take one, and make room
                seen = Volatile.Read(ref busy);
            var holder = new Thread(() =>
            {
                lock (grows)
                {
                    held.Set();
                    free.Wait(Guard);
                }
            });
            holder.Start();
            held.Wait(Guard);
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < 1_000_000 && Stopwatch.GetElapsedTime(start) < TimeSpan.FromMilliseconds(100); i++)
                ThreadPool.UnsafeQueueUserWorkItem(static _ => { }, null); // until there is no room
            return context.Response.WriteAsync("queued");
        });
        await using (server)
        using (quick)
        using (blocked)
        {
            // Threads of their own from here on: the pool has none left
            ThreadPool.SetMinThreads(Environment.ProcessorCount, leastIo);
            ThreadPool.SetMaxThreads(Environment.ProcessorCount, mostIo);
            try
            {
                string? answer = null, other = null;
                var asks = new Thread(() =>
                {
                    blocked.Send("GET /block HTTP/1.1\r\nHost: a\r\n\r\n"u8);
                    if (held.Wait(TimeSpan.FromSeconds(5)))
                    {
                        Thread.Sleep(150);
                        quick.Send("GET / HTTP/1.1\r\nHost: a\r\n\r\n"u8); // the ring receives it from inside the wait, and gives it to the pool
                        Thread.Sleep(100);
                        free.Set();
                        other = ReceiveOnce(quick);
                    }

                    answer = ReceiveOnce(blocked);
                });
                asks.Start();
                Assert.True(asks.Join(Guard), "The ring never answered");
                Assert.Contains(onRing ? "queued" : "elsewhere", answer, StringComparison.Ordinal);
                if (onRing)
                    Assert.StartsWith("HTTP/1.1 200", other, StringComparison.Ordinal);
                return onRing;
            }
            finally
            {
                free.Set();
                ThreadPool.SetMaxThreads(most, mostIo);
                ThreadPool.SetMinThreads(least, leastIo);
            }
        }

        static string ReceiveOnce(Socket socket)
        {
            socket.ReceiveTimeout = 10_000;
            var bytes = new byte[4096];
            try
            {
                return Encoding.ASCII.GetString(bytes, 0, socket.Receive(bytes));
            }
            catch (SocketException e)
            {
                return $"nothing: {e.Message}"; // the thread it runs on is the test's own
            }
        }
    });

    // Code that lives on a ring never runs inside another's. What had begun on this one goes on once the request returns, in the
    // order it came; what begins meanwhile begins on the pool's spare ring, where nobody blocks: the request may be waiting for it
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
            RingThread held = RingOf(server);
            var order = new List<int>();
            int begun = 0;
            TaskCompletionSource[] gates = [.. Enumerable.Range(0, 20).Select(_ => new TaskCompletionSource())];
            Task[] lives = [.. gates.Select((gate, i) => server.Pool.Run(async () =>
            {
                Interlocked.Increment(ref begun);
                await gate.Task;
                Assert.False(Volatile.Read(ref inside));
                Assert.Same(held, RingThread.Current);
                order.Add(i); // one at a time: the ring's thread
            }))];
            await Wire.Until(() => Volatile.Read(ref begun) == lives.Length, "The code never began");
            await blocked.Get("/block");
            await Wire.Until(() => onRing == false || held.IsBlocked, "The request never blocked");
            if (onRing == false)
            {
                released.Release();
                foreach (TaskCompletionSource gate in gates)
                    gate.SetResult();
                await Task.WhenAll(lives).WaitAsync(Guard);
                return false;
            }

            foreach (TaskCompletionSource gate in gates)
                gate.SetResult();
            RingThread?[] ran = await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => server.Pool.Run(async () =>
            {
                await Task.Yield();
                return RingThread.Current;
            }))).WaitAsync(Guard);
            Assert.All(ran, r => Assert.True(r is not null && r != held));
            for (int i = 0; i < 50; i++)
                await Ask(quick);
            Assert.True(held.IsBlocked);
            Assert.All(lives, l => Assert.False(l.IsCompleted));
            released.Release();
            await Task.WhenAll(lives).WaitAsync(Guard);
            Assert.Equal(Enumerable.Range(0, 20), order);
            await blocked.Answer();
            return true;
        }
    });

    // A body that a request waits for synchronously, on a ring that the request blocks: given to that ring by the round robin, it waited
    // for the request to end, and the request for it. No ring is free here: each has a request that blocks
    [RingsTheory]
    [InlineData(1)]
    [InlineData(2)]
    public Task Requests_that_wait_for_code_of_the_pool_get_it_even_if_they_block_every_ring(int rings) => Retry(async () =>
    {
        var pool = new RingPool(new RingPoolOptions { Rings = rings, InlineBackoffFactor = 4 });
        int inside = 0;
        bool together = false;
        await using Served server = await Start(async context =>
        {
            if (context.Request.Path != "/block")
            {
                await context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring");
                return;
            }

            if (Interlocked.Increment(ref inside) == rings)
                Volatile.Write(ref together, true);
            SpinWait.SpinUntil(() => Volatile.Read(ref together), 1000);
#pragma warning disable EVA1001 // the wait is what this test is about
            string? where = pool.Run(async () =>
            {
                await Task.Yield(); // it lives somewhere, and comes back there
                return RingThread.Current is null ? null : "code";
            }).GetAwaiter().GetResult();
#pragma warning restore EVA1001
            await context.Response.WriteAsync(where ?? "lost");
        }, pool: pool);
        Socket[] clients = new Socket[rings];
        for (int i = 0; i < rings; i++)
        {
            clients[i] = await server.Connect(); // one on each ring: a connection goes to the one that has fewest
            await OnRing(clients[i]);
        }

        foreach (Socket client in clients)
            await client.Get("/block");
        foreach (Socket client in clients)
        {
            Assert.Equal("code", Encoding.ASCII.GetString((await client.Answer()).Body));
            client.Dispose();
        }

        return Volatile.Read(ref together) && pool.CodeRings.Sum(r => r.Blocks) >= rings; // otherwise one of them was not on its ring: again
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

    // A pool disposed while a request blocks on one of its rings: its connections end, and the ring leaves once the request does. If
    // the request waits for a body that no ring will start any more, it hears of it, or neither would ever end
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

            RingThread held = RingOf(server);
            Task disposed = server.Pool.DisposeAsync().AsTask();
            var late = new RunItem<bool>(() => new(true), anywhere: true);
            Assert.True(held.TryPost(late)); // as one that came just before, with no spare ring to run it
            await Assert.ThrowsAsync<ObjectDisposedException>(() => late.Task.WaitAsync(Guard));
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

    // The code around a connection has no context of a request to tell its ring that it waits: blocked there on bytes that this ring
    // receives, it held it for good. ResumeOnThreadPool is what the documentation says to such an application
    [RingsFact]
    public async Task With_requests_on_the_thread_pool_a_connection_middleware_may_block_on_the_bytes_of_its_connection()
    {
        var reads = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blocks = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var went = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using Served server = await Start(context => context.Response.WriteAsync("ok"), pool: Brief(), transport: t => t.ResumeOnThreadPool = true,
            listen: l => l.Use(next => async connection =>
            {
                PipeReader input = connection.Transport.Input;
                ValueTask<ReadResult> reading = input.ReadAsync();
                reads.TrySetResult();
                ReadResult first = await reading; // the ring resumes it: the byte is sent once it waits
                bool waits = first.Buffer.FirstSpan[0] == (byte)'1';
                input.AdvanceTo(first.Buffer.Start, waits ? first.Buffer.End : first.Buffer.Start);
                if (!waits)
                {
                    await next(connection);
                    return;
                }

                blocks.SetResult();
                ReadResult both = input.ReadAsync().AsTask().GetAwaiter().GetResult();
                went.SetResult(Encoding.ASCII.GetString(both.Buffer));
                input.AdvanceTo(both.Buffer.End);
            }));
        using Socket blocked = await server.Connect();
        await reads.Task.WaitAsync(Guard);
        await blocked.Write("1");
        await blocks.Task.WaitAsync(Guard);
        for (int i = 0; i < 3; i++) // connections of the only ring, made while it waits
        {
            using Socket other = await server.Connect();
            await other.Get();
            Assert.Equal("ok", Encoding.ASCII.GetString((await other.Answer()).Body));
        }

        await blocked.Write("2");
        Assert.Equal("12", await went.Task.WaitAsync(Guard));
    }

    // Its end took a connection through the thread pool twice more: once for those who watch it, once for the server to forget it
    [RingsTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_end_of_a_connection_is_told_on_its_ring_when_its_requests_run_there(bool serves)
    {
        bool toldOnRing = false;
        var told = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using Served server = await Start(context => context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring"), pool: Brief(),
            transport: t => t.ResumeOnThreadPool = !serves,
            listen: l => l.Use(next => connection =>
            {
                connection.ConnectionClosed.Register(() =>
                {
                    toldOnRing = RingThread.Current is not null;
                    told.TrySetResult();
                });
                return next(connection);
            }));
        long start = Stopwatch.GetTimestamp();
        do // code that runs for the first time is compiled there, which may hold the ring: what follows goes to the thread pool for a while
        {
            told = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using (Socket client = await server.Connect())
            {
                if (serves)
                    await OnRing(client);
                else
                    Assert.Equal("pool", await Ask(client));
            }

            await told.Task.WaitAsync(Guard);
        }
        while (serves && !toldOnRing && Stopwatch.GetElapsedTime(start) < Guard);

        Assert.Equal(serves, toldOnRing);
    }

    // Kestrel goes on where the connection ended, on the ring, and is spared the thread pool. Not the application's code that waits for
    // the end: there, without the context of a request, a wait for something that the ring is to receive would hold the ring for good
    [RingsTheory]
    [InlineData(true)]  // awaited, by code that has no context
    [InlineData(false)] // a continuation that asks to run where the task completes
    public async Task Who_waits_for_the_end_of_a_connection_goes_on_off_its_ring(bool awaited)
    {
        (Task<bool> Server, Task<bool> Application) went = (null!, null!); // by the connection that the server accepted last
        await using Served server = await Start(context => context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring"), pool: Brief(),
            listen: l => l.Use(next => connection =>
            {
                var ring = RingsOf(connection.Features.Get<IRingConnectionFeature>()!);
                Task ended = ring.Ended;
                went = (OnRingAfter(ring.EndedForServer), awaited ? OnRingAfterAwaiting(ended) : OnRingAfter(ended));
                return next(connection);
            }));
        bool serverOnRing = false;
        long start = Stopwatch.GetTimestamp();
        do // code that runs for the first time is compiled there, which may hold the ring: what follows goes to the thread pool for a while
        {
            using (Socket client = await server.Connect())
                await OnRing(client);
            serverOnRing = await went.Server.WaitAsync(Guard);
            Assert.False(await went.Application.WaitAsync(Guard), "The application's code went on on the ring, without a context");
        }
        while (!serverOnRing && Stopwatch.GetElapsedTime(start) < Guard);

        Assert.True(serverOnRing, "Kestrel never went on on the ring");

        static Task<bool> OnRingAfter(Task ended) =>
            ended.ContinueWith(_ => RingThread.Current is not null, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);

        static async Task<bool> OnRingAfterAwaiting(Task ended)
        {
            await ended.ConfigureAwait(false);
            return RingThread.Current is not null;
        }
    }

    // The application's code, whatever it does: it may wait for another request of the same ring. Told on the ring, a callback that blocks
    // has the ring serve the others meanwhile
    [RingsFact]
    public async Task Code_that_blocks_when_told_of_the_end_of_a_connection_leaves_the_ring_to_the_others()
    {
        bool watch = false; // whether the next connection to come is watched
        (ManualResetEventSlim Asked, TaskCompletionSource<bool> OnRing, TaskCompletionSource<bool> Answered) round = (null!, null!, null!); // that of the connection watched last
        await using Served server = await Start(context =>
        {
            if (context.Request.Path == "/asked")
                round.Asked.Set();
            return context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring");
        }, pool: Brief(), listen: l => l.Use(next => connection =>
        {
            if (Volatile.Read(ref watch))
            {
                var watched = round;
                connection.ConnectionClosed.Register(() =>
                {
                    watched.OnRing.TrySetResult(RingThread.Current is not null);
                    watched.Answered.TrySetResult(watched.Asked.Wait(Guard));
                });
            }

            return next(connection);
        }));
        using Socket quick = await server.Connect();
        await OnRing(quick);
        bool onRing = false;
        long start = Stopwatch.GetTimestamp();
        do // code that runs for the first time is compiled there, which may hold the ring: what follows goes to the thread pool for a while
        {
            round = (new ManualResetEventSlim(), new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously));
            Volatile.Write(ref watch, true);
            using (Socket leaves = await server.Connect())
            {
                await OnRing(leaves);
                Volatile.Write(ref watch, false);
            }

            onRing = await round.OnRing.Task.WaitAsync(Guard);
            await Ask(quick, "/asked").WaitAsync(Guard);
            Assert.True(await round.Answered.Task.WaitAsync(Guard), "The callback never got what it waited for");
            round.Asked.Dispose();
        }
        while (!onRing && Stopwatch.GetElapsedTime(start) < Guard);

        Assert.True(onRing, "The end of a connection was never told on its ring");
    }

    // The ring looks at the next completions of a batch before it handles them, and a connection may have ended by then. Held while the
    // others speak or leave, it finds their completions together: a round where the thread pool served /hold counts for nothing
    [RingsFact]
    public async Task Connections_that_speak_and_leave_together_are_all_answered()
    {
        const int Count = 150, Held = 3;
        var holding = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using Served server = await Start(context =>
        {
            if (context.Request.Path != "/hold")
                return context.Response.WriteAsync(context.Request.Path.Value!);
            bool onRing = RingThread.Current is not null;
            holding.TrySetResult();
            if (onRing)
                Thread.Sleep(30); // the runtime says nothing of it: the others gather in batches
            return context.Response.WriteAsync(onRing ? "held" : "pool");
        }, pool: Brief());
        using Socket holds = await server.Connect();
        long start = Stopwatch.GetTimestamp();
        for (int held = 0; held < Held;)
        {
            Assert.True(Stopwatch.GetElapsedTime(start) < Guard, $"The ring was held {held} times");
            var clients = new Socket[Count];
            for (int i = 0; i < Count; i++)
                Assert.Equal("/first", await Ask(clients[i] = await server.Connect(), "/first"));
            holding = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await holds.Get("/hold");
            await holding.Task.WaitAsync(Guard);
            for (int i = 0; i < Count; i++)
            {
                if (i % 3 == 0)
                    clients[i].Dispose(); // the end alone
                else
                    await clients[i].Write($"GET /{i} HTTP/1.1\r\nHost: a\r\n{(i % 3 == 1 ? "Connection: close\r\n" : "")}\r\n"); // answered, then the end; or answered
            }

            for (int i = 0; i < Count; i++)
            {
                if (i % 3 != 0)
                    Assert.Equal($"/{i}", Encoding.ASCII.GetString((await clients[i].Answer().WaitAsync(Guard)).Body));
                clients[i].Dispose();
            }

            if (Encoding.ASCII.GetString((await holds.Answer()).Body) == "held")
                held++;
        }
    }
}
