using System.Diagnostics;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>
/// On the thread pool a connection has its turn: one that has kept its thread for 10 ms, request after request, goes behind the others before its next one. Each test says which of its requests
/// do (Q) and which are served at once (.), as the application sees them. A client that sends its next request ahead is what it takes: without one, each request waits in the pool's queue anyway.
/// </summary>
public class TurnTests
{
    private const int Long = 30; // milliseconds: three turns

    /// <summary>On one processor, the other connections waited until the pool made a thread, 0.6 s.</summary>
    [RingsTheory]
    [InlineData(true, "..QQQ")]
    [InlineData(false, ".QQQ")]
    public Task Requests_that_block_go_behind_the_others(bool warm, string turns) => Expect(turns, Block, async client =>
    {
        if (warm) // the connection waits for its requests, as most do; a new one is served where it was accepted
        {
            await client.Write(Get("/"));
            await Task.Delay(50);
        }

        await client.Write(Several(3, Get("/block")) + Get("/block", last: true));
    });

    [RingsFact]
    public Task Requests_that_block_then_throw_go_behind_the_others_too() => Expect(".QQ", static context =>
    {
        Thread.Sleep(Long);
        throw new InvalidOperationException("As the test asks.");
    }, static client => client.Write(Several(2, Get("/")) + Get("/", last: true)));

    /// <summary>The thread that waits for a body without awaiting it is still that of the connection, whose reader has waited all the same.</summary>
    [RingsFact]
    public async Task A_request_that_reads_its_body_without_awaiting_keeps_its_thread()
    {
        using var began = new SemaphoreSlim(0);
        await Expect(".QQQ", context =>
        {
            began.Release();
            Read(context.Request.Body);
            Thread.Sleep(Long);
            return Task.CompletedTask;
        }, async client =>
        {
            await client.Write(Post());
            for (int i = 1; i <= 4; i++)
                await LateBody(client, began, i < 4 ? Post(last: i == 3) : "");
        });

        static void Read(Stream body) => body.ReadExactly(new byte[Body.Length]);
    }

    /// <summary>What a request does with its thread after it awaited its body counts: with requests that block for 100 ms, the others waited for 200.</summary>
    [RingsFact]
    public async Task A_request_that_blocks_after_it_awaited_its_body_has_had_its_turn()
    {
        using var began = new SemaphoreSlim(0);
        await Expect(".QQ", async context =>
        {
            if (context.Request.Method == "POST")
            {
                began.Release();
                await context.Request.Body.ReadExactlyAsync(new byte[Body.Length]);
            }

            Thread.Sleep(Long);
        }, async client =>
        {
            await client.Write(Post());
            await LateBody(client, began, Get("/") + Get("/", last: true));
        });
    }

    /// <summary>The server waits for room once the application has returned: the connection leaves the thread that its request held, and what comes next does not pay for it.</summary>
    [RingsFact]
    public async Task A_client_that_reads_slowly_does_not_go_behind_the_others()
    {
        const int Large = 8 << 20; // more than the system and the server take without the client
        using var written = new SemaphoreSlim(0);
        await Expect("...", context =>
        {
            context.Response.ContentLength = Large;
            Span<byte> all = context.Response.BodyWriter.GetSpan(Large);
            all[..Large].Clear();
            context.Response.BodyWriter.Advance(Large);
            Thread.Sleep(Long);
            written.Release();
            return Task.CompletedTask;
        }, async client =>
        {
            await client.Write(Several(2, Get("/")) + Get("/", last: true));
            for (int i = 0; i < 3; i++)
            {
                Assert.True(await written.WaitAsync(Served.Guard));
                await Task.Delay(Long);
                await client.Exactly(Large);
            }
        });
    }

    /// <summary>Nor does one whose requests await: not after one that went behind the others, either.</summary>
    [RingsFact]
    public Task The_time_that_requests_await_does_not_count() =>
        Expect(".Q..Q..Q.", Block, static client =>
            client.Write(Several(2, Get("/block") + Several(2, Get("/delay"))) + Get("/block") + Get("/delay") + Get("/delay", last: true)));

    /// <summary>Whatever it did with its thread before, a request that awaits has left it.</summary>
    [RingsFact]
    public Task A_request_that_blocks_then_awaits_does_not_count() => Expect("...", static async _ =>
    {
        Thread.Sleep(Long);
        await Task.Delay(1);
    }, static client => client.Write(Several(2, Get("/")) + Get("/", last: true)));

    /// <summary>The server awaits these after the application has returned.</summary>
    [RingsFact]
    public Task The_time_that_callbacks_await_does_not_count() => Expect("....", static context =>
    {
        context.Response.OnCompleted(static () => Task.Delay(Long));
        return Task.CompletedTask;
    }, static client => client.Write(Several(3, Get("/")) + Get("/", last: true)));

    /// <summary>Bytes that come between the server's read and its await: it goes on where it was, and the count too. One that awaits takes another thread, or the same one later.</summary>
    [RingsFact]
    public async Task A_read_that_need_not_wait_does_not_begin_a_turn()
    {
        const int Before = 60_000;
        await using ConnectionTests.Pair pair = await ConnectionTests.Pair.Make(static o => o.ResumeOnThreadPool = true);
        RingConnection connection = ((KestrelConnection)pair.Server).Connection;
        Assert.InRange(await TimeAfter(waits: false), Before, long.MaxValue);
        Assert.InRange(await TimeAfter(waits: true), 0, Before - 1);

        async Task<long> TimeAfter(bool waits)
        {
            ValueTask<ReadResult> read = pair.Input.ReadAsync();
            Assert.False(read.IsCompleted);
            connection.KeptThread(Environment.TickCount64 - Before);
            Task<ReadResult>? waiting = waits ? read.AsTask() : null;
            await pair.Client.Write("a");
            if (waiting is null)
                Assert.True(SpinWait.SpinUntil(() => read.IsCompleted, Served.Guard));
            ReadResult result = waiting is null ? read.GetAwaiter().GetResult() : await waiting.WaitAsync(Served.Guard);
            long since = connection.ThreadSince(); // first: the clock may go on between the two
            long time = Environment.TickCount64 - since;
            pair.Input.AdvanceTo(result.Buffer.End);
            return time;
        }
    }

    private const string Body = "body";

    /// <summary>Without its body, which comes late.</summary>
    private static string Post(bool last = false) => $"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\n{(last ? Close : "")}\r\n";

    private static string Get(string path, bool last = false) => $"GET {path} HTTP/1.1\r\nHost: a\r\n{(last ? Close : "")}\r\n";

    private const string Close = "Connection: close\r\n";

    private static string Several(int times, string requests) => string.Concat(Enumerable.Repeat(requests, times));

    /// <summary>Once the request waits for it, with <paramref name="next"/> right behind.</summary>
    private static async Task LateBody(Socket client, SemaphoreSlim began, string next)
    {
        Assert.True(await began.WaitAsync(Served.Guard));
        await Task.Delay(20);
        await client.Write(Body + next);
    }

    private static Task Block(HttpContext context)
    {
        if (context.Request.Path == "/delay")
            return Task.Delay(Long);
        if (context.Request.Path == "/block")
            Thread.Sleep(Long);
        return Task.CompletedTask;
    }

    /// <summary>Whether the request that is served went behind the others: the pool runs it then, and not Kestrel's loop, which is on the stack of any other.</summary>
    private static bool WentBehind() =>
        !new StackTrace().GetFrames().Any(static f => f.GetMethod()?.DeclaringType?.Assembly == typeof(KestrelServer).Assembly);

    /// <summary>
    /// Serves on the thread pool what <paramref name="ask"/> sends on one connection. More than once if need be: code that runs for the first time is compiled there, and the system may leave a thread
    /// aside for longer than a turn.
    /// </summary>
    private static async Task Expect(string turns, RequestDelegate serve, Func<Socket, Task> ask)
    {
        for (int attempt = 1; ; attempt++)
        {
            var seen = new StringBuilder();
            await using Served server = await Served.Start(context =>
            {
                Assert.Null(RingThread.Current);
                seen.Append(WentBehind() ? 'Q' : '.');
                return serve(context);
            }, transport: static t => t.ResumeOnThreadPool = true, kestrel: static k => k.AllowSynchronousIO = true);
            using Socket client = await server.Connect();
            await ask(client);
            await client.Rest();
            if (seen.ToString() == turns)
                return;
            Assert.True(attempt < 5, $"{seen} and not {turns}");
        }
    }
}
