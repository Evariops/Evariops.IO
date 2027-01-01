using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using static Evariops.IO.Rings.Kestrel.Tests.Served;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>
/// Code that a request waits with <c>ConfigureAwait(false)</c>, as every library does, may go on on the ring. The ring is to be told if it blocks there: without the context of the requests nobody
/// tells it, and code that waits for something of its own ring holds it for good, with all its connections.
/// </summary>
public sealed class ContextTests
{
    /// <summary>Where the code of requests goes on after each wait.</summary>
    private sealed class Seen
    {
        private int _told, _untold, _elsewhere, _inCall;

        public void Look()
        {
            if (RingRequestContext.OfCall is not null)
                Interlocked.Increment(ref _inCall);
            if (RingThread.Current is null)
                Interlocked.Increment(ref _elsewhere);
            else if (SynchronizationContext.Current is RingRequestContext)
                Interlocked.Increment(ref _told);
            else
                Interlocked.Increment(ref _untold);
        }

        public int Untold => Volatile.Read(ref _untold);

        /// <summary>Taken for .NET's own code: what it awaits next would go on without its context.</summary>
        public int InCall => Volatile.Read(ref _inCall);

        public int OnRing => _told + _untold;

        public int All => _told + _untold + _elsewhere;

        public override string ToString() => $"{_told} on the ring with its context, {_untold} without, {_elsewhere} on the thread pool; {_inCall} taken for .NET's";
    }

    private const int Piece = 40_000;

    /// <summary>A content that is slow to take, for who sends it, and one that is slow to come, for who reads it.</summary>
    private static async Task Behind(HttpContext context)
    {
        switch (context.Request.Path)
        {
            case "/slow":
                context.Response.ContentLength = 20 * Piece;
                for (int i = 0; i < 20; i++)
                {
                    await context.Response.Body.WriteAsync(new byte[Piece]);
                    await context.Response.Body.FlushAsync();
                    await Task.Delay(1);
                }

                break;
            case "/take":
                var piece = new byte[300_000];
                while (await context.Request.Body.ReadAsync(piece) > 0)
                    await Task.Delay(1);
                await context.Response.WriteAsync("taken");
                break;
            case "/again":
                context.Response.Redirect("/take", permanent: false, preserveMethod: true);
                break;
            default:
                await Task.Delay(1);
                await context.Response.WriteAsync("ok");
                break;
        }
    }

    /// <summary>What an application sends by itself.</summary>
    private sealed class Written(Seen seen, int size, int count) : HttpContent
    {
        protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            seen.Look();
            for (int i = 0; i < count; i++)
            {
                await stream.WriteAsync(new byte[size]).ConfigureAwait(false);
                seen.Look();
            }
        }

        protected override bool TryComputeLength(out long length)
        {
            length = (long)size * count;
            return true;
        }
    }

    /// <summary>What .NET writes, from an object of the application.</summary>
    private sealed class Message(Seen seen)
    {
        public int Number
        {
            get
            {
                seen.Look();
                return 1;
            }
        }
    }

    /// <summary>What .NET reads to send it.</summary>
    private sealed class Source(Seen seen) : MemoryStream(new byte[300_000])
    {
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            seen.Look();
            return base.ReadAsync(buffer, cancellationToken);
        }
    }

    /// <summary>A library, whose methods await each other.</summary>
    private static class Library
    {
        public static async Task Ask(HttpClient http, Seen seen)
        {
            await Read(http, seen).ConfigureAwait(false);
            seen.Look();
        }

        private static async Task Read(HttpClient http, Seen seen)
        {
            using HttpResponseMessage answer = await Send(http, seen).ConfigureAwait(false);
            seen.Look();
            await answer.Content.ReadAsStringAsync().ConfigureAwait(false);
            seen.Look();
        }

        private static async Task<HttpResponseMessage> Send(HttpClient http, Seen seen)
        {
            HttpResponseMessage answer = await http.GetAsync("/", HttpCompletionOption.ResponseHeadersRead).ConfigureAwait(false);
            seen.Look();
            return answer;
        }
    }

    /// <summary>What an application, which comes back to its context, or a library puts around a call.</summary>
    private sealed class Around(Seen seen, bool comesBack) : DelegatingHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            seen.Look();
            HttpResponseMessage answer = await base.SendAsync(request, cancellationToken).ConfigureAwait(comesBack);
            seen.Look();
            return answer;
        }
    }

    /// <summary>A cache, or a test: the answer is the application's own.</summary>
    private sealed class Answers(Seen seen) : DelegatingHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            using (await base.SendAsync(new HttpRequestMessage(HttpMethod.Get, request.RequestUri), cancellationToken).ConfigureAwait(false))
                seen.Look();
            return new HttpResponseMessage { Content = new Written(seen, 60_000, 12), RequestMessage = request };
        }
    }

    /// <summary>The ways to have a client whose connections are of the rings.</summary>
    private static HttpClient Client(string by, Seen seen)
    {
        if (by.StartsWith("factory", StringComparison.Ordinal))
        {
            var services = new ServiceCollection();
            IHttpClientBuilder client = services.AddLogging().AddHttpClient("rings").UseRings();
            if (by == "factory, application")
                client.AddHttpMessageHandler(() => new Around(seen, comesBack: true)).AddHttpMessageHandler(() => new Around(seen, comesBack: false));
            return services.BuildServiceProvider().GetRequiredService<IHttpClientFactory>().CreateClient("rings");
        }

        return by switch
        {
            "handler" => new HttpClient(new RingHttpHandler()),
            "handler, library" => new HttpClient(new Around(seen, comesBack: false) { InnerHandler = new RingHttpHandler() }),
            "client" => new RingHttpClient(),
            "client, library" => new RingHttpClient(null, new Around(seen, comesBack: false)),
            "client, answers" => new RingHttpClient(null, new Answers(seen)),
            "client, application" => new RingHttpClient(null, new Around(seen, comesBack: false), new Around(seen, comesBack: true), new Around(seen, comesBack: false)),
            _ => throw new ArgumentException(by),
        };
    }

    public static TheoryData<string, string> Ways()
    {
        var ways = new TheoryData<string, string>();
        foreach (string how in (string[])["body", "body reader", "body cleared", "answer", "large answer", "answer writer", "socket"])
            ways.Add(how, "handler");
        foreach (string by in (string[])["handler", "handler, library", "client", "client, library", "client, application", "factory", "factory, application"])
        {
            foreach (string how in (string[])["call", "call string", "call stream", "call content", "call large content", "call redirected", "call asked before", "call json", "call stream content", "call library"])
                ways.Add(how, by);
        }

        foreach (string how in (string[])["call", "call string", "call stream", "call library"])
            ways.Add(how, "client, answers");
        return ways;
    }

    private static async Task Wait(string how, HttpContext context, HttpClient http, Seen seen)
    {
        var bytes = new byte[Piece];
        switch (how)
        {
            case "body":
                while (await context.Request.Body.ReadAsync(bytes).ConfigureAwait(false) > 0)
                    seen.Look();
                seen.Look();
                break;
            case "body reader":
                while (true)
                {
                    ReadResult read = await context.Request.BodyReader.ReadAsync().ConfigureAwait(false);
                    seen.Look();
                    context.Request.BodyReader.AdvanceTo(read.Buffer.End);
                    if (read.IsCompleted)
                        break;
                }

                break;
            case "body cleared": // some libraries put the context aside by themselves: an await that waits gives it back
                for (int count = 1; count > 0;)
                {
                    SynchronizationContext.SetSynchronizationContext(null);
                    ValueTask<int> read = context.Request.Body.ReadAsync(bytes);
                    bool waits = !read.IsCompleted;
                    count = await read;
                    if (waits)
                        seen.Look();
                }

                break;
            case "answer":
            case "large answer":
                int size = how == "answer" ? 100_000 : 300_000;
                context.Response.ContentLength = 30 * size;
                for (int i = 0; i < 30; i++)
                {
                    await context.Response.Body.WriteAsync(new byte[size]).ConfigureAwait(false);
                    seen.Look();
                }

                break;
            case "answer writer":
                context.Response.ContentLength = 30 * 100_000;
                await context.Response.StartAsync().ConfigureAwait(false);
                for (int i = 0; i < 30; i++)
                {
                    await context.Response.BodyWriter.WriteAsync(new byte[100_000]).ConfigureAwait(false);
                    seen.Look();
                }

                break;
            case "call":
                using (await http.GetAsync("/").ConfigureAwait(false))
                    seen.Look();
                break;
            case "call string":
                await http.GetStringAsync("/slow").ConfigureAwait(false);
                seen.Look();
                break;
            case "call stream":
                using (HttpResponseMessage answer = await http.GetAsync("/slow", HttpCompletionOption.ResponseHeadersRead).ConfigureAwait(false))
                {
                    seen.Look();
                    await using Stream stream = await answer.Content.ReadAsStreamAsync().ConfigureAwait(false);
                    while (await stream.ReadAsync(bytes).ConfigureAwait(false) > 0)
                        seen.Look();
                }

                break;
            case "call content":
            case "call large content":
            case "call redirected":
            case "call asked before":
                using (var request = new HttpRequestMessage(HttpMethod.Post, how == "call redirected" ? "/again" : "/take") { Content = new Written(seen, how == "call large content" ? 300_000 : 60_000, 12) })
                {
                    request.Headers.ExpectContinue = how == "call asked before";
                    using (await http.SendAsync(request).ConfigureAwait(false))
                        seen.Look();
                }

                break;
            case "call json":
                using (await http.PostAsync("/again", System.Net.Http.Json.JsonContent.Create(new Message(seen))).ConfigureAwait(false))
                    seen.Look();
                break;
            case "call stream content":
                using (await http.PostAsync("/take", new StreamContent(new Source(seen))).ConfigureAwait(false))
                    seen.Look();
                break;
            case "call library":
                await Library.Ask(http, seen);
                break;
            case "socket":
                using (WebSocket socket = await context.WebSockets.AcceptWebSocketAsync().ConfigureAwait(false))
                {
                    while (true)
                    {
                        ValueWebSocketReceiveResult came = await socket.ReceiveAsync(bytes.AsMemory(), CancellationToken.None).ConfigureAwait(false);
                        seen.Look();
                        if (came.MessageType == WebSocketMessageType.Close)
                            break;
                        await socket.SendAsync(bytes.AsMemory(0, came.Count), came.MessageType, came.EndOfMessage, CancellationToken.None).ConfigureAwait(false);
                        seen.Look();
                    }

                    await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None).ConfigureAwait(false);
                }

                break;
        }
    }

    [RingsTheory]
    [MemberData(nameof(Ways))]
    public async Task Code_that_left_its_context_never_goes_on_on_the_ring_without_it(string how, string by)
    {
        var seen = new Seen();
        int began = 0;
        await using Served back = await Start(Behind, kestrel: static k => k.Limits.MaxRequestBodySize = null);
        using HttpClient http = Client(by, seen);
        http.BaseAddress = back.Url;
        await using Served server = await Start(async context =>
        {
            if (context.Request.Path == "/where")
            {
                await context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring");
                return;
            }

            if (SynchronizationContext.Current is RingRequestContext)
                began++;
            await Wait(how, context, http, seen).ConfigureAwait(false);
            if (!context.Response.HasStarted)
                await context.Response.WriteAsync("done").ConfigureAwait(false);
        }, kestrel: static k => k.Limits.MaxRequestBodySize = null, pool: new RingPool(new RingPoolOptions { Rings = 1, InlineBackoffFactor = 2 }), pipeline: app =>
        {
            app.UseWebSockets();
            app.UseRingFiles();
        });
        for (int round = 0; round < 10; round++)
        {
            using Socket client = await server.Connect();
            for (int inRow = 0; inRow < 5;)
            {
                await client.Get("/where");
                inRow = System.Text.Encoding.ASCII.GetString((await client.Answer()).Body) == "ring" ? inRow + 1 : 0;
            }

            switch (how)
            {
                case "body" or "body reader" or "body cleared":
                    await client.Write($"POST / HTTP/1.1\r\nHost: a\r\nConnection: close\r\nContent-Length: {20 * Piece}\r\n\r\n");
                    for (int i = 0; i < 20; i++)
                    {
                        await Task.Delay(1);
                        await client.SendAsync(new byte[Piece]);
                    }

                    break;
                case "socket":
                    await client.Write("GET / HTTP/1.1\r\nHost: a\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n");
                    for (int i = 0; i < 20; i++)
                    {
                        await Task.Delay(1);
                        await client.SendAsync((byte[])[0x82, 0x81, 0, 0, 0, 0, 7]); // a message of one byte
                    }

                    await client.SendAsync((byte[])[0x88, 0x80, 0, 0, 0, 0]);
                    break;
                default:
                    await client.Write("GET / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
                    break;
            }

            var taken = new byte[60_000];
            while (await client.ReceiveAsync(taken).WaitAsync(Guard) > 0)
            {
                if (how.Contains("answer", StringComparison.Ordinal))
                    await Task.Delay(1); // slower than the server
            }
        }

        Assert.True(began > 3 && seen.All >= began, $"{how}: {began} requests began on the ring: this test says nothing. {seen}");
        Assert.True(seen is { Untold: 0, InCall: 0 }, $"{how}: {seen}");
    }

    /// <summary>
    /// What it is for: where there is a context, .NET hands each await that wants none to the thread pool. A call then took 29 to 46 % of the requests of a gateway. The code of .NET's that a
    /// call goes through runs without one, and what awaits it goes on on the ring, with its own. Through handlers of the application's, that is so of code that comes back to its context: of any
    /// other, one hop is left.
    /// </summary>
    [RingsTheory]
    [InlineData("client", false)]
    [InlineData("factory", false)]
    [InlineData("handler", true)]
    [InlineData("client, library", true)]
    [InlineData("client, application", true)]
    [InlineData("factory, application", true)]
    public async Task Code_goes_on_on_its_ring_after_a_call(string by, bool comesBack)
    {
        await using Served back = await Start(static context => context.Response.WriteAsync("ok"));
        var seen = new Seen();
        using HttpClient http = Client(by, seen);
        http.BaseAddress = back.Url;
        await using Served server = await Start(async context =>
        {
            bool begins = SynchronizationContext.Current is RingRequestContext;
            using (await http.GetAsync("/").ConfigureAwait(comesBack))
                seen.Look();
            await context.Response.WriteAsync(!begins ? "began elsewhere" : RingThread.Current is null ? "left" : "stayed");
        }, pool: new RingPool(new RingPoolOptions { Rings = 1, InlineBackoffFactor = 2 }));
        using Socket client = await server.Connect();

        // A machine at work may take the ring's processor from it, and the ring then gives its code away for a while: never for long
        int inRow = 0;
        for (int i = 0; inRow < 20; i++)
        {
            Assert.True(i < 5_000, $"{by}: never twenty in a row. {seen}");
            await client.Get("/");
            inRow = System.Text.Encoding.ASCII.GetString((await client.Answer().WaitAsync(Guard)).Body) == "stayed" ? inRow + 1 : 0;
        }

        Assert.True(seen is { Untold: 0, InCall: 0 }, $"{by}: {seen}");
    }

    /// <summary>
    /// One request holds a semaphore for as long as its call to another server lasts. Another one of the same ring waits for that semaphore without await, once a call of its own has ended: the ring, which was not told, waited
    /// with it, and never received the answer that the first was waiting for. All its connections were lost, for good.
    /// </summary>
    [RingsTheory]
    [InlineData("call", "client")]
    [InlineData("call", "factory")]
    [InlineData("body", "handler")]
    [InlineData("body cleared", "handler")]
    public async Task A_request_that_blocks_after_it_left_its_context_does_not_hold_its_ring(string how, string by)
    {
        using var gate = new SemaphoreSlim(1);
        var goOn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var isHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int blocked = 0;
        await using Served back = await Start(async context =>
        {
            if (context.Request.Path == "/slow")
                await goOn.Task;
            await context.Response.WriteAsync("ok");
        });
        using HttpClient http = Client(by, new Seen());
        http.BaseAddress = back.Url;
        await using Served server = await Start(async context =>
        {
            switch (context.Request.Path)
            {
                case "/holds":
                    await gate.WaitAsync();
                    isHeld.SetResult();
                    await http.GetAsync("/slow");
                    gate.Release();
                    break;
                case "/blocks":
                    if (how == "body cleared")
                        SynchronizationContext.SetSynchronizationContext(null);
                    if (how == "call")
                        await http.GetAsync("/").ConfigureAwait(false);
                    else
                        await context.Request.BodyReader.ReadAsync().ConfigureAwait(false);
                    if (RingThread.Current is not null)
                        Interlocked.Increment(ref blocked);
#pragma warning disable CA1849 // the subject of the test
                    gate.Wait();
#pragma warning restore CA1849
                    gate.Release();
                    break;
            }

            await context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring");
        }, pool: new RingPool(new RingPoolOptions { Rings = 1, InlineBackoffFactor = 2 }));
        for (int round = 0; Volatile.Read(ref blocked) == 0; round++)
        {
            Assert.True(round < 20, "It never blocks on the ring: this test says nothing");
            (goOn, isHeld) = (new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
            using Socket holds = await server.Connect(), blocks = await server.Connect(), other = await server.Connect();
            await OnRing(holds);
            await OnRing(blocks);
            await holds.Get("/holds");
            await isHeld.Task.WaitAsync(Guard);
            if (how == "call")
            {
                await blocks.Get("/blocks");
            }
            else
            {
                await blocks.Write("POST /blocks HTTP/1.1\r\nHost: a\r\nContent-Length: 1\r\n\r\n");
                await Task.Delay(20);
                await blocks.Write("a");
            }

            await Task.Delay(100);
            goOn.SetResult(); // the answer comes to the ring
            await other.Get("/where");
            Assert.StartsWith("HTTP/1.1 200", (await other.Answer().WaitAsync(Guard)).Head);
            Assert.StartsWith("HTTP/1.1 200", (await holds.Answer().WaitAsync(Guard)).Head);
            Assert.StartsWith("HTTP/1.1 200", (await blocks.Answer().WaitAsync(Guard)).Head);
        }

        static async Task OnRing(Socket client)
        {
            for (int inRow = 0; inRow < 5;)
            {
                await client.Get("/where");
                inRow = System.Text.Encoding.ASCII.GetString((await client.Answer()).Body) == "ring" ? inRow + 1 : 0;
            }
        }
    }
}
