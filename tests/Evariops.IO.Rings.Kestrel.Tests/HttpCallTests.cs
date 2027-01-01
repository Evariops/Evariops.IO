using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using static Evariops.IO.Rings.Kestrel.Tests.Served;
using static Evariops.IO.Rings.Kestrel.Tests.Wire;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>
/// The calls a request makes to another server through <see cref="RingHttpHandler"/>: over connections of its own ring, with
/// the behavior of HttpClient over its own sockets.
/// </summary>
public class HttpCallTests
{
    /// <summary>A server on one ring whose requests call another one, and a client that has its attention: its requests run on the ring.</summary>
    private sealed class Gateway : IAsyncDisposable
    {
        public required Served Front;
        public required Served Back;
        public required HttpClient Http;
        public required RingHttpHandler Handler;
        public required Socket Client;

        public RingThread Ring => Front.Pool.CodeRings.Single();

        /// <summary>The connections that live on the ring because its requests made them: the others are the listener, and the client's.</summary>
        public int Made => Ring.StreamCount - 2;

        public static async Task<Gateway> Start(RequestDelegate back, Func<HttpClient, HttpContext, Task> front,
            Action<SocketsHttpHandler>? configure = null, Action<ListenOptions>? listen = null)
        {
            Served served = await Served.Start(back, listen);
            var handler = new RingHttpHandler(configure);
            var http = new HttpClient(handler) { BaseAddress = served.Url };
            Served server = await Served.Start(context => context.Request.Path == "/where"
                    ? context.Response.WriteAsync(RingThread.Current is null ? "pool" : "ring")
                    : front(http, context),
                kestrel: k => k.AllowSynchronousIO = true, pool: new RingPool(new RingPoolOptions { Rings = 1, InlineBackoffFactor = 2 }));
            var gateway = new Gateway { Front = server, Back = served, Http = http, Handler = handler, Client = await server.Connect() };
            await gateway.OnRing();
            return gateway;
        }

        /// <summary>Asks until ten answers in a row come from the ring: code that runs for the first time is compiled there, which holds it.</summary>
        public async Task OnRing()
        {
            long start = Stopwatch.GetTimestamp();
            for (int inRow = 0; inRow < 10;)
            {
                Assert.True(Stopwatch.GetElapsedTime(start) < Guard, "The ring never serves ten requests in a row");
                inRow = Text(await Ask("/where")) == "ring" ? inRow + 1 : 0;
            }
        }

        public async Task<byte[]> Ask(string path = "/")
        {
            await Client.Get(path);
            (string head, byte[] body) = await Client.Answer();
            Assert.True(head.StartsWith("HTTP/1.1 200", StringComparison.Ordinal), head + Front.Log);
            return body;
        }

        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            Http.Dispose();
            await Front.DisposeAsync();
            await Back.DisposeAsync();
        }
    }

    private static string Text(byte[] bytes) => Encoding.UTF8.GetString(bytes);

    // ---- Where a call goes ----------------------------------------------------------------------------------

    // What it is for: the answer arrives on the ring where the request goes on. A call that left by the other connections would
    // work as well, and nobody would see that it gains nothing
    [RingsFact]
    public async Task A_request_calls_over_one_connection_of_its_ring_and_goes_on_there()
    {
        int elsewhere = 0;
        await using Gateway gateway = await Gateway.Start(
            context => context.Response.WriteAsync("from behind"),
            async (http, context) =>
            {
                RingThread? before = RingThread.Current;
                string answer = await http.GetStringAsync("/");
                if (before is not null && RingThread.Current != before)
                    elsewhere++;
                await context.Response.WriteAsync(answer);
            });
        for (int i = 0; i < 50; i++)
        {
            Assert.Equal("from behind", Text(await gateway.Ask()));
            await gateway.OnRing();
        }

        Assert.Equal(1, gateway.Made);
        Assert.InRange(elsewhere, 0, 25); // the first calls: their code is compiled on the ring, which then takes none for a while
    }

    /// <summary>A body that the application writes itself, from the thread pool, and that says where it goes on.</summary>
    private sealed class Written(Action goesOn) : HttpContent
    {
        protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            SynchronizationContext.SetSynchronizationContext(null); // as ConfigureAwait(false) does
            await new RequestTests.FromElsewhere();
            for (int i = 0; i < 64; i++)
            {
                await stream.WriteAsync(new byte[1 << 18]).ConfigureAwait(false);
                goesOn();
            }
        }

        protected override bool TryComputeLength(out long length)
        {
            length = 64 << 18;
            return true;
        }
    }

    // The application's code that writes to a slow server went on where there was room again: on the ring, which nobody told when it
    // blocked there. It waited for itself, for good
    [RingsFact]
    public async Task What_writes_the_body_of_a_call_is_not_on_the_ring_without_a_context()
    {
        int untold = 0;
        await using Gateway gateway = await Gateway.Start(
            async context =>
            {
                await Task.Delay(50); // the one that writes waits
                await context.Request.Body.CopyToAsync(Stream.Null);
            },
            async (http, context) =>
            {
                using var body = new Written(() =>
                {
                    if (RingThread.Current is not null && SynchronizationContext.Current is not RingRequestContext)
                        Interlocked.Increment(ref untold);
                });
                using HttpResponseMessage answer = await http.PostAsync("/", body);
                await context.Response.WriteAsync($"{(int)answer.StatusCode}");
            }, listen: l => l.KestrelServerOptions.Limits.MaxRequestBodySize = null);
        for (int i = 0; i < 5; i++)
        {
            await gateway.OnRing();
            Assert.Equal("200", Text(await gateway.Ask()));
        }

        Assert.Equal(0, untold);
    }

    // From the thread pool, or where the code may block without the ring's knowledge, a call goes over a ring apart: the one that
    // serves the request would have to be woken for it, or could wait for itself
    [RingsTheory]
    [InlineData("pool")]
    [InlineData("left")]
    [InlineData("sync")]
    public async Task A_call_from_elsewhere_takes_none_of_the_rings_connections(string from)
    {
        await using Gateway gateway = await Gateway.Start(
            context => context.Response.WriteAsync("from behind"),
            async (http, context) =>
            {
                string answer = from switch
                {
                    "pool" => await Task.Run(() => http.GetStringAsync("/")),
                    "sync" => new StreamReader(http.Send(new HttpRequestMessage(HttpMethod.Get, "/")).Content.ReadAsStream()).ReadToEnd(),
                    _ => await Left(http),
                };
                await context.Response.WriteAsync(answer);
            });
        for (int i = 0; i < 5; i++)
        {
            Assert.Equal("from behind", Text(await gateway.Ask()));
            await gateway.OnRing();
        }

        Assert.Equal(0, gateway.Made);
        Assert.Equal(from != "sync", gateway.Handler.HasCalledFromApart); // without await, a call goes over .NET's sockets

        static async Task<string> Left(HttpClient http)
        {
            SynchronizationContext.SetSynchronizationContext(null);
            return await http.GetStringAsync("/").ConfigureAwait(false);
        }
    }

    // The usual way to call without await, by code that left its request's context on the ring: nobody tells the ring that it
    // is held, and the call must need nothing of it
    [RingsFact]
    public async Task Code_that_holds_its_ring_without_a_word_gets_its_answer()
    {
        await using Gateway gateway = await Gateway.Start(
            context => context.Response.WriteAsync("from behind"),
            (http, context) =>
            {
                SynchronizationContext.SetSynchronizationContext(null);
                string direct = http.GetStringAsync("/").Result;
                return context.Response.WriteAsync(direct + ", " + Task.Run(() => http.GetStringAsync("/")).GetAwaiter().GetResult());
            });
        for (int i = 0; i < 5; i++)
        {
            Assert.Equal("from behind, from behind", Text(await gateway.Ask()));
            await gateway.OnRing();
        }
    }

    // The same program runs everywhere: on the ring apart, or on .NET's sockets where there is no io_uring
    [Fact]
    public async Task It_serves_any_program_with_or_without_io_uring()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        Task serving = Task.Run(async () =>
        {
            using Socket peer = await listener.AcceptSocketAsync();
            var request = new byte[4096];
            await peer.ReceiveAsync(request);
            await peer.Write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
            await peer.Rest();
        });
        using (var http = new HttpClient(new RingHttpHandler()))
            Assert.Equal("ok", await http.GetStringAsync($"http://{listener.LocalEndpoint}/").WaitAsync(Guard));
        await serving.WaitAsync(Guard);
    }

    [Fact]
    public void Its_settings_are_those_of_an_ordinary_handler_but_for_who_connects()
    {
        TimeSpan? seen = null;
        using (new RingHttpHandler(h => seen = h.PooledConnectionIdleTimeout))
            Assert.NotNull(seen);
        Assert.Throws<ArgumentException>(() => new RingHttpHandler(h => h.ConnectCallback = (_, _) => default));
    }

    // ---- What HttpClient does over it -------------------------------------------------------------------------

    [RingsTheory]
    [InlineData("1.1", false)]
    [InlineData("1.1", true)]
    [InlineData("2.0", false)]
    [InlineData("2.0", true)]
    public async Task Bodies_of_every_size_go_and_come_back_whole(string version, bool tls)
    {
        await using Gateway gateway = await Gateway.Start(
            async context =>
            {
                context.Response.ContentLength = context.Request.Headers.ContainsKey("chunked") ? null : context.Request.ContentLength;
                var all = new MemoryStream(); // over HTTP/2 HttpClient reads no answer before its request has left, whatever carries it
                await context.Request.Body.CopyToAsync(all);
                await context.Response.Body.WriteAsync(all.GetBuffer().AsMemory(0, (int)all.Length));
            },
            async (http, context) =>
            {
                int length = int.Parse(context.Request.Path.Value![1..]);
                byte[] sent = Bytes(length, seed: length);
                await Task.WhenAll(Enumerable.Range(0, 4).Select(async i =>
                {
                    using var request = new HttpRequestMessage(HttpMethod.Post, tls ? $"https://localhost:{http.BaseAddress!.Port}/" : "/")
                    {
                        Version = Version.Parse(version),
                        VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                        Content = new ByteArrayContent(sent),
                    };
                    if (i % 2 == 0)
                        request.Headers.Add("chunked", "yes");
                    using HttpResponseMessage answer = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead);
                    Assert.Equal(version, answer.Version.ToString());
                    Same(sent, await answer.Content.ReadAsByteArrayAsync());
                }));
                await context.Response.WriteAsync("whole");
            },
            h => h.SslOptions = new SslClientAuthenticationOptions { RemoteCertificateValidationCallback = (_, _, _, _) => true },
            l =>
            {
                l.Protocols = tls ? HttpProtocols.Http1AndHttp2 : version == "2.0" ? HttpProtocols.Http2 : HttpProtocols.Http1;
                if (tls)
                    l.UseHttps(ServerTests.Certificate());
            });
        foreach (int length in (int[])[0, 1, 1000, 70_000, 3_000_000])
        {
            Assert.Equal("whole", Text(await gateway.Ask("/" + length)));
            await gateway.OnRing();
        }

        Assert.InRange(gateway.Made, 1, 4);
    }

    // Cookies belong to the client, not to the connections: one got by a request of a ring is sent by those of the others,
    // and by the calls that come from no ring
    [RingsFact]
    public async Task A_cookie_got_on_a_ring_is_sent_from_everywhere()
    {
        await using Gateway gateway = await Gateway.Start(
            context =>
            {
                if (context.Request.Path == "/set")
                    context.Response.Cookies.Append("a", "1");
                return context.Response.WriteAsync(context.Request.Cookies["a"] ?? "none");
            },
            async (http, context) => await context.Response.WriteAsync(await http.GetStringAsync(context.Request.Path)));
        await gateway.Ask("/set");
        Assert.Equal(1, gateway.Made);
        Assert.Equal("1", await gateway.Http.GetStringAsync("/").WaitAsync(Guard));
    }

    // A server that closes an idle connection is no failure of the next call, which must notice and make another
    [RingsFact]
    public async Task A_connection_its_server_closed_is_not_used_again()
    {
        await using Gateway gateway = await Gateway.Start(
            context =>
            {
                context.Response.Headers.Connection = context.Request.Path == "/last" ? "close" : default;
                return context.Response.WriteAsync("ok");
            },
            async (http, context) => await context.Response.WriteAsync(await http.GetStringAsync(context.Request.Path)));
        for (int i = 0; i < 20; i++)
        {
            Assert.Equal("ok", Text(await gateway.Ask()));
            if (i % 2 == 0) // reset while it is idle: the ring knows before the next call comes
            {
                IRingConnectionFeature last = gateway.Back.Connections.Last();
                ((Microsoft.AspNetCore.Connections.ConnectionContext)last).Abort();
                await last.Ended.WaitAsync(Guard);
            }

            Assert.Equal("ok", Text(await gateway.Ask("/last")));
            await gateway.OnRing();
        }

        // On a slow machine the thread pool may have served the last call, over a connection apart: that of the ring then waits, open, for
        // the ring's next call, which closes it
        long start = Stopwatch.GetTimestamp();
        while (gateway.Made > 0)
        {
            Assert.True(Stopwatch.GetElapsedTime(start) < Guard, "The connections stay on the ring once their server closed them");
            await Task.Delay(5);
            await gateway.OnRing();
            await gateway.Ask("/last");
        }
    }

    // HttpClient gives a call up by closing its connection from another thread, under the read that waits
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_call_given_up_ends_at_once_and_so_does_its_connection(bool inBody)
    {
        var gone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using Gateway gateway = await Gateway.Start(
            async context =>
            {
                if (context.Request.Path != "/wait")
                {
                    await context.Response.WriteAsync("ok");
                    return;
                }

                if (inBody)
                    await context.Response.WriteAsync("begun");
                await Task.Delay(Guard, context.RequestAborted).ContinueWith(_ => { });
                gone.TrySetResult();
            },
            async (http, context) =>
            {
                if (context.Request.Path != "/wait")
                {
                    await context.Response.WriteAsync(await http.GetStringAsync("/"));
                    return;
                }

                using var patience = new CancellationTokenSource(100);
                OperationCanceledException e = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => http.GetStringAsync("/wait", patience.Token));
                Assert.Equal(patience.Token, e.CancellationToken);
                await context.Response.WriteAsync("given up");
            });
        Assert.Equal("ok", Text(await gateway.Ask()));
        await gateway.OnRing();
        long start = Stopwatch.GetTimestamp();
        Assert.Equal("given up", Text(await gateway.Ask("/wait")));
        Assert.True(Stopwatch.GetElapsedTime(start) < Guard / 3);
        await gone.Task.WaitAsync(Guard / 3);
        await Until(() => gateway.Made == 0, "The connection stays on the ring");
        Assert.Equal("ok", Text(await gateway.Ask()));
    }

    [RingsFact]
    public async Task A_refused_connection_fails_as_it_does_with_sockets()
    {
        using var closed = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        closed.Bind(new IPEndPoint(IPAddress.Loopback, 0)); // bound and not listening: nobody else gets the port
        int port = ((IPEndPoint)closed.LocalEndPoint!).Port;
        await using Gateway gateway = await Gateway.Start(
            context => context.Response.WriteAsync("ok"),
            async (http, context) =>
            {
                foreach (string host in (string[])["127.0.0.1", "localhost"])
                {
                    HttpRequestException e = await Assert.ThrowsAsync<HttpRequestException>(() => http.GetStringAsync($"http://{host}:{port}/"));
                    Assert.Equal(HttpRequestError.ConnectionError, e.HttpRequestError);
                    Assert.Equal(SocketError.ConnectionRefused, Assert.IsType<SocketException>(e.InnerException).SocketErrorCode);
                }

                HttpRequestException unknown = await Assert.ThrowsAsync<HttpRequestException>(() => http.GetStringAsync("http://no.such.host.invalid/"));
                Assert.Equal(HttpRequestError.NameResolutionError, unknown.HttpRequestError);
                await context.Response.WriteAsync("as expected");
            });
        Assert.Equal("as expected", Text(await gateway.Ask()));
        Assert.Equal(0, gateway.Made);
    }

    // ---- Code that blocks -------------------------------------------------------------------------------------

    // The call needs the ring that the code holds: the ring is told of the wait, and serves its connections from inside it.
    // The second way is that of a library, which left the request's context before it reads an answer without await
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_request_that_blocks_on_its_call_gets_its_answer(bool left)
    {
        byte[] body = Bytes(2_000_000);
        await using Gateway gateway = await Gateway.Start(
            async context =>
            {
                await context.Response.Body.WriteAsync(body.AsMemory(0, 1000));
                await context.Response.Body.FlushAsync();
                await Task.Delay(50);
                await context.Response.Body.WriteAsync(body.AsMemory(1000));
            },
            (http, context) =>
            {
                Task<HttpResponseMessage> call = http.GetAsync("/", HttpCompletionOption.ResponseHeadersRead);
                if (!left)
                {
                    using HttpResponseMessage blocked = call.Result;
                    Same(body, blocked.Content.ReadAsByteArrayAsync().Result);
                    return context.Response.WriteAsync("whole");
                }

                return Left(call, context);
            });
        for (int i = 0; i < 3; i++)
        {
            Assert.Equal("whole", Text(await gateway.Ask()));
            await gateway.OnRing();
        }

        Assert.Equal(1, gateway.Made);

        async Task Left(Task<HttpResponseMessage> call, HttpContext context)
        {
            using HttpResponseMessage answer = await call;
            SynchronizationContext.SetSynchronizationContext(null);
            var all = new MemoryStream();
            answer.Content.ReadAsStream().CopyTo(all);
            Same(body, all.ToArray());
            await context.Response.WriteAsync("whole");
        }
    }

    // ---- Lives ------------------------------------------------------------------------------------------------

    // Nobody disposes this answer, nor reads it to its end: the ring knows the connection, which would live for as long as the
    // other server wants
    [RingsFact]
    public async Task The_connection_of_a_forgotten_answer_closes()
    {
        await using Gateway gateway = await Gateway.Start(
            async context =>
            {
                await context.Response.WriteAsync("begun");
                await Task.Delay(Guard * 2, context.RequestAborted).ContinueWith(_ => { });
            },
            async (http, context) =>
            {
                await Forget(http);
                await context.Response.WriteAsync("forgotten");
            });
        Assert.Equal("forgotten", Text(await gateway.Ask()));
        await Until(() =>
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            return gateway.Made == 0;
        }, "The connection stays on the ring");

        [MethodImpl(MethodImplOptions.NoInlining)]
        static async Task Forget(HttpClient http) => _ = await http.GetAsync("/", HttpCompletionOption.ResponseHeadersRead);
    }

    /// <summary>What the metrics tell: the connections that came and those that requests made, apart, and that they ended as they should.</summary>
    [RingsTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Connections_that_end_in_order_are_counted_so(bool byServer)
    {
        await using Gateway gateway = await Gateway.Start(
            context => context.Response.WriteAsync("ok"),
            async (http, context) => await context.Response.WriteAsync(await http.GetStringAsync("/")));
        for (int i = 0; i < 5; i++)
        {
            using Socket client = await gateway.Front.Connect();
            await client.Write($"GET / HTTP/1.1\r\nHost: a\r\n{(byServer ? "Connection: close\r\n" : "")}\r\n");
            await client.Answer();
            if (byServer)
                Assert.Equal(0, await client.ReceiveAsync(new byte[1]).WaitAsync(Guard));
        }

        const int Accepted = 0, Made = 1, Closed = 0;
        RingThread ring = gateway.Ring;
        await Until(() =>
        {
            gateway.Ask().Wait(Guard); // one that runs on the thread pool calls from a ring apart
            return ring.ConnectionsBegun[Made] > 0;
        }, "No request calls from its ring");
        gateway.Http.Dispose();
        long made = ring.ConnectionsBegun[Made];
        await Until(() => ring.ConnectionsEnded.Sum() == 5 + made, "They are not counted");
        Assert.Equal(6, ring.ConnectionsBegun[Accepted]); // the gateway's own client is there still
        Assert.Equal((5, made), (ring.ConnectionsEnded[Closed], ring.ConnectionsEnded[Made * RingThread.ConnectionEnds.Length + Closed]));
    }

    [RingsFact]
    public async Task A_disposed_handler_closes_the_connections_of_every_ring()
    {
        await using Gateway gateway = await Gateway.Start(
            context => context.Response.WriteAsync("ok"),
            async (http, context) => await context.Response.WriteAsync(await http.GetStringAsync("/")));
        await gateway.Ask();
        Assert.Equal(1, gateway.Made);
        gateway.Http.Dispose();
        await Until(() => gateway.Made == 0, "The connection stays on the ring");
    }

    // ---- The stream, without HTTP -----------------------------------------------------------------------------

    /// <summary>One connection made by a ring, and its peer.</summary>
    private sealed class Made : IAsyncDisposable
    {
        public required RingPool Pool;
        public required RingThread Ring;
        public required RingConnection Connection;
        public required RingStream Stream;
        public required Socket Peer;

        public static async Task<Made> Make(IPAddress? address = null)
        {
            (RingPool pool, RingThread ring) = OneRing();
            using var listener = new Socket((address ?? IPAddress.Loopback).AddressFamily, SocketType.Stream, ProtocolType.Tcp);
            listener.Bind(new IPEndPoint(address ?? IPAddress.Loopback, 0));
            listener.Listen();
            var at = (IPEndPoint)listener.LocalEndPoint!;
            RingConnection connection = await RingDial.Connect(ring, new DnsEndPoint(at.Address.ToString(), at.Port), servesOnRing: true, keepAlive: 0, default).WaitAsync(Guard);
            return new Made { Pool = pool, Ring = ring, Connection = connection, Stream = new RingStream(connection), Peer = await listener.AcceptAsync() };
        }

        public async ValueTask DisposeAsync()
        {
            await Stream.DisposeAsync();
            Peer.Dispose();
            await Pool.DisposeAsync().AsTask().WaitAsync(Guard);
        }
    }

    private static (RingPool Pool, RingThread Ring) OneRing()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        Assert.True(pool.TryCarryStreams());
        return (pool, pool.NextCodeRing());
    }

    [RingsFact]
    public async Task A_read_gives_what_is_there_and_one_of_nothing_waits_for_it()
    {
        await using Made made = await Made.Make();
        ValueTask<int> waits = made.Stream.ReadAsync(Memory<byte>.Empty);
        await Task.Delay(20);
        Assert.False(waits.IsCompleted);
        await made.Peer.Write("abcdef");
        Assert.Equal(0, await waits.AsTask().WaitAsync(Guard));
        var got = new byte[4];
        Assert.Equal(4, await made.Stream.ReadAsync(got).AsTask().WaitAsync(Guard));
        Assert.Equal("abcd", Text(got));
        Assert.Equal(2, await made.Stream.ReadAsync(got).AsTask().WaitAsync(Guard));
        Assert.Equal("ef", Text(got[..2]));
        made.Peer.Shutdown(SocketShutdown.Send);
        Assert.Equal(0, await made.Stream.ReadAsync(got).AsTask().WaitAsync(Guard));
        await made.Stream.WriteAsync("still"u8.ToArray()); // the peer finished sending, not receiving
        Assert.Equal("still", Text(await made.Peer.Exactly(5)));
    }

    [RingsFact]
    public async Task A_cancelled_read_leaves_the_connection_as_it_was()
    {
        await using Made made = await Made.Make();
        var got = new byte[10];
        using var patience = new CancellationTokenSource(20);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => made.Stream.ReadAsync(got, patience.Token).AsTask().WaitAsync(Guard));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => made.Stream.ReadAsync(got, new CancellationToken(true)).AsTask());
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => made.Stream.WriteAsync(got, new CancellationToken(true)).AsTask());
        Task<int> read = made.Stream.ReadAsync(got).AsTask();
        await Assert.ThrowsAsync<InvalidOperationException>(() => made.Stream.ReadAsync(got).AsTask()); // two at a time would mix the bytes
        await made.Peer.Write("abc");
        Assert.Equal(3, await read.WaitAsync(Guard));
    }

    // Closed from another thread at any moment, a read or a write under way ends, with an error, and the connection with it
    [RingsFact]
    public async Task A_stream_closed_under_its_reader_and_its_writer_ends_both()
    {
        await Task.WhenAll(Enumerable.Range(0, 5).Select(k => Task.Run(() => Close(k * 6)))); // some wait for the time a peer is given
        static async Task Close(int first)
        {
            for (int i = first; i < first + 6; i++)
                await CloseOnce(i);
        }

        static async Task CloseOnce(int i)
        {
            await using Made made = await Made.Make();
            Task reading = Endless(() => made.Stream.ReadAsync(new byte[100]).AsTask());
            Task writing = Endless(() => made.Stream.WriteAsync(new byte[50_000]).AsTask());
            if (i % 2 == 0)
                await made.Peer.Write(new byte[i * 100]);
            Thread.SpinWait(i * 2000);
            if (i % 3 == 0)
                await Task.Delay(5); // the writer waits for its peer, which reads nothing
            made.Stream.Dispose();
            await Assert.ThrowsAnyAsync<Exception>(() => reading.WaitAsync(Guard));
            await Assert.ThrowsAnyAsync<Exception>(() => writing.WaitAsync(Guard));
            Assert.False(reading.Exception!.InnerException is OperationCanceledException || writing.Exception!.InnerException is OperationCanceledException);
            await Assert.ThrowsAsync<ObjectDisposedException>(() => made.Stream.ReadAsync(new byte[1]).AsTask());
            await Until(() => made.Ring.StreamCount == 0, "The connection stays on the ring");
        }

        static Task Endless(Func<Task> once) => Task.Run(async () =>
        {
            while (true)
                await once();
        });
    }

    // As with a socket: what was written before the stream is closed arrives, and only a peer that takes nothing is cut
    [RingsFact]
    public async Task What_was_written_before_the_stream_is_closed_arrives_whole()
    {
        await using Made made = await Made.Make();
        byte[] sent = Bytes(8_000_000);
        Task<byte[]> rest = Task.Run(async () =>
        {
            await Task.Delay(100);
            return await made.Peer.Rest();
        });
        await made.Stream.WriteAsync(sent).AsTask().WaitAsync(Guard);
        made.Stream.Dispose();
        Same(sent, await rest.WaitAsync(Guard));

        await using Made deaf = await Made.Make();
        while (deaf.Stream.WriteAsync(new byte[60_000]) is { IsCompleted: true } written)
            await written;
        long start = Stopwatch.GetTimestamp();
        await deaf.Stream.DisposeAsync();
        await Until(() => deaf.Ring.StreamCount == 0, "The connection stays on the ring");
        Assert.InRange(Stopwatch.GetElapsedTime(start).TotalSeconds, 0, 20);
    }

    // A large piece leaves from the caller's memory, which HttpClient fills again as soon as the write ended
    [RingsFact]
    public async Task A_large_piece_leaves_from_the_callers_memory()
    {
        await using Made made = await Made.Make();
        const int Size = 1_000_000;
        Task writing = Task.Run(async () =>
        {
            byte[] buffer = new byte[Size];
            for (int i = 1; i <= 20; i++)
            {
                buffer.AsSpan().Fill((byte)i);
                await made.Stream.WriteAsync(buffer);
                await made.Stream.WriteAsync(buffer.AsMemory(0, 1000));
            }
        });
        for (int i = 1; i <= 20; i++)
        {
            byte[] got = await made.Peer.Exactly(Size + 1000).WaitAsync(Guard);
            Assert.Equal(Size + 1000, got.Length);
            Assert.Equal(-1, got.AsSpan().IndexOfAnyExcept((byte)i));
        }

        await writing.WaitAsync(Guard);
        Assert.Equal(20L * Size, made.Connection.Direct.FromMemory);
    }

    // HttpClient takes an OperationCanceledException for the caller's own wish: a pool that is disposed is a failure
    [RingsFact]
    public async Task A_pool_disposed_under_a_call_fails_it()
    {
        Made made = await Made.Make();
        Task<int> read = made.Stream.ReadAsync(new byte[10]).AsTask();
        await Task.Delay(10);
        await made.Pool.DisposeAsync().AsTask().WaitAsync(Guard);
        await Assert.ThrowsAsync<IOException>(() => read.WaitAsync(Guard));
        await Assert.ThrowsAsync<IOException>(() => made.Stream.WriteAsync(new byte[10]).AsTask().WaitAsync(Guard));
        await Assert.ThrowsAsync<IOException>(() => RingDial.Connect(made.Ring, new DnsEndPoint("127.0.0.1", 1), servesOnRing: true, keepAlive: 0, default).WaitAsync(Guard));
        await made.Stream.DisposeAsync();
        made.Peer.Dispose();
    }

    // ---- Connecting -------------------------------------------------------------------------------------------

    [RingsFact]
    public async Task A_host_of_several_addresses_is_reached_at_the_first_that_answers()
    {
        if (!Socket.OSSupportsIPv6 || (await Dns.GetHostAddressesAsync("localhost")).Length < 2)
            return; // here it has one
        (RingPool pool, RingThread ring) = OneRing();
        await using RingPool _ = pool;
        foreach (IPAddress only in (IPAddress[])[IPAddress.Loopback, IPAddress.IPv6Loopback])
        {
            using var listener = new TcpListener(only, 0);
            listener.Start();
            RingConnection connection = await RingDial.Connect(ring, new DnsEndPoint("localhost", ((IPEndPoint)listener.LocalEndpoint).Port), servesOnRing: true, keepAlive: 0, default).WaitAsync(Guard);
            Assert.Equal(only, connection.RemoteAddress!.Address);
            using Socket peer = await listener.AcceptSocketAsync();
            await connection.DisposeAsync();
        }
    }

    // A listener that accepts nobody, its queue full, answers nothing: the attempt would last two minutes
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_attempt_given_up_ends_at_once(bool byThePool)
    {
        (RingPool pool, RingThread ring) = OneRing();
        await using RingPool _ = pool;
        using var full = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        full.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        full.Listen(0);
        var to = new DnsEndPoint("127.0.0.1", ((IPEndPoint)full.LocalEndPoint!).Port);
        var waiting = new List<Task<RingConnection>>();
        using var patience = new CancellationTokenSource();
        for (int i = 0; i < 4; i++)
            waiting.Add(RingDial.Connect(ring, to, servesOnRing: true, keepAlive: 0, patience.Token));
        await Task.Delay(100);
        Task<RingConnection>[] pending = [.. waiting.Where(w => !w.IsCompleted)];
        Assert.NotEmpty(pending);
        if (byThePool)
            await pool.DisposeAsync().AsTask().WaitAsync(Guard / 3);
        else
            patience.Cancel();
        foreach (Task<RingConnection> attempt in pending)
        {
            if (byThePool)
                await Assert.ThrowsAsync<IOException>(() => attempt.WaitAsync(Guard / 3));
            else
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => attempt.WaitAsync(Guard / 3));
        }

        foreach (Task<RingConnection> made in waiting.Except(pending))
            await (await made).DisposeAsync().AsTask().WaitAsync(Guard);
        if (!byThePool)
            await Until(() => ring.StreamCount == 0, "An attempt stays on the ring");
    }

    // A handler of the application's life, called from the requests of servers that come and go, kept the connections of all their rings
    [RingsFact]
    public async Task A_handler_forgets_the_rings_that_stopped()
    {
        using var handler = new RingHttpHandler();
        using var http = new HttpClient(handler, disposeHandler: false);
        await using Served back = await Served.Start(context => context.Response.WriteAsync("ok"));
        for (int i = 0; i < 4; i++)
        {
            await using Served front = await Served.Start(async context => await context.Response.WriteAsync(
                (RingThread.Current is null ? "pool" : "ring") + await http.GetStringAsync(back.Url)), pool: new RingPool(new RingPoolOptions { Rings = 1, InlineBackoffFactor = 2 }));
            using Socket client = await front.Connect();
            long start = Stopwatch.GetTimestamp();
            for (string from = ""; from != "ringok";)
            {
                Assert.True(Stopwatch.GetElapsedTime(start) < Guard, "The ring never serves");
                await client.Get();
                from = Encoding.ASCII.GetString((await client.Answer()).Body);
            }

            Assert.Equal(1, handler.RingsKept);
        }
    }
}
