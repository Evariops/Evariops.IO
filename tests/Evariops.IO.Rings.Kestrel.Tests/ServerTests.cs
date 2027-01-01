using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using static Evariops.IO.Rings.Kestrel.Tests.Served;
using static Evariops.IO.Rings.Kestrel.Tests.Wire;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>
/// Kestrel on the rings, seen from its clients: bodies whole in both directions whatever the pace of either side, connections
/// that end as they should whoever ends them, and nothing left behind.
/// </summary>
public class ServerTests
{
    private static string Where => RingThread.Current is null ? Thread.CurrentThread.IsThreadPoolThread ? "pool" : "elsewhere" : "ring";

    [RingsFact]
    public async Task Requests_are_served_on_the_thread_pool_when_asked()
    {
        await using Served server = await Start(context => context.Response.WriteAsync(Where), transport: t => t.ResumeOnThreadPool = true);
        using Socket client = await server.Connect();
        for (int i = 0; i < 5; i++)
        {
            await client.Get();
            Assert.Equal("pool", Encoding.ASCII.GetString((await client.Answer()).Body));
        }
    }

    [RingsTheory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(5000)]
    [InlineData(200_000)]
    [InlineData(20_000_000)]
    public async Task A_body_comes_back_whole_while_it_is_sent(int length)
    {
        await using Served server = await Start(async context =>
        {
            context.Response.ContentLength = context.Request.ContentLength;
            await context.Request.BodyReader.CopyToAsync(context.Response.BodyWriter);
        });
        byte[] sent = Bytes(length);
        await Task.WhenAll(Enumerable.Range(0, 3).Select(async _ =>
        {
            using Socket client = await server.Connect();
            for (int i = 0; i < 3; i++)
            {
                Task sending = Task.Run(async () =>
                {
                    await client.Write($"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: {length}\r\n\r\n");
                    await client.Write(sent);
                });
                Same(sent, (await client.Answer()).Body);
                await sending;
            }
        })).WaitAsync(Guard);
    }

    [RingsFact] // three times in a row: the first requests compile the code they run, and may be served by the thread pool
    public async Task What_one_piece_of_code_flushes_on_the_ring_leaves_together()
    {
        await using Served server = await Start(async context =>
        {
            context.Response.ContentLength = 30;
            for (int i = 0; i < 30; i++)
            {
                context.Response.BodyWriter.GetSpan(1)[0] = (byte)('a' + i % 26);
                context.Response.BodyWriter.Advance(1);
                await context.Response.BodyWriter.FlushAsync();
            }
        });
        using Socket client = await server.Connect();
        long start = Stopwatch.GetTimestamp();
        for (int together = 0; together < 3;)
        {
            Assert.True(Stopwatch.GetElapsedTime(start) < Guard, "What a request flushes on the ring never leaves together");
            await client.Get();
            var buffer = new byte[4096];
            string answer = "";
            int receives = 0;
            for (; !answer.EndsWith("\r\n\r\nabcdefghijklmnopqrstuvwxyzabcd", StringComparison.Ordinal); receives++) // the loopback delivers a send whole
                answer += Encoding.ASCII.GetString(buffer, 0, await client.ReceiveAsync(buffer).WaitAsync(Guard));
            together = receives == 1 ? together + 1 : 0;
        }
    }

    [RingsFact]
    public async Task Pipelined_requests_are_answered_in_order()
    {
        await using Served server = await Start(context => context.Response.WriteAsync(context.Request.Path + "\n"));
        using Socket client = await server.Connect();
        const int Count = 5000;
        Task sending = client.Write(string.Concat(Enumerable.Range(0, Count)
            .Select(i => $"GET /{i} HTTP/1.1\r\nHost: a\r\n{(i == Count - 1 ? "Connection: close\r\n" : "")}\r\n")));
        string all = Encoding.ASCII.GetString(await client.Rest()); // ends: the server closes
        await sending;
        Assert.Equal(Enumerable.Range(0, Count).Select(i => $"/{i}"), all.Split('\n').Where(l => l.StartsWith('/')).Select(l => l.TrimEnd('\r')));
    }

    // What the ring lends (its receive buffers) is copied out by a connection that waits for the rest of a request: ten
    // thousand slow peers must not take the buffers of the others
    [RingsFact]
    public async Task Requests_that_come_byte_by_byte_are_read_whole_and_hold_no_buffer_of_the_ring()
    {
        await using Served server = await Start(context => context.Response.WriteAsync(context.Request.Path));
        Socket[] slow = await Task.WhenAll(Enumerable.Range(0, 200).Select(_ => server.Connect()));
        string request = "GET /slow HTTP/1.1\r\nHost: a\r\n\r\n";
        for (int i = 0; i < request.Length - 1; i++)
        {
            foreach (Socket client in slow)
                client.Send([(byte)request[i]]);
        }

        using Socket quick = await server.Connect();
        for (int i = 0; i < 100; i++)
        {
            await quick.Get("/quick");
            Assert.Equal("/quick", Encoding.ASCII.GetString((await quick.Answer()).Body));
        }

        long lent = 0;
        foreach (RingThread ring in server.Pool.CodeRings)
            lent += ring.ReceiveBuffers?.Bytes ?? 0;
        Assert.InRange(lent, 1, 4 << 20);
        await Task.WhenAll(slow.Select(async client =>
        {
            await client.Write("\n");
            Assert.Equal("/slow", Encoding.ASCII.GetString((await client.Answer()).Body));
            client.Dispose();
        }));
    }

    [RingsFact]
    public async Task A_slow_reader_gets_everything_and_the_server_holds_little_meanwhile()
    {
        byte[] body = Bytes(30_000_000);
        long written = 0;
        await using Served server = await Start(async context =>
        {
            context.Response.ContentLength = body.Length;
            for (int at = 0; at < body.Length; at += 50_000)
            {
                int length = Math.Min(50_000, body.Length - at);
                await context.Response.BodyWriter.WriteAsync(body.AsMemory(at, length));
                Interlocked.Add(ref written, length);
            }
        });
        using Socket client = await server.Connect();
        client.ReceiveBufferSize = 65536;
        await client.Get();
        Assert.InRange(await Settled(() => Interlocked.Read(ref written), "The answer does not begin"), 1, body.Length / 2); // it waits for its reader
        Same(body, (await client.Answer()).Body);
    }

    [RingsFact]
    public async Task A_connection_stops_receiving_while_the_application_lags()
    {
        var go = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        byte[] body = Bytes(30_000_000);
        await using Served server = await Start(async context =>
        {
            await go.Task;
            await context.Response.WriteAsync(Convert.ToHexString(await SHA256.HashDataAsync(context.Request.Body)));
        }, kestrel: k => k.Limits.MaxRequestBufferSize = 200_000, transport: t => t.MaxReadBufferSize = 200_000);
        using Socket client = await server.Connect();
        Task sending = Task.Run(async () =>
        {
            await client.Write($"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: {body.Length}\r\n\r\n");
            await client.Write(body);
        });
        Assert.InRange(await Settled(() => server.Connections is [var only] ? only.BytesReceived : 0, "The body does not begin to come"), 1, 1_000_000);
        go.SetResult();
        await sending.WaitAsync(Guard);
        Assert.Equal(Convert.ToHexString(SHA256.HashData(body)), Encoding.ASCII.GetString((await client.Answer()).Body));
    }

    // Small requests share a buffer, bodies fill several, and the last bytes of one are the first of the next: whatever the
    // sizes and wherever they are cut, each request gets its own bytes in their order
    [RingsFact]
    public async Task A_connection_goes_from_small_requests_to_bodies_and_back()
    {
        await using Served server = await Start(async context =>
        {
            var bytes = new MemoryStream();
            await context.Request.Body.CopyToAsync(bytes);
            context.Response.ContentLength = bytes.Length;
            await context.Response.Body.WriteAsync(bytes.GetBuffer().AsMemory(0, (int)bytes.Length));
        });
        int[] sizes = [0, 10, 0, 100, 0, 3000, 0, 16_384, 0, 0, 0, 0, 0, 700_000, 5, 5, 5, 5, 5, 40_000, 40_000, 0, 0, 0, 0, 65_536, 5_000_000, 1];
        await Task.WhenAll(Enumerable.Range(0, 8).Select(c => Task.Run(async () =>
        {
            using var http = new HttpClient(new SocketsHttpHandler { MaxConnectionsPerServer = 1 });
            for (int round = 0; round < 4; round++)
            {
                foreach (int size in sizes)
                {
                    byte[] body = Bytes(size, size + c);
                    using HttpResponseMessage answer = await http.PostAsync(server.Url, new ByteArrayContent(body));
                    Same(body, await answer.Content.ReadAsByteArrayAsync());
                }
            }
        }))).WaitAsync(Guard);
        Assert.Equal(8, server.Connections.Length); // each kept its connection
    }

    [RingsFact]
    public async Task A_connection_the_server_closes_ends_on_both_sides()
    {
        await using Served server = await Start(context =>
        {
            if (context.Request.Path == "/last")
                context.Response.Headers.Connection = "close";
            return context.Response.WriteAsync("ok");
        });
        for (int c = 0; c < 20; c++)
        {
            using Socket client = await server.Connect();
            for (int i = 0; i < 8; i++)
            {
                await client.Get();
                await client.Answer();
            }

            await client.Get("/last");
            await client.Rest(); // the server closes
        }

        await Task.WhenAll(server.Connections.Select(c => c.Ended)).WaitAsync(Guard);
    }

    [RingsFact]
    public async Task The_bytes_of_a_connection_are_counted_and_final_at_its_end()
    {
        await using Served server = await Start(context => context.Response.WriteAsync("hello"));
        using Socket client = await server.Connect();
        string request = "GET / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n";
        await client.Write(request);
        long received = (await client.Rest()).Length;
        IRingConnectionFeature connection = server.Connections.Single();
        await connection.Ended.WaitAsync(Guard);
        Assert.Equal(request.Length, connection.BytesReceived);
        Assert.Equal(received, connection.BytesSent);
    }

    [RingsFact]
    public async Task A_client_that_leaves_ends_its_request_and_its_connection()
    {
        var aborted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using Served server = await Start(async context =>
        {
            context.RequestAborted.Register(aborted.SetResult);
            started.SetResult();
            await aborted.Task;
        });
        Socket client = await server.Connect();
        await client.Get();
        await started.Task.WaitAsync(Guard);
        client.Dispose();
        await aborted.Task.WaitAsync(Guard);
        await server.Connections.Single().Ended.WaitAsync(Guard);
    }

    // Kestrel takes the end of what a client sends for its departure, on its own sockets as here
    [RingsFact]
    public async Task A_client_that_only_stops_sending_has_left_as_with_kestrel_s_sockets()
    {
        var aborted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using Served server = await Start(async context =>
        {
            context.RequestAborted.Register(aborted.SetResult);
            started.SetResult();
            await aborted.Task;
        });
        using Socket client = await server.Connect();
        await client.Get();
        await started.Task.WaitAsync(Guard);
        client.Shutdown(SocketShutdown.Send);
        await aborted.Task.WaitAsync(Guard);
        await server.Connections.Single().Ended.WaitAsync(Guard);
    }

    // It has left for the application, but it may well be reading its answer (nc -N, a proxy that passes the end of its client
    // on). What the kernel took reaches it, as with Kestrel's sockets: the connection closed with a reset, which dropped it
    [RingsFact]
    public async Task A_client_that_stops_sending_gets_the_answer_the_socket_took()
    {
        const int size = 300_000; // more than the client's kernel takes at once, less than the server's
        var body = new byte[size];
        new Random(7).NextBytes(body);
        await using Served server = await Start(async context =>
        {
            var left = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            context.RequestAborted.Register(left.SetResult);
            context.Response.ContentLength = size;
            await context.Response.Body.WriteAsync(body);
            await left.Task; // a request that is over would end in order by itself
        });
        using var client = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true, ReceiveBufferSize = 30_000 };
        await client.ConnectAsync(IPAddress.Loopback, server.At.Port);
        await client.Get();
        await Until(() => server.Connections.Length == 1 && server.Connections[0].BytesSent > size, "The answer is not sent");
        client.Shutdown(SocketShutdown.Send);
        await server.Connections.Single().Ended.WaitAsync(Guard); // the server closed its socket, the client has read nothing
        Assert.Equal(body, (await client.Answer()).Body);
        Assert.Empty(await client.Rest()); // and the end is no reset
    }

    // The peer of an answer cut short must see a reset: the end of the stream would look like the end of the answer
    [RingsTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_answer_cut_by_the_application_resets_the_connection(bool writing)
    {
        await using Served server = await Start(async context =>
        {
            context.Response.ContentLength = 100_000_000;
            if (writing)
            {
                Task write = context.Response.Body.WriteAsync(new byte[50_000_000]).AsTask(); // waits for a reader that reads nothing
                await Task.Delay(100);
                context.Abort();
                await write.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                return;
            }

            await context.Response.Body.WriteAsync(new byte[10]);
            await context.Response.Body.FlushAsync();
            await Task.Delay(50);
            context.Abort();
        });
        using Socket client = await server.Connect();
        await client.Get();
        await Task.Delay(300);
        var e = await Assert.ThrowsAsync<SocketException>(client.Rest);
        Assert.Equal(SocketError.ConnectionReset, e.SocketErrorCode);
        await server.Connections.Single().Ended.WaitAsync(Guard);
    }

    [RingsFact]
    public async Task A_write_whose_token_is_cancelled_ends_while_the_client_reads_nothing()
    {
        var ended = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using Served server = await Start(async context =>
        {
            using var patience = new CancellationTokenSource(200);
            try
            {
                while (true)
                    await context.Response.Body.WriteAsync(new byte[1_000_000], patience.Token);
            }
            catch (Exception e)
            {
                ended.SetResult(e);
            }
        });
        using Socket client = await server.Connect();
        await client.Get();
        Assert.IsAssignableFrom<OperationCanceledException>(await ended.Task.WaitAsync(Guard));
        await server.Connections.Single().Ended.WaitAsync(Guard); // Kestrel cuts a connection whose answer is incomplete
    }

    [RingsFact]
    public async Task A_connection_refused_by_kestrel_before_it_reads_ends()
    {
        await using Served server = await Start(context => context.Response.WriteAsync("ok"), kestrel: k => k.Limits.MaxConcurrentConnections = 1);
        using Socket first = await server.Connect();
        await first.Get();
        await first.Answer();
        using Socket second = await server.Connect();
        try
        {
            Assert.Empty(await second.Rest());
        }
        catch (SocketException e)
        {
            Assert.Equal(SocketError.ConnectionReset, e.SocketErrorCode);
        }
    }

    [RingsFact]
    public async Task The_server_stops_with_idle_connections_open_and_its_address_is_free_again()
    {
        Served server = await Start(context => context.Response.WriteAsync("ok"));
        var clients = new List<Socket>();
        for (int i = 0; i < 20; i++)
        {
            clients.Add(await server.Connect());
            if (i % 2 == 0)
            {
                await clients[i].Get();
                await clients[i].Answer();
            }
        }

        long start = Stopwatch.GetTimestamp();
        await server.StopAsync().WaitAsync(Guard);
        Assert.InRange(Stopwatch.GetElapsedTime(start).TotalSeconds, 0, 3);
        using (var again = new Socket(SocketType.Stream, ProtocolType.Tcp))
            again.Bind(server.At);
        Assert.All(server.Connections, c => Assert.True(c.Ended.IsCompleted));
        clients.ForEach(c => c.Dispose());
        await server.DisposeAsync();
    }

    // The application owns the pool: disposing it under a running server ends its connections, and hangs neither
    [RingsFact]
    public async Task A_pool_disposed_under_the_server_ends_its_connections()
    {
        for (int round = 0; round < 30; round++) // Kestrel's own abort, which says no reason, comes at the same time: it once took the reset away
        {
            Served server = await Start(context => context.Response.WriteAsync("ok"));
            using Socket client = await server.Connect();
            await client.Get();
            await client.Answer();
            await server.Pool.DisposeAsync().AsTask().WaitAsync(Guard);
            await server.Connections.Single().Ended.WaitAsync(Guard);
            await Assert.ThrowsAsync<SocketException>(async () => Assert.Empty(await client.Rest()));
            await server.DisposeAsync();
        }
    }

    // Those the kernel accepted while the pool stops find their ring closing, or closed: each ends once, whatever it met
    [RingsFact]
    public async Task A_pool_disposed_while_connections_arrive_ends_them_all()
    {
        for (int round = 0; round < 10; round++)
        {
            Served server = await Start(context => context.Response.WriteAsync("ok"));
            bool stop = false;
            Task[] arrivals = [.. Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
            {
                while (!Volatile.Read(ref stop))
                {
                    try
                    {
                        using Socket client = await server.Connect();
                        await client.Get();
                        await client.ReceiveAsync(new byte[1000]).WaitAsync(Guard);
                    }
                    catch (SocketException)
                    {
                        // refused, or reset
                    }
                }
            }))];
            await Until(() => server.Connections.Length > 20, "Nobody connects");
            await server.Pool.DisposeAsync().AsTask().WaitAsync(Guard);
            await Task.WhenAll(server.Connections.Select(c => c.Ended)).WaitAsync(Guard);
            Volatile.Write(ref stop, true);
            await Task.WhenAll(arrivals).WaitAsync(Guard);
            await server.DisposeAsync();
        }
    }

    // The ring runs the code of one connection after another's, without the clean-up the thread pool does in between: what
    // a request puts in its asynchronous context must not be found by the next
    [RingsFact]
    public async Task The_asynchronous_context_of_a_request_does_not_reach_another()
    {
        var local = new AsyncLocal<string?>();
        int leaks = 0;
        await using Served server = await Start(async context =>
        {
            if (local.Value is not null)
                Interlocked.Increment(ref leaks);
            local.Value = context.Request.Path;
            await context.Response.WriteAsync("ok");
            if (context.Request.Path == "/yields")
                await Task.Yield();
            if (local.Value != context.Request.Path)
                Interlocked.Increment(ref leaks);
        }, pool: new RingPool(new RingPoolOptions { Rings = 1 }));
        await Task.WhenAll(Enumerable.Range(0, 8).Select(async c =>
        {
            using Socket client = await server.Connect();
            for (int i = 0; i < 200; i++)
            {
                await client.Get((i + c) % 3 == 0 ? "/yields" : "/stays");
                await client.Answer();
            }
        })).WaitAsync(Guard);
        Assert.Equal(0, leaks);
    }

    internal static X509Certificate2 Certificate()
    {
        using ECDsa key = ECDsa.Create(ECCurve.NamedCurves.nistP384);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA384);
        using X509Certificate2 made = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        return X509CertificateLoader.LoadPkcs12(made.Export(X509ContentType.Pfx), null);
    }

    [RingsTheory]
    [InlineData(true, 2)]
    [InlineData(true, 1)]
    [InlineData(false, 2)]
    [InlineData(false, 1)]
    public async Task Both_protocols_carry_their_bodies_in_the_clear_and_over_tls(bool secured, int version)
    {
        using X509Certificate2 certificate = Certificate();
        await using Served server = await Start(async context =>
        {
            context.Response.Headers["version"] = context.Request.Protocol;
            var all = new MemoryStream(); // whole first: HttpClient reads no answer before its body has left
            await context.Request.Body.CopyToAsync(all);
            await context.Response.Body.WriteAsync(all.GetBuffer().AsMemory(0, (int)all.Length));
        }, listen: l =>
        {
            l.Protocols = secured ? HttpProtocols.Http1AndHttp2 : version == 2 ? HttpProtocols.Http2 : HttpProtocols.Http1;
            if (secured)
                l.UseHttps(certificate);
        });
        using var handler = new SocketsHttpHandler { SslOptions = new SslClientAuthenticationOptions { RemoteCertificateValidationCallback = (_, _, _, _) => true } };
        using var http = new HttpClient(handler);
        async Task Exchange(int length)
        {
            byte[] body = Bytes(length, length);
            using var request = new HttpRequestMessage(HttpMethod.Post, $"{(secured ? "https" : "http")}://{server.At}/")
            {
                Version = new Version(version, version == 1 ? 1 : 0),
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Content = new ByteArrayContent(body),
            };
            using HttpResponseMessage answer = await http.SendAsync(request);
            Same(body, await answer.Content.ReadAsByteArrayAsync());
            Assert.Equal(version == 2 ? "HTTP/2" : "HTTP/1.1", answer.Headers.GetValues("version").Single());
        }

        for (int i = 0; i < 20; i++)
            await Task.WhenAll(Enumerable.Range(0, 16).Select(k => Exchange(k % 8 == 7 ? 2_000_000 : k * 100))).WaitAsync(Guard);
    }

    // The server's own memory gives TLS 4 KiB at a time, and 256 records for this answer: each has its encryption, its flush and
    // its place in the socket. Kestrel asks for that memory before it says that TLS is there, and again afterwards
    // (RingConnection.MemoryPool): in another order, the records would be small again
    [RingsFact]
    public async Task A_large_answer_over_tls_fills_its_records()
    {
        byte[] body = Bytes(1 << 20, 3);
        using X509Certificate2 certificate = Certificate();
        await using Served server = await Start(async context =>
        {
            context.Response.ContentLength = body.Length;
            await context.Response.Body.WriteAsync(body);
        }, listen: l => l.UseHttps(certificate));
        using Socket client = await server.Connect();
        using var records = new Records(new NetworkStream(client));
        await using var tls = new SslStream(records, false, (_, _, _, _) => true);
        await tls.AuthenticateAsClientAsync("localhost").WaitAsync(Guard);
        await tls.WriteAsync("GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"u8.ToArray()).AsTask().WaitAsync(Guard);
        var got = new MemoryStream();
        await tls.CopyToAsync(got).WaitAsync(Guard);
        Same(body, got.GetBuffer().AsSpan((int)got.Length - body.Length, body.Length).ToArray());
        Assert.InRange(records.Count, 64, 64 + 16);
    }

    /// <summary>What a client of TLS receives, its records of data counted (their type is 23, and their length in bytes 3 and 4).</summary>
    private sealed class Records(Stream inner) : Stream
    {
        private readonly byte[] _header = new byte[5];
        private int _read, _left;
        public int Count;

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int length = await inner.ReadAsync(buffer, cancellationToken);
            for (int at = 0; at < length;)
            {
                if (_left > 0)
                {
                    int step = Math.Min(_left, length - at);
                    (at, _left) = (at + step, _left - step);
                    continue;
                }

                _header[_read++] = buffer.Span[at++];
                if (_read < _header.Length)
                    continue;
                _read = 0;
                _left = _header[3] << 8 | _header[4];
                if (_header[0] == 23)
                    Count++;
            }

            return length;
        }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) => inner.WriteAsync(buffer, cancellationToken);

        public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);

        public override bool CanRead => true;

        public override bool CanWrite => true;

        public override bool CanSeek => false;

        public override long Length => throw new NotSupportedException();

        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

        public override void Flush() => inner.Flush();

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    [RingsFact]
    public async Task An_address_in_use_is_told_as_kestrel_expects()
    {
        await using Served server = await Start(context => Task.CompletedTask);
        WebApplicationBuilder builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());
        builder.WebHost.UseRings(o => o.Pool = server.Pool);
        builder.WebHost.UseKestrelCore().ConfigureKestrel(k => k.Listen(server.At));
        await using WebApplication second = builder.Build();
        var e = await Assert.ThrowsAsync<IOException>(() => second.StartAsync());
        Assert.IsType<AddressInUseException>(e.InnerException);
    }

    // Kestrel stops what it had started when an address is refused, and gives that no time: a token cancelled already. The
    // listener that threw for it hid why the server did not start ("A task was canceled"), and Kestrel closed nothing more
    [RingsFact]
    public async Task A_server_whose_second_address_is_in_use_says_so()
    {
        using var other = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        other.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        other.Listen();
        WebApplicationBuilder builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());
        builder.WebHost.UseKestrelCore().UseRings().ConfigureKestrel(k =>
        {
            k.Listen(IPAddress.Loopback, 0);
            k.Listen((IPEndPoint)other.LocalEndPoint!);
        });
        WebApplication app = builder.Build();
        try
        {
            IOException e = await Assert.ThrowsAsync<IOException>(() => app.StartAsync().WaitAsync(Guard));
            Assert.IsType<AddressInUseException>(e.InnerException);
        }
        finally
        {
            await app.DisposeAsync().AsTask().WaitAsync(Guard); // what threw, and the program said nothing else
        }
    }

    [RingsTheory]
    [InlineData("127.0.0.1")]
    [InlineData("0.0.0.0")]
    [InlineData("::")]
    public async Task The_addresses_of_a_connection_are_its_socket_s(string listens)
    {
        if (listens == "::" && !Socket.OSSupportsIPv6)
            return;
        await using Served server = await Start(context =>
            context.Response.WriteAsync($"{context.Connection.LocalIpAddress}:{context.Connection.LocalPort} {context.Connection.RemoteIpAddress}:{context.Connection.RemotePort}"),
            address: IPAddress.Parse(listens));
        using Socket client = await server.Connect();
        await client.Get();
        string mapped = listens == "::" ? "::ffff:" : "";
        Assert.Equal($"{mapped}{client.RemoteEndPoint!.ToString()!.Replace("[::ffff:", "").Replace("]", "")} {mapped}{client.LocalEndPoint!.ToString()!.Replace("[::ffff:", "").Replace("]", "")}",
            Encoding.ASCII.GetString((await client.Answer()).Body));
    }

    // A program that the application starts meanwhile had it too, and kept the connection open for as long as it ran: its client learnt of the end 2.5 s late
    [RingsFact]
    public async Task The_socket_of_a_connection_is_not_inherited_by_a_program_that_is_started()
    {
        await using Served server = await Start(context =>
        {
            Socket socket = context.Features.Get<IConnectionSocketFeature>()!.Socket;
            string flags = File.ReadLines($"/proc/self/fdinfo/{socket.Handle}").First(l => l.StartsWith("flags:", StringComparison.Ordinal))[6..].Trim();
            return context.Response.WriteAsync((Convert.ToInt64(flags, 8) & Convert.ToInt64("02000000", 8)) != 0 ? "closed there" : "inherited"); // O_CLOEXEC
        });
        using Socket client = await server.Connect();
        await client.Get();
        Assert.Equal("closed there", Encoding.ASCII.GetString((await client.Answer()).Body));
    }

    // An application that uses the connection's socket itself makes it non-blocking: the kernel then ends a receive that
    // finds nothing instead of waiting, and a ring that asked again at once would do nothing else
    [RingsFact]
    public async Task A_connection_whose_socket_is_made_non_blocking_goes_on()
    {
        await using Served server = await Start(context =>
        {
            Socket socket = context.Features.Get<IConnectionSocketFeature>()!.Socket;
            socket.Blocking = false;
            return context.Response.WriteAsync($"{socket.NoDelay} {((IPEndPoint)socket.LocalEndPoint!).Port}");
        });
        using Socket client = await server.Connect();
        for (int i = 0; i < 5; i++)
        {
            await client.Get();
            Assert.Equal($"True {server.At.Port}", Encoding.ASCII.GetString((await client.Answer()).Body));
        }

        // It does not spin: counted in turns of its rings, and not in time of the process, which other tests spend too
        long Turns() => server.Pool.AllRings.Sum(r => Volatile.Read(ref r.Turns));
        long before = Turns();
        await Task.Delay(500);
        Assert.InRange(Turns() - before, 0, 1000);
        await client.Get();
        await client.Answer();
    }

    // Clients of every manner at once, some gone at any moment: who stays gets its own bytes, every connection ends, and the
    // process has as many descriptors as before
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Connections_cut_at_any_moment_leave_nothing_behind(bool onThreadPool)
    {
        await using Served server = await Start(async context =>
        {
            var bytes = new MemoryStream();
            await context.Request.Body.CopyToAsync(bytes);
            context.Response.ContentLength = bytes.Length;
            if (bytes.Length % 3 == 0)
                await Task.Yield();
            await context.Response.Body.WriteAsync(bytes.GetBuffer().AsMemory(0, (int)bytes.Length));
            if (bytes.Length % 41 == 0)
                context.Abort();
        }, transport: t => t.ResumeOnThreadPool = onThreadPool);
        long end = Stopwatch.GetTimestamp() + 4 * Stopwatch.Frequency;
        int whole = 0, cut = 0;
        await Task.WhenAll(Enumerable.Range(0, 24).Select(c => Task.Run(async () =>
        {
            var random = new Random(c);
            while (Stopwatch.GetTimestamp() < end)
            {
                using var http = new HttpClient();
                byte[] body = Bytes(random.Next(300_000), random.Next());
                using var patience = new CancellationTokenSource();
                bool cuts = random.Next(3) == 0;
                if (cuts)
                    patience.CancelAfter(TimeSpan.FromMicroseconds(random.Next(100, 3000)));
                try
                {
                    for (int i = 0; i < 3; i++)
                    {
                        using HttpResponseMessage answer = await http.PostAsync(server.Url, new ByteArrayContent(body), patience.Token);
                        Same(body, await answer.Content.ReadAsByteArrayAsync(patience.Token));
                        Interlocked.Increment(ref whole);
                    }
                }
                catch (Exception e) when (e is OperationCanceledException or HttpRequestException && (cuts || body.Length % 41 == 0))
                {
                    Interlocked.Increment(ref cut);
                }
            }
        }))).WaitAsync(Guard);
        Assert.True(whole > 100 && cut > 10, $"{whole} whole, {cut} cut");
        await Task.WhenAll(server.Connections.Select(c => c.Ended)).WaitAsync(Guard);
        await Until(() => server.Pool.CodeRings.Sum(r => r.StreamCount) == 1, "Connections stay on their ring"); // the listener's own
        Assert.DoesNotContain("Error", server.Log.ToString(), StringComparison.Ordinal);
    }
}
