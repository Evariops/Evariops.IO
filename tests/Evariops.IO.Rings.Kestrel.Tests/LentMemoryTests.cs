using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using static Evariops.IO.Rings.Kestrel.Tests.Served;
using static Evariops.IO.Rings.Kestrel.Tests.Wire;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>The application's memory as responses: what leaves at once is sent from where it is, and is its own again once the write ends.</summary>
public sealed class LentMemoryTests
{
    private const int Lent = RingOutput.LeavesAtOnce; // from there on

    private static Task<Served> StartLending(RequestDelegate serve, Action<ListenOptions>? listen = null, Action<WebApplication>? before = null, Action<WebApplication>? after = null) =>
        Start(serve, listen, pipeline: app =>
        {
            before?.Invoke(app);
            app.UseRingFiles();
            after?.Invoke(app);
        });

    private static long FromMemory(Served server) => server.Connections.Sum(c => RingsOf(c).Direct.FromMemory);

    private static async Task<(string Head, byte[] Body)> Ask(Served server, string method = "GET")
    {
        using Socket client = await server.Connect();
        await client.Write($"{method} / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
        byte[] all = await client.Rest().WaitAsync(Guard);
        int end = all.AsSpan().IndexOf("\r\n\r\n"u8) + 4;
        return (Encoding.ASCII.GetString(all, 0, end), all[end..]);
    }

    // Each size on each side of the limit, alone and among small writes, which are copied: every byte arrives in its place
    [RingsTheory]
    [InlineData(new[] { Lent - 1 }, 0)]
    [InlineData(new[] { Lent }, Lent)]
    [InlineData(new[] { 20 << 20 }, 20 << 20)]
    [InlineData(new[] { 10, Lent, 3_000, 1 << 20, 1 << 20, 5 }, Lent + (2 << 20))]
    [InlineData(new[] { 10_000, 10_000, 150_000, 10_000 }, 150_000)]
    public async Task What_leaves_at_once_leaves_from_where_it_is(int[] pieces, int lent)
    {
        byte[] content = Bytes(pieces.Sum());
        await using Served server = await StartLending(async context =>
        {
            context.Response.ContentLength = content.Length;
            int at = 0;
            foreach (int piece in pieces)
            {
                await context.Response.Body.WriteAsync(content.AsMemory(at, piece));
                at += piece;
            }
        });
        Same(content, (await Ask(server)).Body);
        Assert.Equal(lent, FromMemory(server));
    }

    // The three other ways to write to a stream, and the framework's own results, which write to it
    [RingsTheory]
    [InlineData("array")]
    [InlineData("begin")]
    [InlineData("result")]
    public async Task However_it_is_written(string how)
    {
        byte[] content = Bytes(300_000);
        await using Served server = await StartLending(async context =>
        {
            context.Response.ContentLength = content.Length;
            Stream body = context.Response.Body;
            if (how == "array")
                await body.WriteAsync(content, 0, content.Length, CancellationToken.None);
            else if (how == "begin")
                await Task.Factory.FromAsync(body.BeginWrite, body.EndWrite, content, 0, content.Length, null);
            else
                await Results.Bytes(content, "image/png").ExecuteAsync(context);
        });
        Same(content, (await Ask(server)).Body);
        Assert.Equal(content.Length, FromMemory(server));
    }

    // What an application does with a buffer of its own: it fills it again as soon as the write ended. The client is slow to
    // read: the write that ended too soon would send it the bytes of the next one
    [RingsFact]
    public async Task The_memory_is_the_applications_again_once_the_write_ends()
    {
        const int Size = 700_000, Writes = 40;
        await using Served server = await StartLending(async context =>
        {
            context.Response.ContentLength = (long)Size * Writes;
            byte[] buffer = new byte[Size];
            for (int i = 1; i <= Writes; i++)
            {
                buffer.AsSpan().Fill((byte)i);
                await context.Response.Body.WriteAsync(buffer);
            }
        });
        await Task.WhenAll(Enumerable.Range(0, 4).Select(async _ =>
        {
            using Socket client = await server.Connect();
            client.ReceiveBufferSize = 64 * 1024;
            await client.Get();
            byte[] head = await client.Exactly(4);
            while (!head.AsSpan().EndsWith("\r\n\r\n"u8))
                head = [.. head, .. await client.Exactly(1)];
            for (int i = 1; i <= Writes; i++)
            {
                byte[] got = await client.Exactly(Size);
                Assert.Equal(-1, got.AsSpan().IndexOfAnyExcept((byte)i));
                if (i % 8 == 0)
                    await Task.Delay(5);
            }
        })).WaitAsync(Guard);
        Assert.Equal(4L * Size * Writes, FromMemory(server));
    }

    // The peer takes nothing, and the application gives the write up: it gets its memory back at once, and the client can never
    // read what is put there afterwards. It sees that the response is short
    [RingsTheory]
    [InlineData("token")]
    [InlineData("abort")]
    [InlineData("client")]
    [InlineData("pool")]
    public async Task A_write_given_up_gives_the_memory_back(string how)
    {
        const int Size = 32 << 20;
        var ended = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var writes = new TaskCompletionSource<HttpContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var token = new CancellationTokenSource();
        await using Served server = await StartLending(async context =>
        {
            context.Response.ContentLength = Size;
            byte[] buffer = new byte[Size];
            ValueTask write = context.Response.Body.WriteAsync(buffer, token.Token);
            writes.SetResult(context);
            Exception? thrown = null;
            try
            {
                await write;
            }
            catch (OperationCanceledException e)
            {
                thrown = e;
            }

            buffer.AsSpan().Fill(1);
            ended.SetResult(thrown);
        });
        using Socket client = await server.Connect();
        await client.Get();
        HttpContext context = await writes.Task.WaitAsync(Guard);
        await Until(() => server.Connections[0].BytesSent > 0, "The response did not begin");
        Assert.False(ended.Task.IsCompleted);
        if (how == "token")
            token.Cancel();
        else if (how == "abort")
            context.Abort();
        else if (how == "pool")
            await server.Pool.DisposeAsync().AsTask().WaitAsync(Guard);
        else
            client.Close(0);
        Exception? thrown = await ended.Task.WaitAsync(Guard);
        Assert.Equal(how == "token", thrown is not null);
        await server.Connections[0].Ended.WaitAsync(Guard);
        Assert.InRange(server.Connections[0].BytesSent, 1, Size - 1);
        if (how == "client")
            return;
        long got = 0;
        byte[] into = new byte[1 << 20];
        try
        {
            for (int count; (count = await client.ReceiveAsync(into).WaitAsync(Guard)) > 0; got += count)
                Assert.DoesNotContain((byte)1, into.AsSpan(got == 0 ? 512 : 0, Math.Max(0, count - (got == 0 ? 512 : 0))).ToArray());
        }
        catch (SocketException)
        {
            // Reset: how a client knows that it did not get the whole of it
        }

        Assert.InRange(got, 0, Size - 1);
    }

    // The connection ends at any moment of a write, by the server or by its client. The server counts what is written after
    // that, and sends nothing: the write ends all the same, and says nothing but that it was given up
    [RingsTheory]
    [InlineData("token")]
    [InlineData("abort")]
    [InlineData("client")]
    public async Task A_connection_that_ends_at_any_moment_ends_the_write(string how)
    {
        const int Piece = 150_000, Pieces = 10, Clients = 8, Each = 100;
        var thrown = new System.Collections.Concurrent.ConcurrentQueue<Exception>();
        int begun = 0, ended = 0;
        await using Served server = await StartLending(async context =>
        {
            Interlocked.Increment(ref begun);
            using var token = new CancellationTokenSource();
            context.Response.ContentLength = Piece * Pieces;
            byte[] buffer = new byte[Piece];
            Task ends = Task.Run(() =>
            {
                Thread.SpinWait(Random.Shared.Next(3_000));
                if (how == "token")
                    token.Cancel();
                else if (how == "abort")
                    context.Abort();
            });
            try
            {
                for (int i = 0; i < Pieces; i++)
                    await context.Response.Body.WriteAsync(buffer, token.Token);
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception e)
            {
                thrown.Enqueue(e);
            }

            await ends;
            Interlocked.Increment(ref ended);
        });
        await Task.WhenAll(Enumerable.Range(0, Clients).Select(async _ =>
        {
            byte[] into = new byte[Piece];
            for (int i = 0; i < Each; i++)
            {
                using Socket client = await server.Connect();
                await client.Write("GET / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
                try
                {
                    while (await client.ReceiveAsync(into) > 0 && how != "client")
                    {
                    }
                }
                catch (SocketException)
                {
                }

                if (how == "client")
                    client.Close(0);
            }
        })).WaitAsync(Guard);
        await Until(() => Volatile.Read(ref ended) == Volatile.Read(ref begun), "A write never ended");
        Assert.InRange(begun, Clients * Each / 2, Clients * Each);
        Assert.Empty(thrown);
    }

    // The bytes that go through something else first, or nowhere, are copied as the server does
    [RingsTheory]
    [InlineData("chunks")]
    [InlineData("tls")]
    [InlineData("h2")]
    [InlineData("head")]
    [InlineData("replaced before")]
    [InlineData("replaced after")]
    public async Task What_does_not_go_straight_to_the_socket_is_copied(string what)
    {
        byte[] content = Bytes(200_000);
        bool startedMeanwhile = false;
        Action<WebApplication> replace = app => app.Use(async (context, next) =>
        {
            Stream real = context.Response.Body;
            using var kept = new MemoryStream();
            context.Response.Body = kept;
            await next(context);
            startedMeanwhile = context.Response.HasStarted; // the application may still set headers, as long as nothing left
            context.Response.Body = real;
            context.Response.Headers.ETag = "\"kept\"";
            kept.Position = 0;
            byte[] piece = new byte[1000];
            for (int count; (count = kept.Read(piece)) > 0;)
                await real.WriteAsync(piece.AsMemory(0, count));
        });
        await using Served server = await StartLending(async context =>
        {
            if (what != "chunks")
                context.Response.ContentLength = content.Length;
            await context.Response.Body.WriteAsync(content);
        }, listen: l =>
        {
            l.Protocols = what == "h2" ? HttpProtocols.Http2 : HttpProtocols.Http1;
            if (what == "tls")
                l.UseHttps(ServerTests.Certificate());
        }, before: what == "replaced before" ? replace : null, after: what == "replaced after" ? replace : null);
        using var http = new HttpClient(new SocketsHttpHandler
        {
            SslOptions = new SslClientAuthenticationOptions { RemoteCertificateValidationCallback = (_, _, _, _) => true },
        });
        for (int i = 0; i < 3; i++)
        {
            using var request = new HttpRequestMessage(what == "head" ? HttpMethod.Head : HttpMethod.Get, $"{(what == "tls" ? "https" : "http")}://{server.At}/")
            {
                Version = what == "h2" ? HttpVersion.Version20 : HttpVersion.Version11,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            using HttpResponseMessage answer = await http.SendAsync(request).WaitAsync(Guard);
            Same(what == "head" ? [] : content, await answer.Content.ReadAsByteArrayAsync().WaitAsync(Guard));
            Assert.Equal(what.StartsWith("replaced", StringComparison.Ordinal), answer.Headers.ETag is not null);
        }

        Assert.False(startedMeanwhile);
        Assert.Equal(0, FromMemory(server));
    }

    // Two writes at once are the application's mistake, which Kestrel forgives: the second is copied behind the first
    [RingsFact]
    public async Task Writes_that_are_not_awaited_keep_their_order()
    {
        byte[] content = Bytes(3 << 20);
        await using Served server = await StartLending(async context =>
        {
            context.Response.ContentLength = content.Length;
            await Task.WhenAll(Enumerable.Range(0, 3).Select(i => context.Response.Body.WriteAsync(content.AsMemory(i << 20, 1 << 20)).AsTask()));
        });
        for (int i = 0; i < 20; i++)
            Same(content, (await Ask(server)).Body);
    }

    // More than was announced: the server refuses it in its own words, at once, while the application can still answer something
    // else. Past the first piece, nothing of what is too much leaves, and its memory is not held
    [RingsTheory]
    [InlineData(250_000)]
    [InlineData(150_000, 150_000)]
    public async Task More_than_the_length_announced_is_refused(params int[] pieces)
    {
        Exception? thrown = null;
        bool hasStarted = true;
        await using Served server = await StartLending(async context =>
        {
            context.Response.ContentLength = 200_000;
            foreach (int piece in pieces)
                thrown = await Record.ExceptionAsync(() => context.Response.Body.WriteAsync(new byte[piece]).AsTask()).WaitAsync(Guard);
            hasStarted = context.Response.HasStarted;
            await context.Response.Body.WriteAsync(new byte[pieces.Length == 1 ? 200_000 : 50_000]);
        });
        (_, byte[] body) = await Ask(server);
        Assert.Contains("Content-Length mismatch", Assert.IsType<InvalidOperationException>(thrown).Message, StringComparison.Ordinal);
        Assert.Equal(pieces.Length > 1, hasStarted);
        Same(new byte[200_000], body);
    }
}
