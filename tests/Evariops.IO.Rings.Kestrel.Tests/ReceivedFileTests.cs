using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using static Evariops.IO.Rings.Kestrel.Tests.Served;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>Bodies of requests written into files from the memory they were received in.</summary>
public sealed class ReceivedFileTests : IDisposable
{
    private readonly string _directory = Directory.CreateDirectory(Path.Combine(AppContext.BaseDirectory, $"received-{Guid.NewGuid():n}")).FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private static Task<Exception?> Failure(Task of) => Record.ExceptionAsync(() => of);

    private string NewPath => Path.Combine(_directory, $"{Guid.NewGuid():n}.bin");

    // Each way a body comes (sized, in chunks, in frames, decrypted), into the system's cache and around it. An upload that is
    // resumed goes after what the file has: that stays
    [RingsTheory]
    [InlineData(true, "1.1", false)]
    [InlineData(true, "1.1", true)]
    [InlineData(true, "2.0", false)]
    [InlineData(true, "2.0", true)]
    [InlineData(false, "1.1", false)]
    [InlineData(false, "2.0", true)]
    public async Task A_body_arrives_whole_after_what_its_file_had(bool buffered, string version, bool tls)
    {
        const int Before = 8192;
        byte[] before = Wire.Bytes(Before, seed: 2);
        string path = "";
        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        await using Served server = await Start(async context =>
        {
            using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, buffered: buffered, pool: pool);
            long length = await context.Request.ReceiveFileAsync(file, Before);
            await context.Response.WriteAsync($"{length}");
        }, l =>
        {
            l.Protocols = version == "2.0" ? HttpProtocols.Http2 : HttpProtocols.Http1;
            if (tls)
                l.UseHttps(ServerTests.Certificate());
        }, pool: pool);
        using var http = new HttpClient(new SocketsHttpHandler { SslOptions = { RemoteCertificateValidationCallback = delegate { return true; } } })
        {
            BaseAddress = new Uri($"{(tls ? "https" : "http")}://localhost:{server.At.Port}"),
        };
        foreach (int size in new[] { 0, 1, 5_000, 65_536, 65_537, 1 << 20, (3 << 20) + 12_345 })
        {
            byte[] body = Wire.Bytes(size);
            foreach (bool sized in new[] { true, false })
            {
                path = NewPath;
                await File.WriteAllBytesAsync(path, before);
                using var request = new HttpRequestMessage(HttpMethod.Put, "/")
                {
                    Version = Version.Parse(version),
                    VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                    Content = sized ? new ByteArrayContent(body) : new StreamContent(new Unsized(body)),
                };
                using HttpResponseMessage answer = await http.SendAsync(request).WaitAsync(Guard);
                Assert.Equal($"{size}", await answer.Content.ReadAsStringAsync());
                byte[] kept = await File.ReadAllBytesAsync(path);
                Wire.Same(before, kept[..Before]);
                Wire.Same(body, kept[Before..]);
            }
        }
    }

    /// <summary>Bytes whose number is not said.</summary>
    private sealed class Unsized(byte[] bytes) : MemoryStream(bytes)
    {
        public override bool CanSeek => false;
    }

    // The start of a body is not the body: an application that took it for a success would keep a file cut short
    [RingsTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_client_that_leaves_in_the_middle_makes_it_fail(bool buffered)
    {
        var failure = new TaskCompletionSource<Exception?>();
        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        await using Served server = await Start(async context =>
        {
            using RingFile file = RingFile.Open(NewPath, FileMode.Create, FileAccess.ReadWrite, buffered: buffered, pool: pool);
            failure.SetResult(await Failure(context.Request.ReceiveFileAsync(file)));
        }, pool: pool);
        using (Socket client = await server.Connect())
        {
            await client.Write("PUT / HTTP/1.1\r\nHost: a\r\nContent-Length: 200000\r\n\r\n");
            await client.Write(Wire.Bytes(80_000));
            await Wire.Until(() => server.Connections is [{ BytesReceived: > 80_000 }], "The start of the body does not come");
        }

        Assert.IsAssignableFrom<IOException>(await failure.Task.WaitAsync(Guard)); // BadHttpRequestException, ConnectionResetException
    }

    // A disk that is full is an answer to give, on a connection that goes on
    [RingsFact]
    public async Task A_write_that_fails_says_so_and_the_connection_serves_the_next_request()
    {
        if (!File.Exists("/dev/full"))
            return;
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        string path = "/dev/full";
        await using Served server = await Start(async context =>
        {
            using RingFile file = RingFile.Open(path, FileMode.OpenOrCreate, FileAccess.Write, buffered: true, pool: pool);
            Exception? failure = await Failure(context.Request.ReceiveFileAsync(file));
            context.Response.StatusCode = failure is IOException ? StatusCodes.Status507InsufficientStorage : StatusCodes.Status200OK;
            await context.Response.WriteAsync(failure?.Message ?? "kept");
        }, pool: pool);
        using Socket client = await server.Connect();
        byte[] body = Wire.Bytes(300_000);
        foreach (string status in new[] { "507", "200" })
        {
            await client.Write($"PUT / HTTP/1.1\r\nHost: a\r\nContent-Length: {body.Length}\r\n\r\n");
            await client.Write(body);
            (string head, byte[] said) = await client.Answer();
            Assert.True(head.StartsWith($"HTTP/1.1 {status}", StringComparison.Ordinal), head + Encoding.ASCII.GetString(said));
            path = NewPath;
        }
    }

    [RingsFact]
    public async Task A_reception_that_is_cancelled_ends_while_the_client_sends_nothing()
    {
        using var patience = new CancellationTokenSource();
        var failure = new TaskCompletionSource<Exception?>();
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using Served server = await Start(async context =>
        {
            using RingFile file = RingFile.Open(NewPath, FileMode.Create, FileAccess.Write, buffered: true, pool: pool);
            Task received = context.Request.ReceiveFileAsync(file, cancellationToken: patience.Token);
            patience.CancelAfter(20);
            failure.SetResult(await Failure(received));
        }, pool: pool);
        using Socket client = await server.Connect();
        await client.Write("PUT / HTTP/1.1\r\nHost: a\r\nContent-Length: 200000\r\n\r\nstart");
        Assert.IsAssignableFrom<OperationCanceledException>(await failure.Task.WaitAsync(Guard));
    }

    // A write by piece received took 40 % more CPU at 1 MiB, and gave two thirds of the requests: each goes through a thread of
    // the kernel. One operation carries 1,024 pieces on Linux; a slow client's body can be in more
    [RingsTheory]
    [InlineData(1, 1)]
    [InlineData(100, 1)]
    [InlineData(1024, 1)]
    [InlineData(1025, 2)]
    [InlineData(3000, 3)]
    public async Task The_pieces_that_are_there_leave_together(int pieces, int writes)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        string path = NewPath;
        byte[] body = Wire.Bytes(pieces * 100);
        Piece first = new(body.AsMemory(0, 100).ToArray(), null), last = first;
        for (int i = 1; i < pieces; i++)
            last = new Piece(body.AsMemory(i * 100, 100).ToArray(), last);
        using (RingFile file = RingFile.Open(path, FileMode.Create, FileAccess.Write, buffered: true, pool: pool))
        {
            long before = pool.GetStatistics().Operations;
            Assert.Equal(body.Length, await RingFiles.Receive(PipeReader.Create(new ReadOnlySequence<byte>(first, 0, last, 100)), file, 0, default));
            await Wire.Until(() => pool.GetStatistics().Operations - before >= writes, "Fewer operations than pieces need"); // counted after their caller goes on
            Assert.Equal(writes, pool.GetStatistics().Operations - before);
        }

        Wire.Same(body, await File.ReadAllBytesAsync(path));
    }

    private sealed class Piece : ReadOnlySequenceSegment<byte>
    {
        public Piece(byte[] bytes, Piece? before)
        {
            Memory = bytes;
            if (before is null)
                return;
            RunningIndex = before.RunningIndex + before.Memory.Length;
            before.Next = this;
        }
    }
}
