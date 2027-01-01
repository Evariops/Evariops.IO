using System.IO.MemoryMappedFiles;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Security.Claims;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.FileProviders;
using Microsoft.Win32.SafeHandles;
using static Evariops.IO.Rings.Kestrel.Tests.Served;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>Files as responses: from the system's cache to the socket, or read into the memory that is sent.</summary>
public sealed class FileTests : IDisposable
{
    private readonly string _directory = Directory.CreateDirectory(Path.Combine(AppContext.BaseDirectory, $"files-{Guid.NewGuid():n}")).FullName;

    private string? _elsewhere;

    public void Dispose()
    {
        Directory.Delete(_directory, recursive: true);
        if (_elsewhere is not null)
            File.Delete(_elsewhere);
    }

    private string Make(byte[] content, string name = "file.bin")
    {
        string path = Path.Combine(_directory, name);
        using FileStream file = File.Create(path);
        file.Write(content);
        file.Flush(flushToDisk: true); // only what is on the disk can leave the cache (Forget)
        return path;
    }

    [DllImport("libc")]
    private static extern int posix_fadvise(int fd, long offset, long length, int advice);

    private static void Forget(string path)
    {
        using var file = File.OpenHandle(path);
        Assert.Equal(0, posix_fadvise((int)file.DangerousGetHandle(), 0, 0, 4 /* POSIX_FADV_DONTNEED */));
    }

    private static Task<Served> StartFiles(RequestDelegate serve, Action<ListenOptions>? listen = null, RingPool? pool = null, Action<WebApplicationBuilder>? services = null, Action<WebApplication>? pipeline = null, Action<RingKestrelOptions>? transport = null,
        Action<WebApplication>? before = null) =>
        Start(serve, listen, pool: pool, services: services, transport: transport, pipeline: app =>
        {
            before?.Invoke(app);
            app.UseRingFiles();
            pipeline?.Invoke(app);
        });

    private static long FromFiles(Served server) => server.Connections.Sum(c => RingsOf(c).Direct.FromFiles);

    private static async Task<(string Head, byte[] Body)> Ask(Served server, string path)
    {
        using Socket client = await server.Connect();
        await client.Get(path);
        return await client.Answer();
    }

    /// <summary>
    /// The same, until that many bytes of an answer, or more, leave from the system's cache. They may not, although the file was just written: the system takes its pages back when it is short of memory, or is busy with
    /// them, and a ring reads the file then. The answer is the same each time.
    /// </summary>
    private static async Task<string> AskFromCache(Served server, string path, byte[] content, long least)
    {
        for (long start = Environment.TickCount64; ;)
        {
            long before = FromFiles(server);
            (string head, byte[] body) = await Ask(server, path);
            Wire.Same(content, body);
            if (FromFiles(server) - before >= least)
                return head;
            Assert.True(Environment.TickCount64 - start < Guard.TotalMilliseconds, $"{least} bytes of the file never leave from the cache");
        }
    }

    // Each size on each side of a limit: a small read, a block, what is worth sending without a copy, a piece, several. And
    // a file system that says what it caches, then one that does not (tmpfs; that of a container's image is as mute)
    [RingsTheory]
    [InlineData(0, false)]
    [InlineData(1, false)]
    [InlineData(5_000, false)]
    [InlineData(65_536, false)]
    [InlineData(65_537, false)]
    [InlineData(1 << 20, false)]
    [InlineData((3 << 20) + 12_345, false)]
    [InlineData(0, true)]
    [InlineData(5_000, true)]
    [InlineData(65_536, true)]
    [InlineData((3 << 20) + 12_345, true)]
    public async Task A_file_arrives_whole_however_it_is_sent(int size, bool mute)
    {
        byte[] content = Wire.Bytes(size);
        string path = Make(content);
        if (mute && Directory.Exists("/dev/shm"))
        {
            string other = Path.Combine("/dev/shm", Path.GetFileName(_directory));
            File.Move(path, other);
            path = other;
            _elsewhere = other;
        }

        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile buffered = RingFile.Open(path, FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        using RingFile direct = RingFile.Open(path, FileMode.Open, FileAccess.Read, pool: pool);
        long offset = size / 3, count = size / 2;
        await using Served server = await StartFiles(async context =>
        {
            string asked = context.Request.Path.Value!;
            bool part = asked.Contains("part"), sized = !asked.Contains("chunks");
            if (sized)
                context.Response.ContentLength = part ? count : size;
            if (asked.Contains("path"))
                await context.Response.SendFileAsync(path, part ? offset : 0, part ? count : null);
            else
                await context.Response.SendFileAsync(asked.Contains("direct") ? direct : buffered, part ? offset : 0, part ? count : null);
        }, pool: pool);
        for (int cold = 0; cold < 2; cold++)
        {
            foreach (string how in new[] { "path", "buffered", "direct" })
            {
                foreach (string what in new[] { "", "-part", "-chunks", "-part-chunks" })
                {
                    if (cold == 1)
                        Forget(path);
                    (string head, byte[] body) = await Ask(server, $"/{how}{what}");
                    Assert.StartsWith("HTTP/1.1 200", head, StringComparison.Ordinal);
                    Wire.Same(what.Contains("part") ? content[(int)offset..(int)(offset + count)] : content, body);
                }
            }
        }

        if (size < 65_536)
            Assert.Equal(0, FromFiles(server));
        else
            await AskFromCache(server, "/path", content, 1);
    }

    // Asked for a file whose file system does not say what it caches, a ring read it each time, on a thread of the kernel:
    // every file of a container's image
    [RingsFact]
    public void What_was_read_lately_is_taken_as_cached_where_the_file_system_does_not_say()
    {
        string path = Path.Combine("/dev/shm", Path.GetFileName(_directory));
        if (!Directory.Exists("/dev/shm"))
            return;
        _elsewhere = path;
        const int Size = 1_000_000;
        byte[] content = Wire.Bytes(Size), read = new byte[1000];
        ulong identity = 0, same = 0;
        SafeFileHandle opened = null!;
        bool isHeld = false;
        for (int attempt = 0; !isHeld; attempt++) // two pieces that have the same place forget each other, in one file of three hundred, and those of other tests take some: another file has other places
        {
            Assert.True(attempt < 20, "What was read is never taken as cached");
            opened?.Dispose();
            File.Delete(path);
            File.WriteAllBytes(path, content);
            opened = File.OpenHandle(path);
            identity = 0;
            if (SystemCache.HeldFrom(opened, ref identity, 0, Size) != 0) // the file before had the same number
                continue;
            Assert.Equal(-1, SystemCache.Read(opened, ref identity, read, 0));
            for (int at = 0; at < Size; at += 65_536)
                SystemCache.WasRead(identity, at, Math.Min(65_536, Size - at), isLast: at + 65_536 >= Size);
            isHeld = SystemCache.HeldFrom(opened, ref identity, 0, Size) == Size;
        }

        using SafeFileHandle file = opened;
        using var again = File.OpenHandle(path);
        Assert.Equal(600_000, SystemCache.HeldFrom(again, ref same, 400_000, 600_000));
        Assert.Equal(identity, same); // the file, not who opened it
        Assert.Equal(1000, SystemCache.Read(again, ref same, read, 500_000));
        Wire.Same(content[500_000..501_000], read);
        Assert.Equal(1, SystemCache.Read(again, ref same, read, Size - 1));
        Assert.Equal(0, SystemCache.Read(again, ref same, read, Size)); // the end of the file

        string other = Make(content);
        using var known = File.OpenHandle(other); // the disk's says it itself, or is mute as well
        ulong its = 0;
        SystemCache.HeldFrom(known, ref its, 0, Size);
        Assert.NotEqual(identity, its);
    }

    // A file system of a server, or of a program (NFS, FUSE), does not say what it caches either. Read on a ring's thread, a
    // file of theirs would hold every connection of the ring until that server answers. /proc stands for them here
    [RingsFact]
    public void Nothing_is_taken_as_cached_where_a_read_may_wait_for_more_than_a_disk()
    {
        if (!OperatingSystem.IsLinux())
            return;
        using var file = File.OpenHandle("/proc/self/status");
        ulong identity = 0;
        Assert.Equal(0, SystemCache.HeldFrom(file, ref identity, 0, 100));
        Assert.Equal(SystemCache.Unknown, identity);
        SystemCache.WasRead(identity, 0, 100, isLast: true);
        Assert.Equal(0, SystemCache.HeldFrom(file, ref identity, 0, 100));
        Assert.Equal(-1, SystemCache.Read(file, ref identity, new byte[100], 0));
    }

    // The system reads ahead by 128 KiB: a disk that answers late then sent no faster than that much at a time
    [RingsFact]
    public async Task What_a_response_needs_next_is_asked_of_the_disk_before_and_no_more()
    {
        const int Size = 8 << 20, Count = 3 << 20;
        string path = Make(Wire.Bytes(Size));
        Forget(path);
        using var mapped = MemoryMappedFile.CreateFromFile(path, FileMode.Open, null, 0, MemoryMappedFileAccess.Read);
        using MemoryMappedViewAccessor view = mapped.CreateViewAccessor(0, Size, MemoryMappedFileAccess.Read);
        if (Cached(view, 0, Size) != 0)
            return; // a file system that forgets nothing

        using RingFileSource source = RingFileSource.TryOpen(path)!;
        source.ReadAhead(0, Count); // nothing was missing yet
        await Task.Delay(50);
        Assert.Equal(0, Cached(view, 0, Size));
        source.StartReadingAhead(65_536, Count);
        await Wire.Until(() => Cached(view, 65_536, RingFileSource.Ahead) == RingFileSource.Ahead, "Nothing was read ahead");
        for (int left = Count; left >= RingFileSource.Ahead; left -= 65_536)
            source.ReadAhead(65_536 + Count - left, left);
        await Wire.Until(() => Cached(view, 65_536, Count) == Count, "The end is asked for too late, or never"); // a MiB before it is needed
        Assert.Equal(0, Cached(view, 65_536 + Count, Size - Count - 65_536));
    }

    [DllImport("libc")]
    private static extern unsafe int mincore(nint address, nuint length, byte* pages);

    /// <summary>The bytes of a part of the file that are in memory. Any read would have the system bring more of them.</summary>
    private static unsafe int Cached(MemoryMappedViewAccessor view, int offset, int length)
    {
        var pages = new byte[length / Environment.SystemPageSize];
        fixed (byte* first = pages)
            Assert.Equal(0, mincore(view.SafeMemoryMappedViewHandle.DangerousGetHandle() + offset, (nuint)length, first));
        return pages.Count(page => (page & 1) != 0) * Environment.SystemPageSize;
    }

    // A response goes on after a file, and the next ones after it, in order, on a connection that asks for all of them at once
    [RingsFact]
    public async Task Files_and_what_is_written_around_them_leave_in_order()
    {
        byte[] content = Wire.Bytes(200_000);
        string path = Make(content);
        await using Served server = await StartFiles(async context =>
        {
            context.Response.ContentLength = 6 + 2 * content.Length + 5;
            await context.Response.WriteAsync("before");
            await context.Response.SendFileAsync(path);
            await context.Response.SendFileAsync(path, 0, 100_000);
            await context.Response.SendFileAsync(path, 100_000, 100_000);
            await context.Response.WriteAsync("after");
        });
        byte[] expected = [.. "before"u8, .. content, .. content, .. "after"u8];
        using Socket client = await server.Connect();
        await client.Write(string.Concat(Enumerable.Repeat("GET / HTTP/1.1\r\nHost: a\r\n\r\n", 20)));
        byte[]? head = null;
        for (int i = 0; i < 20; i++)
        {
            head ??= Encoding.ASCII.GetBytes($"HTTP/1.1 200 OK\r\nContent-Length: {expected.Length}\r\n");
            Assert.Equal(head, await client.Exactly(head.Length));
            for (string line = ""; !line.EndsWith("\r\n\r\n", StringComparison.Ordinal);)
                line += Encoding.ASCII.GetString(await client.Exactly(1));
            Wire.Same(expected, await client.Exactly(expected.Length));
        }

        Assert.True(FromFiles(server) > 0);
    }

    // The kernel's call that sends a file has no way to say "do not wait": the ring would wait for this client with all its others
    [RingsFact]
    public async Task A_client_that_does_not_read_its_file_holds_nobody()
    {
        byte[] content = Wire.Bytes(32 << 20);
        string path = Make(content);
        await using Served server = await StartFiles(context =>
        {
            if (context.Request.Path == "/quick")
                return context.Response.WriteAsync("quick");
            context.Response.ContentLength = content.Length;
            return context.Response.SendFileAsync(path);
        }, pool: new RingPool(new RingPoolOptions { Rings = 1 }));
        using Socket slow = await server.Connect(), quick = await server.Connect();
        await slow.Get();
        await Wire.Until(() => FromFiles(server) > 0, "Nothing left from the file");
        for (int i = 0; i < 100; i++)
        {
            await quick.Get("/quick");
            Assert.Equal("quick", Encoding.ASCII.GetString((await quick.Answer()).Body));
        }

        (_, byte[] body) = await slow.Answer();
        Wire.Same(content, body);
    }

    // What the application asks for while the connection's thread sends: the socket says for a moment that it does not wait,
    // and a receive of the ring meets that
    [RingsFact]
    public async Task Requests_are_received_while_files_are_sent()
    {
        byte[] content = Wire.Bytes(150_000), sent = Wire.Bytes(300_000, seed: 2);
        string path = Make(content);
        await using Served server = await StartFiles(async context =>
        {
            context.Response.ContentLength = 20 * content.Length + sent.Length;
            Task<byte[]> received = Task.Run(async () =>
            {
                var all = new MemoryStream();
                await context.Request.Body.CopyToAsync(all);
                return all.ToArray();
            });
            for (int i = 0; i < 20; i++)
                await context.Response.SendFileAsync(path);
            await context.Response.BodyWriter.WriteAsync(await received);
        }, transport: o => o.ResumeOnThreadPool = true);
        byte[] expected = [.. Enumerable.Repeat(content, 20).SelectMany(c => c), .. sent];
        await Task.WhenAll(Enumerable.Range(0, 8).Select(async _ =>
        {
            using Socket client = await server.Connect();
            for (int i = 0; i < 5; i++)
            {
                await client.Write($"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: {sent.Length}\r\n\r\n");
                Task<(string, byte[] Body)> answer = client.Answer();
                for (int at = 0; at < sent.Length; at += 10_000)
                {
                    await client.Write(sent.AsMemory(at, 10_000));
                    await Task.Yield();
                }

                Wire.Same(expected, (await answer).Body);
            }
        }));
    }

    // As the framework's own SendFileAsync: a peer that leaves is no error of the application, unless it gave a token of its own
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_peer_that_leaves_while_a_file_is_sent_is_no_error(bool ownToken)
    {
        string path = Make(Wire.Bytes(64 << 20)); // more than the sockets hold
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, pool: pool);
        var ended = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var own = new CancellationTokenSource();
        await using Served server = await StartFiles(async context =>
        {
            context.Response.ContentLength = file.Length;
            Exception? error = null;
            try
            {
                await context.Response.SendFileAsync(file, cancellationToken: ownToken ? own.Token : default);
            }
            catch (Exception e)
            {
                error = e;
            }

            ended.TrySetResult(error);
        }, pool: pool);
        using (Socket client = await server.Connect())
        {
            await client.Get("/");
            Assert.True(await client.ReceiveAsync(new byte[100]) > 0);
            if (ownToken)
                await own.CancelAsync();
            else
                client.LingerState = new LingerOption(true, 0); // gone at once, with bytes left to send
            if (ownToken)
                Assert.IsAssignableFrom<OperationCanceledException>(await ended.Task.WaitAsync(TimeSpan.FromSeconds(20)));
        }

        if (!ownToken)
            Assert.Null(await ended.Task.WaitAsync(TimeSpan.FromSeconds(20)));
    }

    // HttpContext.Request serves one thread at a time, and an application may read the body of its request while a file leaves, as
    // above. The files looked at the request's method there: one response in some thousands failed for one of the two
    [RingsFact]
    public async Task The_request_is_left_to_the_application_while_files_are_sent()
    {
        byte[] content = Wire.Bytes(150_000);
        string path = Make(content);
        await using Served server = await StartFiles(async context =>
        {
            context.Response.ContentLength = content.Length;
            await context.Response.SendFileAsync(path);
        }, before: app => app.Use(next => context => next(new WithoutRequest(context))));
        await AskFromCache(server, "/", content, content.Length);
        await AskFromCache(server, "/", content, content.Length);
    }

    /// <summary>The context of a request that another thread is using.</summary>
    private sealed class WithoutRequest(HttpContext of) : HttpContext
    {
        public override HttpRequest Request => throw new InvalidOperationException("The request is the application's");
        public override IFeatureCollection Features => of.Features;
        public override HttpResponse Response => of.Response;
        public override ConnectionInfo Connection => of.Connection;
        public override WebSocketManager WebSockets => of.WebSockets;
        public override ClaimsPrincipal User { get => of.User; set => of.User = value; }
        public override IDictionary<object, object?> Items { get => of.Items; set => of.Items = value; }
        public override IServiceProvider RequestServices { get => of.RequestServices; set => of.RequestServices = value; }
        public override CancellationToken RequestAborted { get => of.RequestAborted; set => of.RequestAborted = value; }
        public override string TraceIdentifier { get => of.TraceIdentifier; set => of.TraceIdentifier = value; }
        public override ISession Session { get => of.Session; set => of.Session = value; }
        public override void Abort() => of.Abort();
    }

    // Between the response and the socket there may be anything: its bytes are then read, as ever
    [RingsTheory]
    [InlineData("tls")]
    [InlineData("h2")]
    [InlineData("compressed")]
    [InlineData("connection middleware")]
    public async Task A_file_goes_through_what_changes_the_responses(string what)
    {
        byte[] content = Encoding.ASCII.GetBytes(string.Concat(Enumerable.Range(0, 100_000)));
        string path = Make(content, "file.txt");
        await using Served server = await StartFiles(context =>
        {
            context.Response.ContentLength = content.Length;
            context.Response.ContentType = "text/plain";
            return context.Response.SendFileAsync(path);
        }, l =>
        {
            l.Protocols = what == "h2" ? HttpProtocols.Http2 : HttpProtocols.Http1;
            if (what == "tls")
                l.UseHttps(ServerTests.Certificate());
            if (what == "connection middleware")
                l.UseConnectionLogging();
        }, services: b => b.Services.AddResponseCompression(o => o.EnableForHttps = true), pipeline: app =>
        {
            if (what == "compressed")
                app.UseResponseCompression();
        });
        using var handler = new SocketsHttpHandler
        {
            AutomaticDecompression = DecompressionMethods.GZip,
            SslOptions = new SslClientAuthenticationOptions { RemoteCertificateValidationCallback = (_, _, _, _) => true },
        };
        using var client = new HttpClient(handler) { Timeout = Guard };
        for (int i = 0; i < 5; i++)
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, new UriBuilder(server.Url) { Scheme = what == "tls" ? "https" : "http" }.Uri)
            {
                Version = what == "h2" ? HttpVersion.Version20 : HttpVersion.Version11,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            using HttpResponseMessage response = await client.SendAsync(request);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Wire.Same(content, await response.Content.ReadAsByteArrayAsync());
        }

        Assert.Equal(0, FromFiles(server));
    }

    // The framework's own middleware, with its validators and its ranges, sends through the same door
    [RingsFact]
    public async Task Static_files_are_sent_by_the_rings()
    {
        byte[] content = Wire.Bytes(500_000);
        Make(content);
        await using Served server = await StartFiles(context => throw new InvalidOperationException("Not found"),
            pipeline: app => app.UseStaticFiles(new StaticFileOptions { FileProvider = new PhysicalFileProvider(_directory) }));
        Assert.Contains("ETag", await AskFromCache(server, "/file.bin", content, content.Length), StringComparison.Ordinal);
        long before = FromFiles(server);
        using var client = new HttpClient();
        using var range = new HttpRequestMessage(HttpMethod.Get, new Uri(server.Url, "file.bin"));
        range.Headers.Range = new(100_001, 399_999);
        using HttpResponseMessage part = await client.SendAsync(range);
        Assert.Equal(HttpStatusCode.PartialContent, part.StatusCode);
        Wire.Same(content[100_001..400_000], await part.Content.ReadAsByteArrayAsync());
        using var head2 = new HttpRequestMessage(HttpMethod.Head, new Uri(server.Url, "file.bin"));
        using HttpResponseMessage nothing = await client.SendAsync(head2);
        Assert.Equal(content.Length, nothing.Content.Headers.ContentLength);
        Assert.InRange(FromFiles(server) - before, 0, 299_999); // the part that was asked for, and nothing for the headers alone
    }

    // The call returns once the bytes are the connection's, and not the client's: they keep the file open, and the last of
    // them closes it
    [RingsFact]
    public async Task A_file_closed_after_the_call_that_sends_it_arrives_whole()
    {
        byte[] content = Wire.Bytes(32 << 20); // more than the sockets hold: most of it is still in the file by then
        string path = Make(content);
        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        var disposed = new TaskCompletionSource();
        await using Served server = await StartFiles(async context =>
        {
            context.Response.ContentLength = content.Length;
            await context.Response.SendFileAsync(file);
            file.Dispose();
            File.Delete(path);
            disposed.SetResult();
        }, pool: pool, transport: o => o.MaxWriteBufferSize = null); // no flush waits: all of it is still to be sent
        using Socket client = await server.Connect();
        await client.Get();
        await disposed.Task.WaitAsync(Guard);
        Assert.Contains(path, OpenFiles(), StringComparison.Ordinal);
        Wire.Same(content, (await client.Answer()).Body);
        await Wire.Until(() => file.Handle.IsClosed && !OpenFiles().Contains(path), "The file is open still");

        static string OpenFiles() => string.Join('\n', Directory.GetFiles("/proc/self/fd").Select(f => new FileInfo(f).LinkTarget));
    }

    // The client was promised more than there is: it must see the end of the connection, and the server must not wait for the rest
    [RingsFact]
    public async Task A_file_cut_while_it_is_sent_ends_the_connection()
    {
        string path = Make(Wire.Bytes(32 << 20)); // as above
        var cut = new TaskCompletionSource();
        await using Served server = await StartFiles(async context =>
        {
            context.Response.ContentLength = 32 << 20;
            Task sent = context.Response.SendFileAsync(path);
            using (FileStream file = File.OpenWrite(path))
                file.SetLength(1000);
            cut.SetResult();
            await sent;
        });
        using Socket client = await server.Connect();
        await client.Get();
        await cut.Task.WaitAsync(Guard);
        int got = 0;
        var buffer = new byte[100_000];
        var told = await Assert.ThrowsAsync<SocketException>(async () => // an orderly end is that of a whole answer, for a client that does not count
        {
            for (int n; (n = await client.ReceiveAsync(buffer).WaitAsync(Guard)) > 0;)
                got += n;
        });
        Assert.Equal(SocketError.ConnectionReset, told.SocketErrorCode);
        Assert.True(got < 32 << 20, $"{got} bytes of a file that no longer has them");
        await Task.WhenAll(server.Connections.Select(c => c.Ended)).WaitAsync(Guard);
    }

    // What the framework says of a wrong call, it says still
    [RingsFact]
    public async Task A_file_that_cannot_be_sent_is_an_error_of_the_application()
    {
        string path = Make(Wire.Bytes(100_000));
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, buffered: true);
        await using Served server = await StartFiles(async context =>
        {
            await Assert.ThrowsAsync<FileNotFoundException>(() => context.Response.SendFileAsync(path + "x"));
            await Assert.ThrowsAsync<FileNotFoundException>(() => context.Response.SendFileAsync(_directory)); // it opens, and has a length
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => context.Response.SendFileAsync(path, 100_001, null));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => context.Response.SendFileAsync(path, 1, 100_000));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => context.Response.SendFileAsync(file, 100_001));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => context.Response.SendFileAsync(file, 0, -1));

            // More than the response is to have: refused by the server as the bytes are counted, and nothing of it is sent
            context.Response.ContentLength = 4;
            await Assert.ThrowsAsync<InvalidOperationException>(() => context.Response.SendFileAsync(file));
            await context.Response.WriteAsync("fine");
        });
        (_, byte[] body) = await Ask(server, "/");
        Assert.Equal("fine", Encoding.ASCII.GetString(body));
        Assert.Equal(0, FromFiles(server));
    }
}
