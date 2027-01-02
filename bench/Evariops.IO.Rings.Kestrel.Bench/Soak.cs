using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.IO.Pipelines;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Evariops.IO.Rings;
using Evariops.IO.Rings.Kestrel;
using Microsoft.AspNetCore.Server.Kestrel.Core;

/// <summary>
/// Endurance with verification, of Kestrel on the rings: <c>soak [--seconds 60] [--seed N] [--on rings|rings-pool|sockets] [--dir D]</c>. Clients of all kinds at once, over HTTP/1.1, HTTP/2 and TLS,
/// from .NET's sockets and from the rings: bodies that come back, answers whole or in pieces, files and parts of files that leave the cache now and then, code that yields, blocks or sleeps. One request
/// in twelve is given up on its way, and others only reset, close halfway, or read a part of what they asked for. Every byte of what was not given up is checked. It fails, with the seed to replay, on a wrong
/// byte, a request that fails, one that lasts more than a minute, a server that does not stop, or descriptors that stay open.
/// </summary>
internal static class Soak
{
    private const int Flows = 48, RudeOnes = 12;
    private static readonly TimeSpan s_tooLong = TimeSpan.FromSeconds(60);
    private static readonly string[] s_code = ["", "", "", "", "sleep", "block", "yield", "delay", "nocontext", "lock"];

    private static readonly ConcurrentDictionary<string, int> s_failures = new();
    private static long s_right, s_givenUp, s_rude, s_longest;
    private static volatile bool s_over;

    private sealed record Target(HttpClient Http, Version Version, string Url);

    private sealed record Served(string Path, byte[] Bytes);

    public static async Task<int> RunAsync(string[] args, X509Certificate2 certificate)
    {
        string Option(string name, string otherwise) => Array.IndexOf(args, name) is >= 0 and var at && at + 1 < args.Length ? args[at + 1] : otherwise;
        double seconds = double.Parse(Option("--seconds", "60"), CultureInfo.InvariantCulture);
        int seed = int.Parse(Option("--seed", Environment.TickCount.ToString(CultureInfo.InvariantCulture)), CultureInfo.InvariantCulture);
        string on = Option("--on", "rings"), folder = Directory.CreateDirectory(Path.Combine(Option("--dir", Path.GetTempPath()), $"soak-{Environment.ProcessId}")).FullName;
        Console.WriteLine($"soak | {seconds:F0} s on {on} | seed {seed} (replay: soak --seed {seed} --on {on})");
        Served[] files = [.. Enumerable.Range(0, 8).Select(i => new Served(Path.Combine(folder, $"{i}.bin"), Bytes(i, 1 + i * 300_007)))];
        foreach (Served file in files)
            File.WriteAllBytes(file.Path, file.Bytes);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4 });
        try
        {
            await using WebApplication app = await Serve(on, pool, files, certificate);
            int[] ports = [.. app.Urls.Select(static u => new Uri(u).Port)];
            Target[] targets =
            [
                To(ports[0], rings: false, HttpVersion.Version11), To(ports[0], on != "sockets", HttpVersion.Version11), To(ports[1], rings: false, HttpVersion.Version20),
                To(ports[1], on != "sockets", HttpVersion.Version20), To(ports[2], rings: false, HttpVersion.Version11, secured: true), To(ports[2], on != "sockets", HttpVersion.Version20, secured: true),
            ];
            int descriptors = Descriptors();
            Task flows = Task.WhenAll([
                .. Enumerable.Range(0, Flows).Select(i => Task.Run(() => Ask(new Random(seed + i), targets, files))),
                .. Enumerable.Range(0, RudeOnes).Select(i => Task.Run(() => BeRude(new Random(seed + 1000 + i), ports[0]))),
                Task.Run(() => Forget(files))]);
            await Task.WhenAny(flows, Task.Delay(TimeSpan.FromSeconds(seconds)));
            s_over = true;
            if (await Task.WhenAny(flows, Task.Delay(s_tooLong + TimeSpan.FromSeconds(10))) != flows)
                Failed("a request that nothing ends");
            foreach (Target target in targets)
                target.Http.Dispose();
            for (int i = 0; i < 100 && Descriptors() > descriptors + 100; i++) // the runtime keeps some of its own
                await Task.Delay(100);
            if (Descriptors() > descriptors + 100)
                Failed($"{Descriptors()} descriptors are open, and {descriptors} were before");
            using var hurry = new CancellationTokenSource(TimeSpan.FromSeconds(5)); // until then it waits for clients that may be gone without a word, as on Kestrel's sockets
            Task stopping = app.StopAsync(hurry.Token);
            if (await Task.WhenAny(stopping, Task.Delay(TimeSpan.FromSeconds(30))) != stopping)
                Failed("a server that does not stop");
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }

        Console.WriteLine($"{s_right:N0} answers right, {s_givenUp:N0} given up, {s_rude:N0} rude clients; the longest took {Stopwatch.GetElapsedTime(0, s_longest).TotalMilliseconds:N0} ms");
        foreach ((string what, int times) in s_failures.OrderByDescending(static f => f.Value).Take(20))
            Console.WriteLine($"FAILED {times} times: {what}");
        return s_failures.IsEmpty && s_right > 0 ? 0 : 1;
    }

    private static void Failed(string what) => s_failures.AddOrUpdate(what, 1, static (_, times) => times + 1);

    private static byte[] Bytes(int seed, int length)
    {
        var bytes = new byte[length];
        new Random(seed).NextBytes(bytes);
        return bytes;
    }

    private static int Descriptors() => Directory.GetFiles("/proc/self/fd").Length;

    // ---- The server -------------------------------------------------------------------------------------------

    private static async Task<WebApplication> Serve(string on, RingPool pool, Served[] files, X509Certificate2 certificate)
    {
        WebApplicationBuilder builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseKestrelHttpsConfiguration();
        if (on != "sockets")
        {
            builder.WebHost.UseRings(o =>
            {
                o.Pool = pool;
                o.ResumeOnThreadPool = on == "rings-pool";
            });
        }

        builder.WebHost.ConfigureKestrel(k =>
        {
            k.Limits.MaxRequestBodySize = null;
            k.Listen(IPAddress.Loopback, 0, static l => l.Protocols = HttpProtocols.Http1);
            k.Listen(IPAddress.Loopback, 0, static l => l.Protocols = HttpProtocols.Http2);
            k.Listen(IPAddress.Loopback, 0, l => l.UseHttps(certificate));
        });
        WebApplication app = builder.Build();
        if (on != "sockets")
            app.UseRingFiles();
        app.Use(async (context, next) =>
        {
            await Code(context.Request.Query["code"]!, files);
            await next(context);
        });
        app.MapPost("/echo", static context => context.Request.Body.CopyToAsync(context.Response.Body));
        app.MapPost("/pipe", static async context =>
        {
            for (bool over = false; !over;)
            {
                ReadResult read = await context.Request.BodyReader.ReadAsync();
                foreach (ReadOnlyMemory<byte> piece in read.Buffer)
                    context.Response.BodyWriter.Write(piece.Span);
                context.Request.BodyReader.AdvanceTo(read.Buffer.End);
                over = read.IsCompleted;
                await context.Response.BodyWriter.FlushAsync();
            }
        });
        app.MapGet("/bytes", static (int seed, int length) => Results.Bytes(Bytes(seed, length)));
        app.MapGet("/pieces", static async (HttpContext context, int seed, int length) =>
        {
            byte[] bytes = Bytes(seed, length);
            var random = new Random(seed);
            for (int at = 0, piece; at < length; at += piece)
            {
                piece = Math.Min(length - at, random.Next(1, 9000));
                await context.Response.Body.WriteAsync(bytes.AsMemory(at, piece));
                await context.Response.Body.FlushAsync();
            }
        });
        app.MapGet("/file/{i:int}", (int i) => Results.File(files[i].Path, enableRangeProcessing: true));
        await app.StartAsync();
        return app;
    }

    /// <summary>What an application's code may do before it answers, good or bad.</summary>
    private static async ValueTask Code(string what, object gate)
    {
        switch (what)
        {
            case "sleep":
                Thread.Sleep(2);
                break;
            case "block":
                Task.Delay(2).Wait();
                break;
            case "yield":
                await Task.Yield();
                break;
            case "delay":
                await Task.Delay(1);
                break;
            case "nocontext":
                await Task.Delay(1).ConfigureAwait(false);
                break;
            case "lock":
                lock (gate)
                    Thread.SpinWait(2000);
                break;
        }
    }

    // ---- The clients ------------------------------------------------------------------------------------------

    private static Target To(int port, bool rings, Version version, bool secured = false)
    {
        static void Set(SocketsHttpHandler handler)
        {
            handler.SslOptions = new SslClientAuthenticationOptions { RemoteCertificateValidationCallback = static (_, _, _, _) => true };
            handler.PooledConnectionLifetime = TimeSpan.FromSeconds(3); // new ones all the time
        }

        HttpMessageHandler handler;
        if (rings)
        {
            handler = new RingHttpHandler(Set);
        }
        else
        {
            var sockets = new SocketsHttpHandler();
            Set(sockets);
            handler = sockets;
        }

        return new Target(new HttpClient(handler) { Timeout = s_tooLong }, version, $"{(secured ? "https" : "http")}://127.0.0.1:{port}");
    }

    private static async Task Ask(Random random, Target[] targets, Served[] files)
    {
        while (!s_over)
        {
            Target target = targets[random.Next(targets.Length)];
            bool givesUp = random.Next(12) == 0;
            (HttpRequestMessage request, byte[] expected, string what) = Request(random, target, files);
            long start = Stopwatch.GetTimestamp();
            using var enough = new CancellationTokenSource();
            if (givesUp)
                enough.CancelAfter(random.Next(0, 8));
            try
            {
                using HttpResponseMessage answer = await target.Http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, enough.Token);
                byte[] bytes = await answer.EnsureSuccessStatusCode().Content.ReadAsByteArrayAsync(enough.Token);
                if (bytes.AsSpan().SequenceEqual(expected))
                    Interlocked.Increment(ref s_right);
                else
                    Failed($"{what}: {bytes.Length:N0} bytes for {expected.Length:N0}, wrong from {bytes.AsSpan().CommonPrefixLength(expected):N0} on");
            }
            catch (Exception e) when (e is OperationCanceledException or HttpRequestException or IOException)
            {
                if (givesUp)
                    Interlocked.Increment(ref s_givenUp);
                else
                    Failed($"{what}: {e.Message} {e.InnerException?.Message}");
            }

            long took = Stopwatch.GetTimestamp() - start;
            for (long seen = Volatile.Read(ref s_longest); took > seen;)
                seen = Interlocked.CompareExchange(ref s_longest, took, seen);
        }
    }

    private static (HttpRequestMessage Request, byte[] Expected, string What) Request(Random random, Target target, Served[] files)
    {
        int seed = random.Next(), length = random.Next(4) switch { 0 => random.Next(1, 200), 1 => random.Next(1, 20_000), 2 => random.Next(100_000, 200_000), _ => random.Next(1, 1_500_000) };
        string code = s_code[random.Next(s_code.Length)], path;
        byte[]? body = null, expected;
        RangeHeaderValue? part = null;
        int kind = random.Next(5);
        switch (kind)
        {
            case 0 or 1:
                // These clients read the answer once they have sent the whole body, and the server reads on as it has answered: what neither reads must fit in between, or both wait for good. HTTP/2 has a window for each stream;
                // of HTTP/1.1 the server keeps 1 MiB. The sockets hold the rest, and little of it where packets are lost: bodies of 1.8 MB never ended there, on .NET's sockets either
                body = expected = Bytes(seed, length % (target.Version == HttpVersion.Version20 ? 15_000 : 1_000_000));
                path = kind == 0 ? "/echo?" : "/pipe?";
                break;
            case 2:
                expected = Bytes(seed, length);
                path = $"/bytes?seed={seed}&length={length}&";
                break;
            case 3:
                expected = Bytes(seed, length % 60_000);
                path = $"/pieces?seed={seed}&length={length % 60_000}&";
                break;
            default:
                int which = random.Next(files.Length);
                expected = files[which].Bytes;
                path = $"/file/{which}?";
                if (expected.Length > 10 && random.Next(2) == 0)
                {
                    int from = random.Next(expected.Length - 1), to = random.Next(from, expected.Length);
                    part = new RangeHeaderValue(from, to);
                    expected = expected[from..(to + 1)];
                }

                break;
        }

        var request = new HttpRequestMessage(body is null ? HttpMethod.Get : HttpMethod.Post, $"{target.Url}{path}code={code}")
        {
            Version = target.Version,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = body is null ? null : new ByteArrayContent(body),
        };
        request.Headers.Range = part;
        return (request, expected, $"{request.Method} {path.Split('?')[0]} after \"{code}\", HTTP/{target.Version} of {target.Url}");
    }

    /// <summary>Those that reset, close halfway, say half of a request, or read a part of what they asked for.</summary>
    private static async Task BeRude(Random random, int port)
    {
        var buffer = new byte[65_536];
        while (!s_over)
        {
            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            string says = random.Next(4) switch
            {
                0 => "GET /bytes?seed=1&length=1400000&code= HTTP/1.1\r\nHost: x\r\n\r\n",
                1 => $"POST /echo?code= HTTP/1.1\r\nHost: x\r\nContent-Length: 500000\r\n\r\n{new string('a', random.Next(60_000))}",
                2 => "GET /file/7?code= HTTP/1.1\r\nHost: x\r\n\r\n",
                _ => "GET /by",
            };
            try
            {
                await client.ConnectAsync(IPAddress.Loopback, port);
                await client.SendAsync(Encoding.ASCII.GetBytes(says));
                if (random.Next(2) == 0 && says.Length > 10)
                    await client.ReceiveAsync(buffer);
                await Task.Delay(random.Next(5));
                if (random.Next(2) == 0)
                    client.LingerState = new LingerOption(true, 0);
                else if (random.Next(2) == 0)
                    client.Shutdown(SocketShutdown.Send);
                Interlocked.Increment(ref s_rude);
            }
            catch (SocketException)
            {
                // As rude as it is
            }
        }
    }

    [DllImport("libc")]
    private static extern int posix_fadvise(int fd, long offset, long length, int advice);

    /// <summary>The files leave the system's cache now and then: a ring reads them then.</summary>
    private static async Task Forget(Served[] files)
    {
        while (!s_over)
        {
            foreach (Served served in files)
            {
                using var file = File.OpenHandle(served.Path);
                _ = posix_fadvise((int)file.DangerousGetHandle(), 0, 0, 4 /* POSIX_FADV_DONTNEED */);
            }

            await Task.Delay(50);
        }
    }
}
