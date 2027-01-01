using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using System.Text.Json.Serialization;
using Evariops.IO.Rings;
using Evariops.IO.Rings.Kestrel;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.AspNetCore.SignalR;

// The server that compare.py measures: <transport> <port>, HTTP/1.1 on that port, HTTP/2 in the clear on the next one and
// TLS on the one after. Transports: sockets, Kestrel's own with their defaults; inline, the same as tuned as they can be for
// short requests (with the environment compare.py sets); rings, and rings-pool, which resumes on the thread pool; rings-nospin,
// rings whose thread pool does not spin as it waits (the environment compare.py sets); rings-max, rings that look for work
// before they sleep (RingPoolOptions.MaxPerformance); ring-calls, Kestrel's sockets, and the
// rings for the calls to another server only.
// `soak` measures nothing: it checks every byte of what clients of all kinds get (Soak.cs).
if (args is ["soak", ..])
{
    using X509Certificate2 its = Certificate();
    return await Soak.RunAsync(args[1..], its);
}

string transport = args[0];
int port = int.Parse(args[1], CultureInfo.InvariantCulture);

WebApplicationBuilder builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());
builder.WebHost.UseKestrelCore().UseKestrelHttpsConfiguration();
switch (transport)
{
    case "sockets" or "ring-calls":
        builder.WebHost.UseSockets();
        break;
    case "inline":
        builder.WebHost.UseSockets(s =>
        {
            s.UnsafePreferInlineScheduling = true;
            s.IOQueueCount = Environment.ProcessorCount;
        });
        break;
    case "rings" or "rings-pool" or "rings-nospin" or "rings-max" or "rings-unsent":
        builder.WebHost.UseRings(r =>
        {
            r.Pool = new RingPool(new RingPoolOptions { Rings = Environment.ProcessorCount, MaxPerformance = transport == "rings-max" });
            r.ResumeOnThreadPool = transport == "rings-pool";
            if (transport == "rings-unsent")
                r.MaxUnsentSize = 128 * 1024;
        });
        break;
    default:
        Console.Error.WriteLine("sockets, inline, rings, rings-pool, rings-nospin, rings-max, rings-unsent or ring-calls");
        return 1;
}

using X509Certificate2 certificate = Certificate();
builder.WebHost.ConfigureKestrel(k =>
{
    k.Limits.MaxRequestBodySize = null;
    k.Listen(IPAddress.Loopback, port, l => l.Protocols = HttpProtocols.Http1);
    k.Listen(IPAddress.Loopback, port + 1, l => l.Protocols = HttpProtocols.Http2);
    k.Listen(IPAddress.Loopback, port + 2, l => l.UseHttps(certificate));
});

builder.Services.AddSignalR(hub =>
{
    hub.KeepAliveInterval = TimeSpan.FromMinutes(10); // no ping amid the load, whose answers websocket.c counts by their bytes
    hub.ClientTimeoutInterval = TimeSpan.FromMinutes(20);
});

WebApplication app = builder.Build();
byte[] hello = "Hello, World!"u8.ToArray();
byte[] large = new byte[16 << 20];
new Random(1).NextBytes(large);
string file = Path.Combine(AppContext.BaseDirectory, $"sent-{port}.bin");
File.WriteAllBytes(file, large.AsSpan(0, 1 << 20));
var direct = new Lazy<RingFile>(() => RingFile.Open(file, FileMode.Open, FileAccess.Read));
if (transport.StartsWith("rings", StringComparison.Ordinal))
    app.UseWhen(context => context.Request.Path.Value is { } path && (path.StartsWith("/file/", StringComparison.Ordinal) || path.StartsWith("/bytes/", StringComparison.Ordinal)), large => large.UseRingFiles());

// A gateway: what it is asked under /call/ it asks of the server BACKEND names
using HttpClient http = transport is "sockets" or "inline" ? new HttpClient(new SocketsHttpHandler()) : new RingHttpClient();
if (Environment.GetEnvironmentVariable("BACKEND") is { } backend)
    http.BaseAddress = new Uri(backend);

// Only where it serves: it costs each request a little
var members = new ConcurrentDictionary<WebSocket, bool>();
app.UseWhen(context => context.Request.Path.StartsWithSegments("/ws"), sockets => sockets.UseWebSockets().Run(Converse));
app.UseWhen(context => context.Request.Path.StartsWithSegments("/signalr"), hub => hub.UseRouting().UseEndpoints(e => e.MapHub<EchoHub>("/signalr")));

app.Run(async context =>
{
    HttpResponse response = context.Response;
    string path = context.Request.Path.Value!;
    switch (path)
    {
        case "/plaintext":
            break;
        case "/json":
            response.ContentType = "application/json";
            await JsonSerializer.SerializeAsync(response.Body, new Message("Hello, World!"), MessageContext.Default.Message);
            return;
        case "/upload":
            byte[] into = ArrayPool<byte>.Shared.Rent(64 << 10);
            while (await context.Request.Body.ReadAsync(into) > 0)
            {
            }

            ArrayPool<byte>.Shared.Return(into);
            break;
        case "/drain": // the same body, where the kernel wrote it
            for (bool all = false; !all;)
            {
                System.IO.Pipelines.ReadResult read = await context.Request.BodyReader.ReadAsync();
                all = read.IsCompleted;
                context.Request.BodyReader.AdvanceTo(read.Buffer.End);
            }

            break;
        case "/yield": // the rest of the request on the thread pool, as after most awaits of an application
            await Task.Yield();
            break;
        case "/delay":
            await Task.Delay(1);
            break;
        case "/cpu": // 100 us of work
            for (long end = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 10_000; Stopwatch.GetTimestamp() < end;)
            {
            }

            break;
        case "/stats": // for compare.py: bytes allocated so far, collections, and the microseconds they paused the process
            await response.WriteAsync(string.Create(CultureInfo.InvariantCulture,
                $"{GC.GetTotalAllocatedBytes()} {GC.CollectionCount(0)} {(long)GC.GetTotalPauseDuration().TotalMicroseconds}"));
            return;
        case "/collect":
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            break;
        default:
            if (path.StartsWith("/call/", StringComparison.Ordinal))
            {
                using HttpResponseMessage answer = await http.GetAsync(path[5..], HttpCompletionOption.ResponseHeadersRead);
                response.StatusCode = (int)answer.StatusCode;
                response.ContentLength = answer.Content.Headers.ContentLength;
                await answer.Content.CopyToAsync(response.Body);
                return;
            }

            if (path.StartsWith("/send/", StringComparison.Ordinal) && int.TryParse(path.AsSpan(6), CultureInfo.InvariantCulture, out int sent) && sent <= large.Length)
            {
                using HttpResponseMessage answer = await http.PostAsync("/drain", new ReadOnlyMemoryContent(large.AsMemory(0, sent)));
                response.StatusCode = (int)answer.StatusCode;
                return;
            }

            if (path.StartsWith("/bytes/", StringComparison.Ordinal) && int.TryParse(path.AsSpan(7), CultureInfo.InvariantCulture, out int size) && size <= large.Length)
            {
                response.ContentLength = size;
                await response.Body.WriteAsync(large.AsMemory(0, size));
                return;
            }

            // Pieces of 200 bytes, each flushed. Of /events/, each comes from the thread pool; of /ticks/, after a millisecond
            if ((path.StartsWith("/stream/", StringComparison.Ordinal) || path.StartsWith("/events/", StringComparison.Ordinal) || path.StartsWith("/ticks/", StringComparison.Ordinal))
                && int.TryParse(path.AsSpan(path.LastIndexOf('/') + 1), CultureInfo.InvariantCulture, out int pieces))
            {
                for (int i = 0; i < pieces; i++)
                {
                    if (path[1] == 'e')
                        await Task.Run(static () => { });
                    else if (path[1] == 't')
                        await Task.Delay(1);
                    await response.Body.WriteAsync(large.AsMemory(i * 200, 200));
                    await response.Body.FlushAsync();
                }

                return;
            }

            // Pieces of work on the thread pool that the request awaits, one after the other: N of them, or five for N requests in a hundred
            if (path.StartsWith("/hops/", StringComparison.Ordinal) && int.TryParse(path.AsSpan(6), CultureInfo.InvariantCulture, out int hops))
            {
                for (int i = 0; i < hops; i++)
                    await Task.Run(static () => { });
                break;
            }

            if (path.StartsWith("/mix/", StringComparison.Ordinal) && int.TryParse(path.AsSpan(5), CultureInfo.InvariantCulture, out int percent))
            {
                for (int i = 0, count = Random.Shared.Next(100) < percent ? 5 : 0; i < count; i++)
                    await Task.Run(static () => { });
                break;
            }

            if (path.StartsWith("/file/", StringComparison.Ordinal) && int.TryParse(path.AsSpan(6), CultureInfo.InvariantCulture, out int length) && length <= 1 << 20)
            {
                response.ContentLength = length;
                await response.SendFileAsync(file, 0, length);
                return;
            }

            if (path.StartsWith("/direct/", StringComparison.Ordinal) && int.TryParse(path.AsSpan(8), CultureInfo.InvariantCulture, out int piece) && piece <= 1 << 20)
            {
                response.ContentLength = piece; // the same file, kept open by the application and read past the system's cache
                await response.SendFileAsync(direct.Value, 0, piece);
                return;
            }

            response.StatusCode = StatusCodes.Status404NotFound;
            return;
    }

    response.ContentType = "text/plain";
    response.ContentLength = hello.Length;
    await response.Body.WriteAsync(hello);
});
app.Run();
return 0;

// /ws/echo answers each message to who sent it, /ws/hops after three pieces of work on the thread pool, /ws/room passes it on to
// everyone who is there, one after the other
async Task Converse(HttpContext context)
{
    using WebSocket mine = await context.WebSockets.AcceptWebSocketAsync();
    bool room = context.Request.Path.Value == "/ws/room";
    if (room)
        members[mine] = true;
    bool leaves = context.Request.Path.Value == "/ws/hops";
    byte[] message = new byte[4096];
    try
    {
        while (true)
        {
            ValueWebSocketReceiveResult received = await mine.ReceiveAsync(message.AsMemory(), CancellationToken.None);
            if (received.MessageType == WebSocketMessageType.Close)
                return;
            for (int i = 0; leaves && i < 3; i++)
                await Task.Run(static () => { });
            ReadOnlyMemory<byte> bytes = message.AsMemory(0, received.Count);
            if (!room)
            {
                await mine.SendAsync(bytes, received.MessageType, received.EndOfMessage, CancellationToken.None);
                continue;
            }

            foreach ((WebSocket member, _) in members)
                await member.SendAsync(bytes, received.MessageType, received.EndOfMessage, CancellationToken.None);
        }
    }
    catch (WebSocketException)
    {
        // the load is over
    }
    finally
    {
        members.TryRemove(mine, out _);
    }
}

static X509Certificate2 Certificate()
{
    using ECDsa key = ECDsa.Create(ECCurve.NamedCurves.nistP384);
    var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA384);
    using X509Certificate2 made = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));
    return X509CertificateLoader.LoadPkcs12(made.Export(X509ContentType.Pfx), null);
}

internal sealed record Message(string message);

/// <summary>/signalr: each message sent back to who sent it.</summary>
internal sealed class EchoHub : Hub
{
    public Task Echo(string message) => Clients.Caller.SendAsync("echo", message);
}

[JsonSerializable(typeof(Message))]
internal sealed partial class MessageContext : JsonSerializerContext;
