using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>Runs where a pool of rings runs on io_uring, and is skipped elsewhere: a container without it, Windows.</summary>
public sealed class RingsFactAttribute : FactAttribute
{
    public RingsFactAttribute() => Skip = Rings.Missing;
}

/// <summary>As <see cref="RingsFactAttribute"/>, with data.</summary>
public sealed class RingsTheoryAttribute : TheoryAttribute
{
    public RingsTheoryAttribute() => Skip = Rings.Missing;
}

internal static class Rings
{
    public static readonly string? Missing =
        RingPool.Shared.TryCarryStreams() ? null : $"io_uring is not available here: {RingPool.Shared.Backend}";
}

/// <summary>A server on two rings of its own, whose requests are answered by one delegate.</summary>
internal sealed class Served : IAsyncDisposable
{
    public static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    private readonly WebApplication _app;
    private readonly List<IRingConnectionFeature> _connections;
    public readonly RingPool Pool;
    public readonly Said Log;
    public readonly IPEndPoint At;

    private Served(WebApplication app, RingPool pool, List<IRingConnectionFeature> connections, Said log)
    {
        _app = app;
        Pool = pool;
        Log = log;
        _connections = connections;
        At = IPEndPoint.Parse(app.Urls.Single().Split("//")[1]);
    }

    /// <summary>What carries a connection of Kestrel's, whatever it is given as: the connection, or its feature.</summary>
    public static RingConnection RingsOf(object connection) => ((KestrelConnection)connection).Connection;

    /// <summary>Every connection accepted so far.</summary>
    public IRingConnectionFeature[] Connections
    {
        get
        {
            lock (_connections)
                return [.. _connections];
        }
    }

    /// <summary>For a test of what else keeps them.</summary>
    public void ForgetConnections()
    {
        lock (_connections)
            _connections.Clear();
    }

    public Uri Url => new($"http://{At}/");

    public static async Task<Served> Start(RequestDelegate serve, Action<ListenOptions>? listen = null, Action<KestrelServerOptions>? kestrel = null,
        Action<RingKestrelOptions>? transport = null, RingPool? pool = null, IPAddress? address = null,
        Action<WebApplicationBuilder>? services = null, Action<WebApplication>? pipeline = null)
    {
        pool ??= new RingPool(new RingPoolOptions { Rings = 2 });
        var connections = new List<IRingConnectionFeature>();
        var log = new Said();
        WebApplicationBuilder builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());
        builder.Logging.AddProvider(log);
        builder.WebHost.UseRings(o =>
        {
            o.Pool = pool;
            transport?.Invoke(o);
        });
        builder.WebHost.UseKestrelCore().ConfigureKestrel(k =>
        {
            k.Limits.MinRequestBodyDataRate = null;
            k.Limits.MinResponseDataRate = null;
            k.Limits.MaxRequestBodySize = null;
            kestrel?.Invoke(k);
            k.Listen(address ?? IPAddress.Loopback, 0, l =>
            {
                l.Use(next => connection =>
                {
                    if (connection.Features.Get<IRingConnectionFeature>() is { } ring)
                    {
                        lock (connections)
                            connections.Add(ring);
                    }

                    return next(connection);
                });
                listen?.Invoke(l);
            });
        });
        services?.Invoke(builder);
        WebApplication app = builder.Build();
        pipeline?.Invoke(app);
        app.Run(serve);
        await app.StartAsync();
        return new Served(app, pool, connections, log);
    }

    public Task StopAsync(CancellationToken cancellationToken = default) => _app.StopAsync(cancellationToken);

    /// <summary>A connected client, that nothing buffers.</summary>
    public async Task<Socket> Connect()
    {
        var client = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await client.ConnectAsync(new IPEndPoint(IPAddress.Loopback, At.Port));
        return client;
    }

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync(new CancellationTokenSource(TimeSpan.FromSeconds(5)).Token).WaitAsync(Guard);
        await _app.DisposeAsync().AsTask().WaitAsync(Guard);
        await Pool.DisposeAsync().AsTask().WaitAsync(Guard);
    }

    /// <summary>What the server logged.</summary>
    public sealed class Said : ILoggerProvider, ILogger
    {
        private readonly StringBuilder _all = new();

        public override string ToString()
        {
            lock (_all)
                return _all.ToString();
        }

        ILogger ILoggerProvider.CreateLogger(string categoryName) => this;

        IDisposable? ILogger.BeginScope<TState>(TState state) => null;

        bool ILogger.IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

        void ILogger.Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            lock (_all)
                _all.Append(logLevel).Append(": ").Append(formatter(state, exception)).Append(' ').Append(exception).AppendLine();
        }

        void IDisposable.Dispose()
        {
        }
    }
}

internal static class Wire
{
    public static byte[] Bytes(int length, int seed = 1)
    {
        var bytes = new byte[length];
        new Random(seed).NextBytes(bytes);
        return bytes;
    }

    public static void Same(byte[] expected, byte[] actual) =>
        Assert.True(expected.AsSpan().SequenceEqual(actual), $"{expected.Length} bytes expected, {actual.Length} received, or others");

    public static Task Write(this Socket client, string text) => client.Write(Encoding.ASCII.GetBytes(text));

    public static async Task Write(this Socket client, ReadOnlyMemory<byte> bytes)
    {
        while (bytes.Length > 0)
            bytes = bytes[await client.SendAsync(bytes).AsTask().WaitAsync(Served.Guard)..];
    }

    /// <summary>One request without a body, on a connection that stays.</summary>
    public static Task Get(this Socket client, string path = "/") => client.Write($"GET {path} HTTP/1.1\r\nHost: a\r\n\r\n");

    /// <summary>One answer: its head, and its body, whole (of a known length, or in chunks).</summary>
    public static async Task<(string Head, byte[] Body)> Answer(this Socket client)
    {
        var got = new byte[8192];
        int at = 0;

        async Task More()
        {
            if (at == got.Length)
                Array.Resize(ref got, at * 2);
            int n = await client.ReceiveAsync(got.AsMemory(at)).AsTask().WaitAsync(Served.Guard);
            Assert.True(n > 0, $"The connection ended after {at} bytes: " + Encoding.ASCII.GetString(got, 0, Math.Min(at, 500)));
            at += n;
        }

        async Task<int> LineEnd(int from, byte[] end)
        {
            int i;
            while ((i = got.AsSpan(from, at - from).IndexOf(end)) < 0)
                await More();
            return from + i + end.Length;
        }

        int body = await LineEnd(0, "\r\n\r\n"u8.ToArray());
        string head = Encoding.ASCII.GetString(got, 0, body);
        if (!head.Contains("Transfer-Encoding: chunked", StringComparison.Ordinal))
        {
            int length = int.Parse(head.Split("\r\n").First(l => l.StartsWith("Content-Length: ", StringComparison.Ordinal))[16..]);
            while (at < body + length)
                await More();
            return (head, got[body..(body + length)]);
        }

        var all = new MemoryStream();
        for (int chunk = body; ;)
        {
            int start = await LineEnd(chunk, "\r\n"u8.ToArray());
            int length = Convert.ToInt32(Encoding.ASCII.GetString(got, chunk, start - 2 - chunk), 16);
            while (at < start + length + 2)
                await More();
            if (length == 0)
                return (head, all.ToArray());
            all.Write(got, start, length);
            chunk = start + length + 2;
        }
    }

    /// <summary>All the bytes until the end of the connection.</summary>
    public static async Task<byte[]> Rest(this Socket client)
    {
        var all = new MemoryStream();
        var buffer = new byte[100_000];
        for (int n; (n = await client.ReceiveAsync(buffer).WaitAsync(Served.Guard)) > 0;)
            all.Write(buffer, 0, n);
        return all.ToArray();
    }

    /// <summary>The next <paramref name="count"/> bytes, or fewer if the connection ends.</summary>
    public static async Task<byte[]> Exactly(this Socket client, int count)
    {
        var all = new byte[count];
        int at = 0;
        for (int n; at < count && (n = await client.ReceiveAsync(all.AsMemory(at)).AsTask().WaitAsync(Served.Guard)) > 0;)
            at += n;
        return all[..at];
    }

    /// <summary>
    /// What <paramref name="count"/> stops at: it has begun, then has not moved for fifteen looks, 20 ms apart. Looked at after a fixed time, it had
    /// not begun on a slow machine, or was still on its way.
    /// </summary>
    public static async Task<long> Settled(Func<long> count, string what)
    {
        long last = 0;
        int still = 0;
        await Until(() => count() > 0, what);
        for (long start = Environment.TickCount64; still < 15; await Task.Delay(20))
        {
            Assert.True(Environment.TickCount64 - start < Served.Guard.TotalMilliseconds, $"{what}: it still moves, at {last}");
            long now = count();
            still = now == last ? still + 1 : 0;
            last = now;
        }

        return last;
    }

    public static async Task Until(Func<bool> done, string what)
    {
        long start = Environment.TickCount64;
        while (!done())
        {
            Assert.True(Environment.TickCount64 - start < Served.Guard.TotalMilliseconds, what);
            await Task.Delay(5);
        }
    }
}
