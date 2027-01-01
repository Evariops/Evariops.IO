using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>Whatever its server is doing, and however a client leaves it, falls silent or talks on: what the server is told, how the connection is counted, and that nothing of it is left.</summary>
[Collection("Alone")] // some count what the whole process has
public sealed class DepartureTests
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);

    private static async Task Until(Func<bool> condition, Func<string> otherwise)
    {
        for (long end = Environment.TickCount64 + (long)s_guard.TotalMilliseconds; !condition(); await Task.Delay(5))
            Assert.True(Environment.TickCount64 < end, otherwise());
    }

    /// <summary>What an operation of the server came to, in a word.</summary>
    private static async Task<string> Outcome(Task<string> doing)
    {
        try
        {
            return await doing;
        }
        catch (Exception e)
        {
            return e is OperationCanceledException ? "is cut" : e.GetType().Name;
        }
    }

    private static async Task<string> Read(IRingConnection server)
    {
        ReadResult read = await server.Input.ReadAsync();
        long length = read.Buffer.Length;
        server.Input.AdvanceTo(read.Buffer.End);
        return read.IsCompleted ? "ends" : length > 0 ? "goes on" : "nothing";
    }

    private static async Task<string> ReadInto(IRingConnection server) => await server.ReadIntoAsync(new byte[16 << 20]) < 16 << 20 ? "ends" : "goes on";

    private static async Task<string> Lend(IRingConnection server) => (await server.WriteLentAsync(new byte[32 << 20])).IsCompleted ? "ends" : "goes on";

    private static async Task<string> Write(IRingConnection server)
    {
        for (int i = 0; i < 1000; i++)
        {
            server.Output.Write(new byte[64 * 1024]);
            if ((await server.Output.FlushAsync()).IsCompleted)
                return "ends";
        }

        return "goes on";
    }

    // One that took nothing and sent something every 5 ms kept its connection for as long as it did, CloseTimeout or not: DisposeAsync never ended
    /// <summary>
    /// What the server does, then, as its client closes, closes with something unread, resets, ends its side, says nothing, and talks on without reading: what its operation comes to (that of one whose client is still there ends as the server
    /// disposes of the connection), whether <see cref="IRingConnection.Closed"/> said so before, and how the connection is counted.
    /// </summary>
    [UringTheory]
    [InlineData("reads", "ends; Closed; closed", "ends; Closed; reset", "ends; Closed; reset", "ends; Closed; closed", "waits, then InvalidOperationException; open; closed", "goes on; open; closed")]
    [InlineData("reads into its memory", "ends; Closed; closed", "ends; Closed; reset", "ends; Closed; reset", "ends; Closed; closed", "waits, then InvalidOperationException; open; closed", "waits, then InvalidOperationException; open; closed")]
    [InlineData("writes", "ends; Closed; reset", "ends; Closed; reset", "ends; Closed; reset", "waits, then ends; Closed; cut", "waits, then ends; open; cut", "waits, then ends; open; cut")]
    [InlineData("lends", "ends; Closed; reset", "ends; Closed; reset", "ends; Closed; reset", "waits, then ends; Closed; cut", "waits, then ends; open; cut", "waits, then ends; open; cut")]
    [InlineData("reads, its side ended", "ends; Closed; closed", "ends; Closed; reset", "ends; Closed; reset", "ends; Closed; closed", "waits, then InvalidOperationException; open; closed", "goes on; open; closed")]
    [InlineData("does something else", "; Closed; closed", "; Closed; reset", "; Closed; reset", "; Closed; closed", "; open; closed", "; open; closed")]
    public async Task A_server_is_told_how_its_client_left(string server, string closes, string closesUnread, string resets, string endsItsSide, string saysNothing, string talksOn)
    {
        string[] clients = ["closes", "closes with something unread", "resets", "ends its side", "says nothing", "talks on"];
        string[] expected = [closes, closesUnread, resets, endsItsSide, saysNothing, talksOn];
        string[] seen = await Task.WhenAll(clients.Zip(expected, (client, e) => Task.Run(() => Leave(server, client, goesOn: e.StartsWith("waits", StringComparison.Ordinal) || e.Contains("open", StringComparison.Ordinal)))));
        Assert.Equal(expected.Zip(clients, (e, c) => $"{c}: {e}"), seen.Zip(clients, (s, c) => $"{c}: {s}"));
    }

    private static async Task<string> Leave(string what, string how, bool goesOn)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 }); // its counts are those of this connection alone
        await using IRingListener listener = new RingTransport(new RingTransportOptions { Pool = pool, CloseTimeout = TimeSpan.FromSeconds(1) }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true, ReceiveBufferSize = 8192 };
        await client.ConnectAsync(listener.Address);
        IRingConnection server = (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        RingThread ring = pool.CodeRings.First();
        long[] before = [.. ring.ConnectionsEnded];
        if (how == "closes with something unread")
        {
            server.Output.Write(new byte[1000]);
            await server.Output.FlushAsync();
            await Until(() => client.Available == 1000, () => "Nothing comes");
        }

        if (what == "reads, its side ended")
            server.EndSending();
        Task<string>? doing = what switch
        {
            "reads" or "reads, its side ended" => Read(server),
            "reads into its memory" => ReadInto(server),
            "writes" => Write(server),
            "lends" => Lend(server),
            _ => null,
        };
        if (what is "writes" or "lends")
            await Until(() => client.Available > 1000, () => "Nothing comes");
        await Task.Delay(50); // it waits for its client

        using var over = new CancellationTokenSource();
        Task talking = Task.CompletedTask;
        switch (how)
        {
            case "closes" or "closes with something unread":
                client.Close();
                break;
            case "resets":
                client.Close(0);
                break;
            case "ends its side":
                client.Shutdown(SocketShutdown.Send);
                break;
            case "talks on":
                talking = Task.Run(async () =>
                {
                    while (!over.IsCancellationRequested)
                    {
                        await client.SendAsync(new byte[1000], over.Token);
                        await Task.Delay(5);
                    }
                });
                break;
        }

        // What it is told, or that it is told nothing, then as it disposes of the connection
        Task<string> outcome = doing is null ? Task.FromResult("") : Outcome(doing);
        await Task.WhenAny(Task.Delay(goesOn ? TimeSpan.FromMilliseconds(300) : s_guard), Task.WhenAll(outcome, Closing(server.Closed)));
        string told = outcome.IsCompleted ? await outcome : "waits", closed = server.Closed.IsCancellationRequested ? "Closed" : "open";
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        if (told == "waits")
            told += ", then " + await outcome.WaitAsync(s_guard);
        await Until(() => ring.StreamCount <= 1, () => $"{what}, {how}: {ring.StreamCount} sockets are left"); // the listener's
        string end = string.Join(" ", ring.ConnectionsEnded.Select((n, i) => n > before[i] ? RingThread.ConnectionEnds[i % RingThread.ConnectionEnds.Length] : "").Where(e => e != ""));
        await over.CancelAsync();
        await talking.ContinueWith(_ => { }, TaskScheduler.Default);
        Assert.Equal(0, ring.WaitTimeouts); // what is left to a ring that sleeps, without waking it, is no wake-up that was lost
        return $"{told}; {closed}; {end}";
    }

    private static Task Closing(CancellationToken closed)
    {
        var told = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        closed.Register(() => told.TrySetResult());
        return told.Task;
    }
}
