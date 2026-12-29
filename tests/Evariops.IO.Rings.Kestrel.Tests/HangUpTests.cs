using System.Net;
using System.Net.Sockets;
using Xunit;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Http;
using static Evariops.IO.Rings.Kestrel.Tests.Served;

namespace Evariops.IO.Rings.Kestrel.Tests;

// The kernel may cut a socket without a word to the receive that stays armed on it: the ring asks it now and then which of
// its sockets hung up (RingThread.HangUps). What a connection does with the answer: ConnectionTests.
public sealed class HangUpTests
{
    // More of them than one look takes: none is forgotten. And those that are well are left alone: each one told for nothing
    // would cancel its receive and ask another, every second, on every connection that waits for its next request
    [RingsFact]
    public async Task The_sockets_that_hung_up_are_told_and_no_other()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        RingThread ring = pool.CodeRing(0);
        using Watched cut = new(), well = new(), closed = new();
        // It means nothing to the kernel. That of a socket closed here would: another test opens one meanwhile, which gets the
        // same number, and is cut
        closed.Descriptor = int.MaxValue;
        await pool.Run(() =>
        {
            cut.There.LingerState = new LingerOption(true, 0);
            cut.There.Dispose();
            foreach (Watched stream in new[] { cut, well, closed })
                stream.Id = ring.AddStream(stream);
            for (int i = 0; i < 300; i++)
                ring.MayHaveHungUp(cut.Id, cut.Descriptor);
            for (int i = 0; i < 300; i++)
                ring.MayHaveHungUp((i & 1) == 0 ? well.Id : closed.Id, (i & 1) == 0 ? well.Descriptor : closed.Descriptor);
            for (int i = 0; i < 300; i++)
                ring.MayHaveHungUp(cut.Id, cut.Descriptor);
            return ValueTask.CompletedTask;
        }).WaitAsync(Guard);

        try
        {
            await Wire.Until(() => Volatile.Read(ref cut.Told) == 600, "Some that hung up were not told.");
            int look = await pool.Run(() => ValueTask.FromResult(ring.Look)).WaitAsync(Guard);
            await pool.Run(() =>
            {
                ring.MayHaveHungUp(cut.Id, cut.Descriptor);
                return ValueTask.CompletedTask;
            }).WaitAsync(Guard);
            await Wire.Until(() => Volatile.Read(ref cut.Told) == 601, "The next look never came."); // all of the first is over
            Assert.Equal(look + 1, await pool.Run(() => ValueTask.FromResult(ring.Look)).WaitAsync(Guard));
            Assert.Equal((0, 0), (well.Told, closed.Told));
        }
        finally
        {
            // A ring stops once its streams have left: a pool that cannot would hide what failed above
            await pool.Run(() =>
            {
                foreach (Watched stream in new[] { cut, well, closed })
                    ring.RemoveStream(stream.Id);
                return ValueTask.CompletedTask;
            }).WaitAsync(Guard);
        }
    }

    private sealed class Watched : IRingStream, IDisposable
    {
        public int Told;

        public Watched()
        {
            using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            listener.Listen();
            There = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            There.Connect(listener.LocalEndPoint!);
            Here = listener.Accept();
            Descriptor = (int)Here.Handle;
        }

        public Socket There { get; }

        public Socket Here { get; }

        public int Descriptor { get; set; }

        public int Id { get; set; }

        public void Completed(StreamOp op, int result, uint flags)
        {
        }

        public void RingStopping()
        {
        }

        public void HungUp() => Interlocked.Increment(ref Told);

        public void Dispose()
        {
            There.Dispose();
            Here.Dispose();
        }
    }

    // Whoever logs a connection at its end found no address, and an application whose callback threw heard nothing of it
    [RingsFact]
    public async Task At_its_end_a_connection_still_has_its_peers_address_and_a_callback_that_throws_is_logged()
    {
        var address = new TaskCompletionSource<EndPoint?>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using Served server = await Start(context => context.Response.WriteAsync("ok"), listen: l => l.Use(next => async connection =>
        {
            connection.ConnectionClosed.Register(() => throw new InvalidOperationException("the application's own"));
            await next(connection);
            while (!connection.ConnectionClosed.IsCancellationRequested)
                await Task.Delay(1);
            address.SetResult(connection.RemoteEndPoint);
        }));
        IPEndPoint local;
        using (Socket client = await server.Connect())
        {
            local = (IPEndPoint)client.LocalEndPoint!;
            await client.Get();
            await client.Answer();
            client.LingerState = new LingerOption(true, 0); // gone at once: the kernel knows nothing of it any more
        }

        IPEndPoint peer = Assert.IsType<IPEndPoint>(await address.Task.WaitAsync(Guard));
        Assert.Equal((local.Address.MapToIPv6(), local.Port), (peer.Address.MapToIPv6(), peer.Port));
        await Wire.Until(() => server.Log.ToString().Contains("the application's own", StringComparison.Ordinal), "The callback's exception was not logged");
    }
}
