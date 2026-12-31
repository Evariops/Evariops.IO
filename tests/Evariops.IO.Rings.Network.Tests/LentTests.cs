using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>Memory of the application that is sent from where it is (<see cref="IRingConnection.WriteLentAsync(ReadOnlyMemory{byte}, CancellationToken)"/>): whole, in its place, and its own again as the write ends.</summary>
[Collection("Alone")] // some hold a ring, or count what the whole process allocates
public sealed class LentTests : IAsyncLifetime
{
    private const int Lent = 128 * 1024; // from there on
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);

    private readonly RingPool _pool = new(new RingPoolOptions { Rings = 1 });
    private IRingListener? _listener;

    public Task InitializeAsync()
    {
        if (RingTransport.IsAvailable(_pool))
            _listener = new RingTransport(new RingTransportOptions { Pool = _pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        RaceWindow.Hook = null;
        if (_listener is not null)
            await _listener.DisposeAsync();
        await _pool.DisposeAsync();
    }

    private async Task<(Socket Client, RingConnection Server)> PairAsync()
    {
        var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        client.Connect(_listener!.Address); // not ConnectAsync: from then on, each wait of its reads would allocate (.NET 10)
        return (client, (RingConnection)(await _listener.AcceptAsync().AsTask().WaitAsync(s_guard))!);
    }

    private static byte[] Bytes(int length, int seed = 1)
    {
        var bytes = new byte[length];
        new Random(seed).NextBytes(bytes);
        return bytes;
    }

    private static async Task<byte[]> Exactly(Socket client, int length)
    {
        var bytes = new byte[length];
        await using var stream = new NetworkStream(client);
        await stream.ReadExactlyAsync(bytes).AsTask().WaitAsync(s_guard);
        return bytes;
    }

    private static async Task<long> Drain(Socket client)
    {
        long count = 0;
        var buffer = new byte[256 * 1024];
        try
        {
            for (int n; (n = await client.ReceiveAsync(buffer).WaitAsync(s_guard)) > 0;)
                count += n;
        }
        catch (SocketException)
        {
            // It was reset
        }

        return count;
    }

    private static void Same(byte[] expected, byte[] actual) => Assert.True(expected.AsSpan().SequenceEqual(actual));

    private sealed class OnRing(Action act) : RingWorkItem
    {
        public override void Execute() => act();
    }

    // ---- What is sent ----------------------------------------------------------------------------------------

    /// <summary>Each size on each side of the limit, behind a head and before something else: every byte arrives in its place, from the pool as from the ring.</summary>
    [UringTheory]
    [InlineData(0, 0)]
    [InlineData(1, 0)]
    [InlineData(Lent - 1, 0)]
    [InlineData(Lent, Lent)]
    [InlineData(20 << 20, 20 << 20)]
    public async Task It_leaves_after_what_was_written_and_before_what_comes_next(int length, int lent)
    {
        byte[] content = Bytes(length), head = Bytes(300, 2), end = Bytes(5_000, 3);
        foreach (bool onRing in new[] { false, true })
        {
            (Socket client, RingConnection server) = await PairAsync();
            using Socket _ = client;
            Task<byte[]> receiving = Exactly(client, 2 * (head.Length + length + end.Length));
            Task serving = onRing ? RespondOnRing(server) : Respond(server);
            byte[] got = await receiving;
            await serving.WaitAsync(s_guard);
            byte[] each = [.. head, .. content, .. end];
            Same([.. each, .. each], got);
            Assert.Equal(2 * lent, server.Direct.FromMemory);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }

        async Task Respond(RingConnection server)
        {
            for (int i = 0; i < 2; i++)
            {
                server.Output.Write(head);
                Assert.False((await server.WriteLentAsync(content)).IsCompleted);
                server.Output.Write(end);
                await server.Output.FlushAsync();
            }
        }

        async Task RespondOnRing(RingConnection server)
        {
            var responding = new TaskCompletionSource<Task>();
            Assert.True(server.Ring.TryPost(new OnRing(() => responding.SetResult(Respond(server)))));
            await await responding.Task;
        }
    }

    /// <summary>Frames, each with its head. Few bytes, or many small pieces, are copied: all of them arrive in order.</summary>
    [UringTheory]
    [InlineData(1, 100, false)]
    [InlineData(4, 16_384, false)]
    [InlineData(200, 1_000, false)]
    [InlineData(16, 16_384, true)]
    [InlineData(100, 16_384, true)] // more than one call takes
    [InlineData(3, 1 << 20, true)]
    public async Task Pieces_leave_one_behind_the_other(int frames, int size, bool isLent)
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        var pieces = new List<ReadOnlyMemory<byte>>();
        for (int i = 0; i < frames; i++)
        {
            pieces.Add(Bytes(9, i));
            pieces.Add(Bytes(size, 1_000 + i));
        }

        pieces.Add(default); // nothing, which is no end
        byte[] all = [.. pieces.SelectMany(static p => p.ToArray())];
        Task<byte[]> receiving = Exactly(client, 2 * all.Length);
        for (int i = 0; i < 2; i++)
            await server.WriteLentAsync(pieces.ToArray()).AsTask().WaitAsync(s_guard);
        Same([.. all, .. all], await receiving);
        Assert.Equal(isLent ? 2 * all.Length : 0, server.Direct.FromMemory);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    // ---- Whose the memory is -----------------------------------------------------------------------------------

    /// <summary>It is filled again as soon as the write ended, for a client that is slow to read: a write that ended too soon would send it the bytes of the next.</summary>
    [UringTheory]
    [InlineData(1)]
    [InlineData(5)]
    public async Task It_is_the_applications_again_once_the_write_ends(int pieces)
    {
        const int Size = 700_000, Writes = 40;
        var pairs = new List<(Socket Client, RingConnection Server)>();
        for (int i = 0; i < 4; i++)
            pairs.Add(await PairAsync());
        await Task.WhenAll(pairs.Select(async pair =>
        {
            (Socket client, RingConnection server) = pair;
            using Socket _ = client;
            client.ReceiveBufferSize = 64 * 1024;
            Task serving = Task.Run(async () =>
            {
                var buffer = new byte[Size];
                ReadOnlyMemory<byte>[] all = [.. Enumerable.Range(0, pieces).Select(p => (ReadOnlyMemory<byte>)buffer.AsMemory(p * (Size / pieces), Size / pieces))];
                for (int i = 1; i <= Writes; i++)
                {
                    buffer.AsSpan().Fill((byte)i);
                    await server.WriteLentAsync(all);
                }
            });
            for (int i = 1; i <= Writes; i++)
            {
                Assert.Equal(-1, (await Exactly(client, Size)).AsSpan().IndexOfAnyExcept((byte)i));
                if (i % 8 == 0)
                    await Task.Delay(5);
            }

            await serving.WaitAsync(s_guard);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        }));
    }

    /// <summary>However the connection ends, and whether the write is awaited by then or not yet, it lasts until the kernel has let go of the memory: here the ring, which is to tell the kernel, is held.</summary>
    [UringTheory]
    [InlineData("abort", true)]
    [InlineData("abort", false)]
    [InlineData("token", true)]
    [InlineData("token", false)]
    [InlineData("cancel flush", true)]
    [InlineData("cancel flush", false)]
    public async Task The_write_is_not_over_while_the_kernel_reads(string how, bool isAwaited)
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        var memory = new CountedMemory(32 << 20); // more than the sockets hold
        using var token = new CancellationTokenSource();
        using var held = new ManualResetEventSlim();
        using var goOn = new ManualResetEventSlim();
        ValueTask<FlushResult> write = server.WriteLentAsync(memory.Memory, token.Token);
        Task<FlushResult> writing = isAwaited ? write.AsTask() : null!;
        try
        {
            Assert.True(server.Ring.TryPost(new OnRing(() =>
            {
                held.Set();
                goOn.Wait(s_guard);
            })));
            Assert.True(held.Wait(s_guard));
            switch (how)
            {
                case "abort":
                    ((IRingConnection)server).Abort("enough");
                    break;
                case "token":
                    await token.CancelAsync();
                    break;
                default:
                    server.Output.CancelPendingFlush();
                    break;
            }

            writing ??= write.AsTask();
            await Task.Delay(100);
            Assert.False(writing.IsCompleted);
            Assert.Equal((1, 0), (memory.Pins, memory.Unpins));
        }
        finally
        {
            goOn.Set();
        }

        switch (how)
        {
            case "abort":
                Assert.True((await writing.WaitAsync(s_guard)).IsCompleted);
                break;
            case "token":
                OperationCanceledException thrown = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writing.WaitAsync(s_guard));
                Assert.Equal(token.Token, thrown.CancellationToken);
                await server.EndedForServer.WaitAsync(s_guard); // cut: the client has a part of it
                break;
            default:
                Task<long> taking = Drain(client);
                FlushResult flushed = await writing.WaitAsync(s_guard);
                Assert.True(flushed is { IsCanceled: true, IsCompleted: false }); // all of it left
                await server.DisposeAsync().AsTask().WaitAsync(s_guard);
                Assert.Equal(memory.Length, await taking);
                break;
        }

        Assert.Equal((1, 1), (memory.Pins, memory.Unpins));
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>A token cancels at any moment: the write went through, or the connection is cut and says so. Never one without the other.</summary>
    [UringTheory]
    [InlineData(1_000)]
    [InlineData(300_000)]
    [InlineData(6 << 20)]
    public async Task A_write_that_is_given_up_ends_the_connection_and_no_other_does(int size)
    {
        int through = 0, cut = 0;
        for (int round = 0; round < 60; round++)
        {
            (Socket client, RingConnection server) = await PairAsync();
            using Socket _ = client;
            using var token = new CancellationTokenSource();
            var memory = new CountedMemory(size);
            Task<long> taking = Drain(client);
            Task cancelling = Task.Run(() =>
            {
                Thread.SpinWait(round * 400);
                token.Cancel();
            });
            bool isThrough;
            try
            {
                FlushResult flushed = await server.WriteLentAsync(memory.Memory, token.Token).AsTask().WaitAsync(s_guard);
                Assert.False(flushed.IsCompleted);
                isThrough = true;
            }
            catch (OperationCanceledException)
            {
                isThrough = false;
            }

            Assert.Equal(memory.Pins, memory.Unpins);
            await cancelling;
            bool nothing = !isThrough && server.BytesSent == 0 && memory.Pins == 0 && server.Reason is null; // it was cancelled before anything was written
            if (!isThrough && !nothing)
                await server.EndedForServer.WaitAsync(s_guard);
            await server.DisposeAsync().AsTask().WaitAsync(s_guard);
            long taken = await taking;
            if (isThrough)
            {
                Assert.Equal(size, taken);
                through++;
            }
            else
            {
                cut++;
            }
        }

        Assert.Equal(60, through + cut);
    }

    /// <summary>
    /// Someone has news for a flush that waits, and that flush ends by itself at this very moment. The next one is for memory that is lent: the news must not end that one.
    /// </summary>
    [UringFact]
    public async Task What_was_said_to_one_flush_does_not_end_the_next()
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        byte[] sent = Bytes(16 << 20);
        var memory = new CountedMemory(32 << 20);
        using var found = new ManualResetEventSlim();
        using var goOn = new ManualResetEventSlim();
        Task first = server.Output.WriteAsync(sent).AsTask();
        Assert.False(first.IsCompleted);
        int canceller = 0;
        RaceWindow.Hook = site =>
        {
            if (site == RaceWindow.WriterFound && Environment.CurrentManagedThreadId == Volatile.Read(ref canceller))
            {
                found.Set();
                goOn.Wait(s_guard);
            }
        };
        var cancelling = new Thread(() =>
        {
            Volatile.Write(ref canceller, Environment.CurrentManagedThreadId);
            server.Output.CancelPendingFlush();
        });
        cancelling.Start();
        try
        {
            Assert.True(found.Wait(s_guard));
            Same(sent, await Exactly(client, sent.Length));
            await first.WaitAsync(s_guard);
            Task<FlushResult> second = server.WriteLentAsync(memory.Memory).AsTask();
            goOn.Set();
            Assert.True(cancelling.Join(s_guard));
            await Task.Delay(50);
            Assert.False(second.IsCompleted);
            Assert.Equal((1, 0), (memory.Pins, memory.Unpins));
            await Exactly(client, memory.Length);
            await second.WaitAsync(s_guard);
            Assert.Equal((1, 1), (memory.Pins, memory.Unpins));
        }
        finally
        {
            goOn.Set();
        }

        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    // ---- What it is not for ------------------------------------------------------------------------------------

    /// <summary>One write at a time: the second is refused before anything of it is written, and the first goes on. Its result cannot be had before it is over.</summary>
    [UringFact]
    public async Task A_second_write_is_refused_and_the_first_goes_on()
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        byte[] memory = Bytes(32 << 20);
        ValueTask<FlushResult> first = server.WriteLentAsync(memory);
        Assert.False(first.IsCompleted);
#pragma warning disable EVA1001, CA2012 // the subject of the test
        Assert.Throws<InvalidOperationException>(() => first.GetAwaiter().GetResult());
        Assert.Throws<InvalidOperationException>(() => server.WriteLentAsync(memory).GetAwaiter().GetResult());
        Task writing = first.AsTask();
        Assert.Throws<InvalidOperationException>(() => server.WriteLentAsync(memory).GetAwaiter().GetResult());
#pragma warning restore EVA1001, CA2012
        Same(memory, await Exactly(client, memory.Length));
        await writing.WaitAsync(s_guard);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    [UringFact]
    public async Task Nothing_is_written_once_the_connection_is_over()
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        var memory = new CountedMemory(1 << 20);
        ((IRingConnection)server).Abort("enough");
        await server.EndedForServer.WaitAsync(s_guard);
        Assert.True((await server.WriteLentAsync(memory.Memory)).IsCompleted);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await server.WriteLentAsync(memory.Memory, cancelled.Token));
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await server.WriteLentAsync(memory.Memory));
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await server.WriteLentAsync(new byte[10]));
        Assert.Equal((0, 0), (memory.Pins, memory.Unpins));
    }

    /// <summary>Memory that cannot be pinned: what was pinned before it is let go, nothing of it is written, and the connection goes on.</summary>
    [UringFact]
    public async Task What_cannot_be_pinned_is_not_written()
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        CountedMemory good = new(1 << 20), bad = new(1 << 20) { Refuses = true };
        server.Output.Write("before"u8);
        await Assert.ThrowsAsync<NotSupportedException>(async () => await server.WriteLentAsync([good.Memory, bad.Memory]));
        Assert.Equal((1, 1), (good.Pins, good.Unpins));
        server.Output.Write(" after"u8);
        await server.Output.FlushAsync();
        Same("before after"u8.ToArray(), await Exactly(client, 12));
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>A write that nobody awaited: its memory is let go with the connection at the latest.</summary>
    [UringFact]
    public async Task What_nobody_awaited_is_let_go_all_the_same()
    {
        (Socket client, RingConnection server) = await PairAsync();
        using Socket its = client;
        CountedMemory first = new(32 << 20), second = new(32 << 20);
        Task<long> taking = Drain(client);
#pragma warning disable CA2012 // the subject of the test
        _ = server.WriteLentAsync(first.Memory);
#pragma warning restore CA2012
        for (long end = Environment.TickCount64 + 20_000; server.BytesSent < first.Length; await Task.Delay(5))
            Assert.True(Environment.TickCount64 < end);
        await server.WriteLentAsync(second.Memory).AsTask().WaitAsync(s_guard);
        Assert.Equal((1, 1, 1, 1), (first.Pins, first.Unpins, second.Pins, second.Unpins));
#pragma warning disable CA2012
        _ = server.WriteLentAsync(second.Memory);
#pragma warning restore CA2012
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        Assert.Equal((2, 2), (second.Pins, second.Unpins));
        Assert.Equal(3L * first.Length, await taking);
    }

    // ---- What it costs -----------------------------------------------------------------------------------------

    /// <summary>No object for a write, however long it waits. Of a hundred pieces, those that say where each is go from the thread that writes to the ring that sends by the crate, and a crate of sixteen is an array.</summary>
    [UringTheory]
    [InlineData(1, 0)]
    [InlineData(100, 100 * 152 / 16)]
    public async Task A_write_allocates_nothing(int pieces, int crates)
    {
        const int Size = 2 << 20, Writes = 200;
        (Socket client, RingConnection server) = await PairAsync();
        using Socket _ = client;
        client.ReceiveTimeout = 20_000;
        var taker = new Thread(() =>
        {
            var buffer = new byte[512 * 1024];
            try
            {
                while (client.Receive(buffer) > 0)
                {
                }
            }
            catch (Exception e) when (e is SocketException or ObjectDisposedException)
            {
                // The test failed, and says why
            }
        });
        taker.Start();
        byte[] memory = GC.AllocateArray<byte>(Size, pinned: true);
        ReadOnlyMemory<byte>[] all = [.. Enumerable.Range(0, pieces).Select(p => (ReadOnlyMemory<byte>)System.Runtime.InteropServices.MemoryMarshal.CreateFromPinnedArray(memory, p * (Size / pieces), Size / pieces))];
        Task<long> measuring;
        using (ExecutionContext.SuppressFlow()) // the test's own context, which each wait would carry in an object
            measuring = Task.Run(Measure);
        long each = await measuring.WaitAsync(s_guard);
        Assert.True(each < crates + 150, $"{each} bytes for each write"); // what the test host does meanwhile is counted too
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);
        Assert.True(taker.Join(s_guard));

        async Task<long> Measure()
        {
            long least = long.MaxValue;
            for (int round = 0; round < 20 && least >= crates + 150; round++) // the first ones run code that is not optimized yet, which allocates
            {
                long before = GC.GetTotalAllocatedBytes(precise: true);
                for (int i = 0; i < Writes; i++)
                    await server.WriteLentAsync(all);
                least = Math.Min(least, (GC.GetTotalAllocatedBytes(precise: true) - before) / Writes);
            }

            return least;
        }
    }

    /// <summary>Memory that the application manages, and counts.</summary>
    private sealed class CountedMemory(int length) : MemoryManager<byte>
    {
        private readonly byte[] _bytes = GC.AllocateArray<byte>(length, pinned: true);
        private int _pins, _unpins;

        public int Length => length;

        public int Pins => Volatile.Read(ref _pins);

        public int Unpins => Volatile.Read(ref _unpins);

        public bool Refuses { get; init; }

        public override Span<byte> GetSpan() => _bytes;

        public override MemoryHandle Pin(int elementIndex = 0)
        {
            if (Refuses)
                throw new NotSupportedException();
            Interlocked.Increment(ref _pins);
            unsafe { return new MemoryHandle((void*)System.Runtime.InteropServices.Marshal.UnsafeAddrOfPinnedArrayElement(_bytes, elementIndex), pinnable: this); }
        }

        public override void Unpin() => Interlocked.Increment(ref _unpins);

        protected override void Dispose(bool disposing)
        {
        }
    }
}
