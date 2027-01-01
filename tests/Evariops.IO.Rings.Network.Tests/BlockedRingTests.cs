using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>
/// A piece of code that blocks on a ring, with a port of UDP there: the ring serves its sockets from inside that wait, and runs no other code of the application there, which would find itself in the middle of the first.
/// </summary>
[Collection("Alone")] // they hold a ring
public sealed class BlockedRingTests : IAsyncLifetime
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);
    private static readonly RingLocal<List<int>> s_ofRing = new(static () => []);

    private readonly RingPool _pool = new(new RingPoolOptions { Rings = 1 });
    private readonly Receiver _receiver = new();
    private readonly string _path = Path.Combine(AppContext.BaseDirectory, "blocked-" + Guid.NewGuid().ToString("N"));
    private IRingListener? _listener;
    private IRingDatagramEndpoint? _endpoint;
    private RingFile? _file;

    public Task InitializeAsync()
    {
        File.WriteAllBytes(_path, new byte[4096]);
        if (!RingTransport.IsAvailable(_pool))
            return Task.CompletedTask;
        var transport = new RingTransport(new RingTransportOptions { Pool = _pool });
        (_listener, _endpoint) = (transport.Listen(new IPEndPoint(IPAddress.Loopback, 0)), transport.Bind(new IPEndPoint(IPAddress.Loopback, 0), _receiver));
        _file = RingFile.Open(_path, buffered: true, pool: _pool);
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        _file?.Dispose();
        if (_listener is not null)
            await _listener.DisposeAsync();
        if (_endpoint is not null)
            await _endpoint.DisposeAsync();
        await _pool.DisposeAsync();
        File.Delete(_path);
    }

    /// <summary>Notes where it is called, and what it finds there.</summary>
    private sealed class Receiver : IRingDatagramReceiver
    {
        public readonly ConcurrentQueue<int> Came = new();
        public readonly object Gate = new();
        public int Inside, Ended;
        public volatile bool IsBlocked;
        public Action<RingDatagramPort, RingDatagramPath>? Does;

        void IRingDatagramReceiver.Receive(RingDatagramPort port, Span<byte> datagrams, int size, RingDatagramMark mark, in RingDatagramPath from)
        {
            if (IsBlocked)
                Interlocked.Increment(ref Inside);
            s_ofRing.Current!.Add(2);
            for (int at = 0; at < datagrams.Length; at += size)
                Came.Enqueue(BitConverter.ToInt32(datagrams[at..]));
            Does?.Invoke(port, from);
        }

        void IRingDatagramReceiver.EndReceive(RingDatagramPort port)
        {
            if (IsBlocked)
                Interlocked.Increment(ref Inside);
            Interlocked.Increment(ref Ended);
        }
    }

    /// <summary>Runs a piece of a request on the ring: code that waited for a file there has the context by which the ring is told that it blocks.</summary>
    private async Task OnRing(Action piece)
    {
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        client.Connect(_listener!.Address);
        IRingConnection server = (await _listener.AcceptAsync().AsTask().WaitAsync(s_guard))!;
        Task serving = ServeAsync();
        await Task.Delay(50); // it waits for the client: it goes on on the ring then
        client.Send(new byte[1]);
        await serving.WaitAsync(s_guard);
        await server.DisposeAsync().AsTask().WaitAsync(s_guard);

        async Task ServeAsync()
        {
            ReadResult read = await server.Input.ReadAsync();
            server.Input.AdvanceTo(read.Buffer.End);
            await _file!.ReadAsync(0, new byte[4096]);
            Assert.NotNull(RingThread.Current);
            Assert.IsType<RingRequestContext>(SynchronizationContext.Current);
            piece();
        }
    }

    private async Task Until(Func<bool> condition, string otherwise)
    {
        for (long end = Environment.TickCount64 + (long)s_guard.TotalMilliseconds; !condition(); await Task.Delay(5))
            Assert.True(Environment.TickCount64 < end, otherwise + "\n" + _pool.DebugState);
    }

    // It was given them on top of the request, in its lock, and wrote in the middle of what the request kept for its ring
    [UringTheory]
    [InlineData(5)]
    [InlineData(200)] // more than the port has buffers: the kernel is not asked for more until some are back, and keeps the rest
    public async Task Datagrams_wait_for_the_end_of_code_that_blocks(int count)
    {
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp) { SendBufferSize = 1 << 20 };
        client.Connect(_endpoint!.Address);
        client.Send(BitConverter.GetBytes(-1));
        await Until(() => !_receiver.Came.IsEmpty, "The port receives nothing");
        long turns = 0;
        await OnRing(() =>
        {
            lock (_receiver.Gate)
            {
                List<int> mine = s_ofRing.Current!;
                mine.Clear();
                mine.Add(1);
                _receiver.IsBlocked = true;
                long before = RingThread.Current!.Turns;
                Task.Run(() =>
                {
                    for (int i = 0; i < count; i++)
                    {
                        client.Send(BitConverter.GetBytes(i));
                        if (i % 20 == 0)
                            Thread.Sleep(1);
                    }

                    Thread.Sleep(100);
                }).Wait();
                turns = RingThread.Current!.Turns - before;
                _receiver.IsBlocked = false;
                Assert.Equal([1], mine);
            }
        });
        Assert.Equal(0, _receiver.Inside);
        Assert.InRange(turns, 0, 20 * count + 1000); // it does not ask the kernel again and again for what there is no room for
        await Until(() => _receiver.Came.Count == count + 1, $"Only {_receiver.Came.Count} came"); // none is lost, nor comes twice
        Assert.Equal([-1, .. Enumerable.Range(0, count)], _receiver.Came);
        await Until(() => _receiver.Ended > 0, "It is not told that all has come");

        client.Send(BitConverter.GetBytes(count));
        await Until(() => _receiver.Came.Count == count + 2, "The port receives no more");
    }

    [UringFact]
    public async Task Code_that_blocks_may_wait_for_the_end_of_the_port()
    {
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        client.Connect(_endpoint!.Address);
        await OnRing(() =>
        {
            _receiver.IsBlocked = true;
            Task.Run(async () =>
            {
                for (int i = 0; i < 10; i++)
                    await client.SendAsync(BitConverter.GetBytes(i));
                await Task.Delay(50);
                await _endpoint.DisposeAsync();
            }).WaitAsync(s_guard).Wait();
            _receiver.IsBlocked = false;
        });
        Assert.Equal(0, _receiver.Inside);
    }

    private sealed class Given(Action disposed) : IMemoryOwner<byte>
    {
        public Memory<byte> Memory { get; } = new byte[100];

        public void Dispose() => disposed();
    }

    // What disposes of the memory of a datagram that left is the application's too: it may take a lock that the blocked code has
    [UringFact]
    public async Task Memory_that_left_is_disposed_of_elsewhere_while_code_blocks()
    {
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        client.Connect(_endpoint!.Address);
        RingDatagramPort? port = null;
        RingDatagramPath path = default;
        _receiver.Does = (p, from) => (path, port) = (from, p);
        client.Send(new byte[4]);
        await Until(() => port is not null, "The port receives nothing");
        int on = 0, ring = -1, disposed = 0;
        await OnRing(() =>
        {
            ring = Environment.CurrentManagedThreadId;
            for (int i = 0; i < 3; i++)
                port!.Send(new Given(Disposed), 100, 100, path, RingDatagramMark.None); // it leaves with the batch: once the code waits
            SpinWait.SpinUntil(() => false, 1);
            Task.Delay(100).Wait();
            Assert.NotEqual(ring, on);
        });
        await Until(() => Volatile.Read(ref disposed) == 3, $"{disposed} of 3 were disposed of");

        void Disposed() // on three threads of the thread pool at once
        {
            Volatile.Write(ref on, Environment.CurrentManagedThreadId);
            Interlocked.Increment(ref disposed);
        }
    }

    // It was set aside as it came due, and ran as the same code blocked once more: on the same thread, it entered the lock a second time
    [UringFact]
    public async Task An_alarm_waits_for_the_end_of_code_that_blocks_twice()
    {
        bool rang = false;
        await OnRing(() =>
        {
            lock (_receiver.Gate)
            {
                Assert.NotNull(RingAlarm.TrySet(TimeSpan.FromMilliseconds(5), _ => Volatile.Write(ref rang, true)));
                for (int i = 0; i < 3; i++)
                {
                    Task.Delay(30).Wait();
                    Assert.False(rang);
                }
            }
        });
        await Until(() => Volatile.Read(ref rang), "It never rang");
    }

    /// <summary>It came due while its code blocked, and that code puts it off before it could run: it runs once, at its new time.</summary>
    [UringFact]
    public async Task An_alarm_that_came_due_in_code_that_blocks_can_still_be_put_off()
    {
        var rang = new List<long>();
        long again = 0;
        await OnRing(() =>
        {
            RingAlarm alarm = RingAlarm.TrySet(TimeSpan.FromMilliseconds(5), _ => rang.Add(Environment.TickCount64))!;
            Task.Delay(30).Wait();
            again = Environment.TickCount64;
            Assert.True(alarm.TrySetAgain(TimeSpan.FromMilliseconds(200)));
        });
        await Until(() => Volatile.Read(ref rang).Count > 0, "It never rang");
        await Task.Delay(50);
        Assert.InRange(Assert.Single(rang) - again, 190, 5000);
    }

    // The ring waits for a second before it gives up what its code holds, and found that to do as it woke: this was counted as a wake-up that was lost
    [UringFact]
    public async Task What_a_ring_does_for_the_time_that_has_passed_is_no_wake_up_that_was_lost()
    {
        using var blocks = new ManualResetEventSlim();
        Task serving = OnRing(() =>
        {
            blocks.Set();
            Task.Delay(2500).Wait();
        });
        Assert.True(blocks.Wait(s_guard));
        RingThread ring = Assert.Single(_pool.CodeRings);
        await _pool.DisposeAsync().AsTask().WaitAsync(s_guard);
        await serving.ContinueWith(static t => t.Exception, TaskScheduler.Default).WaitAsync(s_guard); // its connection was cut
        Assert.Equal(0, ring.WaitTimeouts);
    }

    // The gate by which the tests would see the next such fault
    [UringFact]
    public async Task No_other_code_may_enter_a_ring_where_code_blocks()
    {
        InvalidOperationException? refused = null;
        await OnRing(() =>
        {
            RingThread ring = RingThread.Current!;
            Assert.True(ring.TryPost(new OnRingWhileBlocked(() => refused = Assert.Throws<InvalidOperationException>(() => ring.EnterCode(this)))));
            Task.Delay(50).Wait();
        });
        Assert.Contains(nameof(BlockedRingTests), refused!.Message, StringComparison.Ordinal);
    }

    private sealed class OnRingWhileBlocked(Action what) : RingWorkItem
    {
        public override void Execute() => what();
    }
}
