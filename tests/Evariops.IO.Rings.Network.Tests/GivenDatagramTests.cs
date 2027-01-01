using System.Buffers;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>
/// Datagrams that leave from memory that the application gives: it comes back once, whatever became of them, and not before the kernel has read it. A second time would give it to two clients at once.
/// </summary>
[Collection("Alone")] // the kernel refuses to everybody
public sealed class GivenDatagramTests : IAsyncLifetime
{
    private const int EPERM = 1, EIO = 5, EAGAIN = 11;
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);
    private readonly RingPool _pool = new(new RingPoolOptions { Rings = 1 });
    private readonly ConcurrentQueue<Exception> _failures = new();

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        RaceWindow.CallHook = null;
        RaceWindow.AnswerHook = null;
        RaceWindow.RefusesHook = null;
        await _pool.DisposeAsync();
    }

    /// <summary>Memory that a server rents: once back, it is another client's, who writes over it at once.</summary>
    private sealed class Rented(byte[] bytes) : IMemoryOwner<byte>
    {
        private int _disposed;

        public int Disposed => Volatile.Read(ref _disposed);

        public Action? Disposing { get; init; }

        public Memory<byte> Memory => bytes;

        public void Dispose()
        {
            Interlocked.Increment(ref _disposed);
            bytes.AsSpan().Fill(0xDD);
            Disposing?.Invoke();
        }
    }

    /// <summary>What a ring does, unless it stops before.</summary>
    private sealed class Item(Action act, TaskCompletionSource done) : RingWorkItem
    {
        public override void Execute() => act();

        internal override void Refuse() => done.SetCanceled();
    }

    /// <summary>A port, and a client that it can answer to.</summary>
    private sealed class Pair : IRingDatagramReceiver, IAsyncDisposable
    {
        private readonly TaskCompletionSource _came = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public IRingDatagramEndpoint Endpoint = null!;
        public RingDatagramPort Port = null!;
        public RingDatagramPath To;
        public readonly Socket Client = new(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp) { ReceiveBufferSize = 4 << 20, SendBufferSize = 4 << 20 };

        private RingPool _pool = null!;

        public static async Task<Pair> Make(RingTransportOptions options)
        {
            var made = new Pair { _pool = options.Pool! };
            made.Endpoint = new RingTransport(options).Bind(new IPEndPoint(IPAddress.Loopback, 0), made);
            made.Client.Connect(made.Endpoint.Address);
            made.Client.Send(new byte[1]);
            await made._came.Task.WaitAsync(s_guard);
            return made;
        }

        void IRingDatagramReceiver.Receive(RingDatagramPort port, Span<byte> datagrams, int size, RingDatagramMark mark, in RingDatagramPath from)
        {
            (Port, To) = (port, from);
            _came.TrySetResult();
        }

        void IRingDatagramReceiver.EndReceive(RingDatagramPort port)
        {
        }

        /// <summary>On the ring's thread, or on one that is not.</summary>
        public Task Does(bool onRing, Action act)
        {
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            void Act()
            {
                try
                {
                    act();
                    done.SetResult();
                }
                catch (Exception e)
                {
                    done.SetException(e);
                }
            }

            if (onRing)
                _pool.CodeRing(0).Post(new Item(Act, done));
            else
                ThreadPool.UnsafeQueueUserWorkItem(_ => Act(), null);
            return done.Task.WaitAsync(s_guard);
        }

        public async Task<byte[]> Receives()
        {
            var bytes = new byte[70_000];
            using var late = new CancellationTokenSource(s_guard);
            return bytes[..await Client.ReceiveAsync(bytes, late.Token)];
        }

        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            await Endpoint.DisposeAsync();
        }
    }

    private Task<Pair> Make() => Pair.Make(new RingTransportOptions { Pool = _pool, MaxDatagramPorts = 1, Failed = _failures.Enqueue });

    private static async Task Until(Func<bool> condition, string otherwise)
    {
        for (long end = Environment.TickCount64 + (long)s_guard.TotalMilliseconds; !condition(); await Task.Delay(1))
            Assert.True(Environment.TickCount64 < end, otherwise);
    }

    /// <summary>Back once, and still so a little later.</summary>
    private static async Task IsBackOnce(params Rented[] given)
    {
        await Until(() => given.All(static g => g.Disposed > 0), "It never comes back");
        await Task.Delay(20);
        Assert.All(given, static g => Assert.Equal(1, g.Disposed));
    }

    /// <summary>What is behind the length that is told may be of anybody: it is not sent.</summary>
    [UringTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task They_leave_from_the_memory_that_is_given(bool onRing)
    {
        await using Pair pair = await Make();
        var given = new Rented([.. Enumerable.Range(0, 2500).Select(static i => (byte)(i % 251)), .. Enumerable.Repeat((byte)0xEE, 5000)]);
        await pair.Does(onRing, () => pair.Port.Send(given, 2500, 1000, pair.To, RingDatagramMark.None));
        foreach ((int at, int length) in new[] { (0, 1000), (1000, 1000), (2000, 500) })
            Assert.Equal(Enumerable.Range(at, length).Select(static i => (byte)(i % 251)), await pair.Receives());
        await IsBackOnce(given);
        Assert.Equal(0, pair.Client.Available);
        Assert.Empty(_failures);
    }

    /// <summary>Hundreds at once, whose memory is written over as soon as it is back: the kernel read each before that. Some leave together, some one by one, some once the socket has room again.</summary>
    [UringTheory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task None_comes_back_before_it_was_read(bool onRing, bool isTogether)
    {
        const int Rounds = 30, AtOnce = 40, Size = 500;
        await using Pair pair = await Make();
        pair.Port.SendsTogether = isTogether;
        int calls = 0;
        if (isTogether) // one by one, those that find no room are lost
            RaceWindow.CallHook = () => Interlocked.Increment(ref calls) % 7 == 0 ? EAGAIN : 0; // what another thread sends goes to the ring now and then
        var all = new List<Rented>();
        for (int round = 0; round < Rounds; round++)
        {
            Rented[] given = [.. Enumerable.Range(0, AtOnce).Select(i => new Rented([.. Enumerable.Repeat((byte)(1 + i), Size * (1 + i % 5))]))];
            all.AddRange(given);
            await pair.Does(onRing, () =>
            {
                foreach (Rented one in given)
                    pair.Port.Send(one, one.Memory.Length, Size, pair.To, RingDatagramMark.None);
            });
            var came = new int[AtOnce];
            for (int i = 0; i < given.Sum(static g => g.Memory.Length / Size); i++)
            {
                byte[] datagram = await pair.Receives();
                Assert.Equal(Size, datagram.Length);
                Assert.Equal(-1, datagram.AsSpan().IndexOfAnyExcept(datagram[0]));
                came[datagram[0] - 1]++; // 0xDD would be out of there
            }

            Assert.Equal(Enumerable.Range(0, AtOnce).Select(static i => 1 + i % 5), came);
        }

        await IsBackOnce([.. all]);
        Assert.Empty(_failures);
    }

    /// <summary>What is asked makes no sense: it is said, and the memory comes back all the same. Whoever gave it does not have to know.</summary>
    [UringFact]
    public async Task It_comes_back_when_what_is_asked_makes_no_sense()
    {
        await using Pair pair = await Make();
        foreach ((int length, int size, bool toNobody) in new[] { (-1, 100, false), (1001, 100, false), (100, 0, false), (100, -5, false), (100, 100, true) })
        {
            var given = new Rented(new byte[1000]);
            Assert.ThrowsAny<ArgumentException>(() => pair.Port.Send(given, length, size, toNobody ? default : pair.To, RingDatagramMark.None));
            await IsBackOnce(given);
        }

        var large = new Rented(new byte[100_000]);
        Assert.Throws<ArgumentOutOfRangeException>(() => pair.Port.Send(large, 65_537, 1000, pair.To, RingDatagramMark.None));
        await IsBackOnce(large);
        Assert.Throws<ArgumentNullException>(() => pair.Port.Send(null!, 1, 1, pair.To, RingDatagramMark.None));
        Assert.Throws<ArgumentException>(() => pair.Port.Send(new byte[5], 5, default));
        Assert.Equal(0, pair.Client.Available);
    }

    /// <summary>The kernel refuses them, at once or later, or takes them one by one only.</summary>
    [UringTheory]
    [InlineData(false, EPERM)]
    [InlineData(false, EIO)] // it cuts none: they leave one by one
    [InlineData(true, EPERM)]
    [InlineData(true, EIO)]
    [InlineData(true, 0)] // it has no room for the operation
    public async Task It_comes_back_when_the_kernel_refuses(bool onRing, int error)
    {
        await using Pair pair = await Make();
        int refused = 0;
        if (!onRing)
            RaceWindow.CallHook = () => Interlocked.Increment(ref refused) == 1 ? error : 0;
        else if (error == 0)
            RaceWindow.RefusesHook = op => op == StreamOp.Send && Interlocked.Increment(ref refused) == 1;
        else
            RaceWindow.AnswerHook = (op, result, _) => op == StreamOp.Send && Interlocked.Increment(ref refused) == 1 ? -error : result;
        Rented first = new(new byte[3000]), second = new([.. Enumerable.Repeat((byte)5, 700)]);
        await pair.Does(onRing, () => pair.Port.Send(first, 3000, 1000, pair.To, RingDatagramMark.None));
        await IsBackOnce(first);
        await pair.Does(onRing, () => pair.Port.Send(second, 700, 1000, pair.To, RingDatagramMark.None));
        await IsBackOnce(second);
        byte[] came;
        do
            came = await pair.Receives(); // the first ones too, if they left after all
        while (came is [0, ..]);
        Assert.Equal((700, 5), (came.Length, came[0]));
        Assert.True(refused > 0, "Nothing was refused: this test says nothing");
    }

    /// <summary>Through a card that cuts none, the socket is full after some of them: the ring waits for room with the next one, and the others leave behind it.</summary>
    [UringTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Those_that_leave_one_by_one_wait_for_room_too(bool onRing)
    {
        await using Pair pair = await Make();
        pair.Port.SendsTogether = false;
        int calls = 0;
        RaceWindow.CallHook = () => Interlocked.Increment(ref calls) is 3 or 5 ? EAGAIN : 0;
        var given = new Rented([.. Enumerable.Range(0, 7500).Select(static i => (byte)(i % 251))]);
        await pair.Does(onRing, () => pair.Port.Send(given, 7500, 1000, pair.To, RingDatagramMark.None));
        for (int at = 0; at < 7500; at += 1000)
            Assert.Equal(Enumerable.Range(at, Math.Min(1000, 7500 - at)).Select(static i => (byte)(i % 251)), await pair.Receives());
        await IsBackOnce(given);
        Assert.Equal(8, calls); // one for each: the third and the fifth then left by the ring
        Assert.Equal(0, _pool.CodeRing(0).DatagramsNotSent);
    }

    // ---- Those that are not given ------------------------------------------------------------------------------

    /// <summary>They leave from where they are, or not at all: when the socket is full, whoever sends is told how many did, and nothing of the others leaves later.</summary>
    [UringTheory]
    [InlineData(true, 500, true, 1, 0)]
    [InlineData(false, 500, true, 1, 0)]
    [InlineData(true, 4500, true, 1, 0)] // together
    [InlineData(false, 4500, true, 1, 0)]
    [InlineData(true, 4500, false, 1, 0)] // one by one
    [InlineData(true, 4500, false, 3, 2000)]
    [InlineData(false, 4500, false, 5, 4000)]
    [InlineData(false, 4500, false, 6, 4500)] // there was room
    public async Task What_finds_no_room_is_the_callers(bool onRing, int length, bool together, int full, int expected)
    {
        await using Pair pair = await Make();
        pair.Port.SendsTogether = together;
        byte[] bytes = [.. Enumerable.Range(0, length).Select(static i => (byte)(i % 251))];
        int calls = 0, left = -1;
        await pair.Does(onRing, () =>
        {
            RaceWindow.CallHook = () => ++calls == full ? EAGAIN : 0;
            left = pair.Port.Send(bytes, 1000, pair.To);
            RaceWindow.CallHook = null;
            bytes.AsSpan().Fill(0xDD); // they are the caller's again
        });
        Assert.Equal(expected, left);
        for (int at = 0; at < left; at += 1000)
            Assert.Equal(Enumerable.Range(at, Math.Min(1000, length - at)).Select(static i => (byte)(i % 251)), await pair.Receives());
        await Task.Delay(30);
        Assert.Equal(0, pair.Client.Available);
        Assert.Equal(0, _pool.CodeRing(0).DatagramsNotSent); // nothing is lost: the caller has it
        Assert.Equal(0, pair.Port.RoomsKept);
    }

    /// <summary>What the network refuses has left, as far as its sender is concerned, and is counted among what was lost. So is what is sent once the port has ended.</summary>
    [UringTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task What_is_refused_is_lost_and_counted(bool onRing)
    {
        await using Pair pair = await Make();
        RingThread ring = _pool.CodeRing(0);
        var bytes = new byte[2500];
        int left = 0;
        await pair.Does(onRing, () =>
        {
            RaceWindow.CallHook = static () => EPERM;
            left = pair.Port.Send(bytes, 1000, pair.To);
            RaceWindow.CallHook = null;
        });
        Assert.Equal((2500, 3), (left, ring.DatagramsNotSent));
        await pair.Endpoint.DisposeAsync();
        await pair.Does(onRing, () => left = pair.Port.Send(bytes.AsSpan(0, 100), 1000, pair.To));
        Assert.Equal((100, 4), (left, ring.DatagramsNotSent));
    }

    /// <summary>The address is let go, or the pool is disposed, with hundreds on their way, then more that nobody will send.</summary>
    [UringTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task It_comes_back_when_the_port_ends(bool withThePool)
    {
        for (int round = 0; round < 20; round++)
        {
            await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
            await using Pair pair = await Pair.Make(new RingTransportOptions { Pool = pool, MaxDatagramPorts = 1, Failed = _failures.Enqueue });
            Rented[] given = [.. Enumerable.Range(0, 300).Select(static _ => new Rented(new byte[1200]))];
            Task sends = pair.Does(onRing: round % 2 == 0, () => Array.ForEach(given[..200], g => pair.Port.Send(g, 1200, 1200, pair.To, RingDatagramMark.None)));
            if (round % 4 < 2)
                await sends;
            if (withThePool)
                await pool.DisposeAsync().AsTask().WaitAsync(s_guard);
            else
                await pair.Endpoint.DisposeAsync().AsTask().WaitAsync(s_guard);
            try
            {
                await sends;
            }
            catch (OperationCanceledException) when (withThePool && round % 2 == 0)
            {
                continue; // the ring stopped before it was asked: nothing was given
            }

            Array.ForEach(given[200..], g => pair.Port.Send(g, 1200, 1200, pair.To, RingDatagramMark.None)); // after the end
            await IsBackOnce(given);
        }

        Assert.Empty(_failures);
    }

    /// <summary>The address is let go right behind them, on their ring, which has not handed them to the kernel yet: it ends once it has read them all.</summary>
    [UringFact]
    public async Task A_port_ends_after_what_was_given_to_it()
    {
        for (int round = 0; round < 20; round++)
        {
            await using Pair pair = await Make();
            Rented[] given = [.. Enumerable.Range(0, 100).Select(static _ => new Rented(new byte[1200]))];
            await pair.Does(onRing: true, () =>
            {
                Array.ForEach(given, g => pair.Port.Send(g, 1200, 1200, pair.To, RingDatagramMark.None));
                _ = pair.Endpoint.DisposeAsync().AsTask();
            });
            await pair.Endpoint.DisposeAsync().AsTask().WaitAsync(s_guard);
            Assert.All(given, static g => Assert.Equal(1, g.Disposed)); // by then, and not later
            await IsBackOnce(given);
        }

        Assert.Empty(_failures);
    }

    /// <summary>The memory is the application's, and so is what it does as it comes back: the server is told, and the ring goes on.</summary>
    [UringTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task What_fails_as_it_comes_back_is_told(bool onRing)
    {
        await using Pair pair = await Make();
        var fails = new Rented(new byte[100]) { Disposing = static () => throw new FormatException("mine") };
        await pair.Does(onRing, () => pair.Port.Send(fails, 100, 100, pair.To, RingDatagramMark.None));
        Assert.Equal(100, (await pair.Receives()).Length);
        await Until(() => !_failures.IsEmpty, "Nobody is told");
        Assert.IsType<FormatException>(Assert.Single(_failures));
        var next = new Rented(new byte[200]);
        await pair.Does(onRing, () => pair.Port.Send(next, 200, 200, pair.To, RingDatagramMark.None));
        Assert.Equal(200, (await pair.Receives()).Length);
        await IsBackOnce(fails, next);
    }

    /// <summary>Nothing is made for a send, but what the application makes.</summary>
    [UringTheory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task It_makes_no_object(bool onRing, bool isGiven)
    {
        const int Count = 5_000;
        await using Pair pair = await Make();
        using var given = new CountedMemory(1200); // which the application pins by itself
        long allocated = 0;
        for (int round = 0; round < 3; round++)
        {
            await pair.Does(onRing, () =>
            {
                long before = GC.GetAllocatedBytesForCurrentThread();
                for (int i = 0; i < Count; i++)
                {
                    if (isGiven)
                        pair.Port.Send(given, 1200, 1200, pair.To, RingDatagramMark.None);
                    else
                        pair.Port.Send(given.Memory.Span, 1200, pair.To);
                }

                allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            });
            await Until(() => given.Unpins == given.Pins, "Some are pinned still");
        }

        Assert.InRange(allocated / Count, 0, 1);
        Assert.Equal(isGiven ? 3 * Count : 0, given.Pins);
    }
}
