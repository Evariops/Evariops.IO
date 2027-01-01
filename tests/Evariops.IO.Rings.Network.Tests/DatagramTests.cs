using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>Datagrams at an address of UDP, received and sent by the rings, and .NET's sockets at the other end.</summary>
public sealed class DatagramTests
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);

    /// <summary>Gives back what comes, or does what a test wants.</summary>
    private sealed class Receiver : IRingDatagramReceiver
    {
        public readonly ConcurrentQueue<(RingDatagramPort Port, byte[] Bytes, int Size, RingDatagramPath From)> Came = new();
        public readonly ConcurrentQueue<RingDatagramMark> Marks = new();
        public int Ended;

        public Action<RingDatagramPort, byte[], int, RingDatagramPath> Does { get; init; } = static (port, bytes, size, from) => Answer(port, bytes, size, from);

        public static void Answer(RingDatagramPort port, byte[] bytes, int size, in RingDatagramPath to) => port.Send(bytes, size, to);

        void IRingDatagramReceiver.Receive(RingDatagramPort port, Span<byte> datagrams, int size, RingDatagramMark mark, in RingDatagramPath from)
        {
            Marks.Enqueue(mark);
            byte[] bytes = datagrams.ToArray();
            datagrams.Clear(); // it is ours for that long
            Came.Enqueue((port, bytes, size, from));
            Does(port, bytes, size, from);
        }

        void IRingDatagramReceiver.EndReceive(RingDatagramPort port) => Interlocked.Increment(ref Ended);
    }

    private static IRingDatagramEndpoint Bind(IRingDatagramReceiver receiver, IPAddress? address = null, RingTransportOptions? options = null) =>
        new RingTransport(options).Bind(new IPEndPoint(address ?? IPAddress.Loopback, 0), receiver);

    /// <summary>A socket that hears from that address alone.</summary>
    private static Socket Connect(IPAddress address, int port)
    {
        var client = new Socket(address.AddressFamily, SocketType.Dgram, ProtocolType.Udp) { ReceiveBufferSize = 4 * 1024 * 1024, SendBufferSize = 4 * 1024 * 1024 };
        client.Connect(address, port);
        return client;
    }

    private static byte[] Bytes(int length)
    {
        var bytes = new byte[length];
        new Random(length).NextBytes(bytes);
        return bytes;
    }

    private static async Task<byte[]> ReceiveAsync(Socket client)
    {
        var bytes = new byte[70_000];
        using var late = new CancellationTokenSource(s_guard);
        return bytes[..await client.ReceiveAsync(bytes, late.Token)];
    }

    private static void LetSeveralLeave(Socket client, short size) => client.SetRawSocketOption(17, 103, BitConverter.GetBytes((int)size)); // UDP_SEGMENT

    [UringFact]
    public async Task A_datagram_comes_back()
    {
        var receiver = new Receiver();
        await using IRingDatagramEndpoint endpoint = Bind(receiver);
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        foreach (int length in (int[])[1, 100, 1200, 9000, 65_507])
        {
            byte[] sent = Bytes(length);
            await client.SendAsync(sent);
            Assert.Equal(sent, await ReceiveAsync(client));
            Assert.True(receiver.Came.TryDequeue(out (RingDatagramPort Port, byte[] Bytes, int Size, RingDatagramPath From) came));
            Assert.Equal(client.LocalEndPoint, came.From.RemoteAddress);
            Assert.Equal(((IPEndPoint)client.LocalEndPoint!).Serialize().Buffer.Span[..16], came.From.Remote);
            Assert.Null(came.From.LocalAddress); // there is one, which the endpoint tells
            Assert.Equal(length, came.Size);
        }

        Assert.InRange(receiver.Ended, 4, 5);
    }

    /// <summary>Keeps all that comes, for a test to read and to give back.</summary>
    private sealed class Keeper : IRingDatagramReceiver
    {
        public readonly ConcurrentQueue<IMemoryOwner<byte>?> Kept = new();
        public readonly ConcurrentQueue<Exception> Refused = new();
        public RingDatagramPort? Port;
        public bool TriesAgain;

        void IRingDatagramReceiver.Receive(RingDatagramPort port, Span<byte> datagrams, int size, RingDatagramMark mark, in RingDatagramPath from)
        {
            Port = port;
            IMemoryOwner<byte>? kept = port.TryKeep();
            if (kept is not null && !Unsafe.AreSame(ref kept.Memory.Span[0], ref datagrams[0]))
                Refused.Enqueue(new InvalidOperationException("It was copied."));
            if (TriesAgain)
                Refuses(() => port.TryKeep());
            Kept.Enqueue(kept);
        }

        void IRingDatagramReceiver.EndReceive(RingDatagramPort port)
        {
            if (TriesAgain)
                Refuses(() => port.TryKeep());
        }

        public void Refuses(Action action) => Refused.Enqueue(Record.Exception(action)!);

        public async Task<IMemoryOwner<byte>?> NextAsync()
        {
            for (long end = Stopwatch.GetTimestamp() + (long)(s_guard.TotalSeconds * Stopwatch.Frequency); ; await Task.Delay(1))
            {
                if (Kept.TryDequeue(out IMemoryOwner<byte>? one))
                    return one;
                Assert.True(Stopwatch.GetTimestamp() < end);
            }
        }
    }

    private static byte[] Numbered(int number) => [.. BitConverter.GetBytes(number), .. Bytes(50 + number % 1000)];

    private static byte[] ArrayOf(IMemoryOwner<byte> kept) => System.Runtime.InteropServices.MemoryMarshal.TryGetArray(kept.Memory, out ArraySegment<byte> segment) ? segment.Array! : throw new InvalidOperationException();

    /// <summary>What a receiver keeps stays as it came, where it came, while the ring receives much more than it has buffers; and serves again once it is given back, by any thread.</summary>
    [UringFact]
    public async Task What_is_kept_stays_as_it_came()
    {
        var receiver = new Keeper();
        await using IRingDatagramEndpoint endpoint = Bind(receiver);
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        var arrays = new HashSet<byte[]>();
        for (int round = 0; round < 10; round++)
        {
            var kept = new List<IMemoryOwner<byte>>();
            for (int i = 0; i < 100; i++)
            {
                await client.SendAsync(Numbered(100 * round + i));
                kept.Add((await receiver.NextAsync())!);
            }

            for (int i = 0; i < 100; i++)
                Assert.Equal(Numbered(100 * round + i), kept[i].Memory.ToArray());
            Assert.Equal(100, kept.Select(ArrayOf).Distinct().Count());
            arrays.UnionWith(kept.Select(ArrayOf));
            Parallel.ForEach(kept, static one => one.Dispose());
            Assert.Throws<ObjectDisposedException>(() => kept[0].Memory);
        }

        Assert.Empty(receiver.Refused);
        Assert.InRange(arrays.Count, 100, 150); // those serve again, and the 32 that the kernel has go round with them. Past 32, each was made anew, and brought a full collection nearer
        RingDatagramPort port = receiver.Port!;
        await port.LetGoAsync().WaitAsync(s_guard); // as many were kept since the last look
        Assert.True(port.HasSpareBuffers);
        await port.LetGoAsync().WaitAsync(s_guard);
        Assert.False(port.HasSpareBuffers);
    }

    /// <summary>There is a bound to what is kept, and room again as soon as some of it is given back. Who gives the same back twice frees nothing of anybody else.</summary>
    [UringFact]
    public async Task No_more_than_so_many_are_kept()
    {
        var receiver = new Keeper();
        await using IRingDatagramEndpoint endpoint = Bind(receiver);
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        var kept = new List<IMemoryOwner<byte>>();
        for (int i = 0; i < DatagramBuffers.MostKept; i++)
        {
            await client.SendAsync(Numbered(i));
            kept.Add((await receiver.NextAsync())!);
        }

        for (int i = 0; i < 2; i++)
        {
            await client.SendAsync(Numbered(0));
            Assert.Null(await receiver.NextAsync());
        }

        kept[0].Dispose();
        await client.SendAsync(Numbered(1000));
        IMemoryOwner<byte>? next = await receiver.NextAsync();
        Assert.Equal(Numbered(1000), next!.Memory.ToArray());
        kept[0].Dispose();
        await client.SendAsync(Numbered(1001));
        Assert.Null(await receiver.NextAsync());
        Assert.Equal(Numbered(1000), next.Memory.ToArray());
    }

    [UringFact]
    public async Task It_is_kept_while_it_is_given_and_once()
    {
        var receiver = new Keeper { TriesAgain = true };
        IMemoryOwner<byte>? kept;
        await using (IRingDatagramEndpoint endpoint = Bind(receiver))
        {
            using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
            await client.SendAsync(Numbered(7));
            kept = await receiver.NextAsync();
            receiver.Refuses(() => receiver.Port!.TryKeep());
        }

        Assert.Equal(3, receiver.Refused.Count); // again, once all was given, and by another thread
        Assert.All(receiver.Refused, static e => Assert.IsType<InvalidOperationException>(e));
        Assert.Equal(Numbered(7), kept!.Memory.ToArray()); // the endpoint is over, and its memory is not
        kept.Dispose();
        kept.Dispose();
    }

    /// <summary>What a receiver finds out after the moment that it is told was so when it was asked.</summary>
    [UringFact]
    public async Task A_datagram_had_come_by_the_moment_that_is_told()
    {
        var told = new ConcurrentQueue<(long CameBefore, long Given)>();
        var receiver = new Receiver
        {
            Does = (port, bytes, size, from) =>
            {
                told.Enqueue((port.CameBefore, Stopwatch.GetTimestamp()));
                Receiver.Answer(port, bytes, size, from);
            },
        };
        await using IRingDatagramEndpoint endpoint = Bind(receiver);
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        for (int i = 0; i < 200; i++)
        {
            long sent = Stopwatch.GetTimestamp();
            await client.SendAsync(Bytes(10));
            await ReceiveAsync(client);
            Assert.True(told.TryDequeue(out (long CameBefore, long Given) one));
            Assert.InRange(one.CameBefore, sent, one.Given);
        }
    }

    /// <summary>What a protocol has to do by a time is done by the ring that receives, and by no other thread; nobody else may ask it for that.</summary>
    [UringFact]
    public async Task A_receiver_is_called_later_by_its_ring()
    {
        var rang = new ConcurrentQueue<(int Thread, TimeSpan After, string What)>();
        int receives = 0;
        var receiver = new Receiver
        {
            Does = (port, bytes, size, from) =>
            {
                receives = Environment.CurrentManagedThreadId;
                long set = Stopwatch.GetTimestamp();
                void Ring(object? what) => rang.Enqueue((Environment.CurrentManagedThreadId, Stopwatch.GetElapsedTime(set), (string)what!));
                Assert.NotNull(port.TrySetAlarm(TimeSpan.FromMilliseconds(30), Ring, "later"));
                Assert.NotNull(port.TrySetAlarm(TimeSpan.FromMilliseconds(10), Ring, "sooner"));
                Assert.True(port.TrySetAlarm(TimeSpan.FromMilliseconds(20), Ring, "never")!.Cancel());
                Receiver.Answer(port, bytes, size, from);
            },
        };
        await using IRingDatagramEndpoint endpoint = Bind(receiver);
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        await client.SendAsync(Bytes(10));
        await ReceiveAsync(client);
        for (int i = 0; i < 5000 && rang.Count < 2; i++)
            await Task.Delay(1);
        Assert.Equal(["sooner", "later"], rang.Select(static r => r.What));
        Assert.All(rang, r => Assert.Equal(receives, r.Thread));
        Assert.True(rang.First().After >= TimeSpan.FromMilliseconds(10) && rang.Last().After >= TimeSpan.FromMilliseconds(30));
        RingDatagramPort port = receiver.Came.First().Port;
        Assert.Null(port.TrySetAlarm(TimeSpan.Zero, static _ => Assert.Fail("It is not on the ring.")));
    }

    /// <summary>What a receiver has to serve may be the application's: it runs on the ring behind what the ring has at hand, asked from wherever, and by the thread pool once the ring has stopped.</summary>
    [UringFact]
    public async Task A_receiver_has_its_requests_served_by_the_ring()
    {
        var served = new ConcurrentQueue<(int Thread, bool IsPool, bool IsInside)>();
        int receives = 0;
        bool isReceiving = false;
        void Serve(object? state) => served.Enqueue((Environment.CurrentManagedThreadId, Thread.CurrentThread.IsThreadPoolThread, Volatile.Read(ref isReceiving)));
        var receiver = new Receiver
        {
            Does = (port, bytes, size, from) =>
            {
                receives = Environment.CurrentManagedThreadId;
                Volatile.Write(ref isReceiving, true);
                port.Serve(Serve);
                Volatile.Write(ref isReceiving, false);
                Receiver.Answer(port, bytes, size, from);
            },
        };
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 }); // its own: a shared ring that another test has held serves nothing for a time
        IRingDatagramEndpoint endpoint = Bind(receiver, options: new RingTransportOptions { Pool = pool });
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        await client.SendAsync(Bytes(10));
        await ReceiveAsync(client);
        RingDatagramPort port = receiver.Came.First().Port;
        await ServedAsync(1);
        port.Serve(Serve);
        await ServedAsync(2);
        Assert.All(served, s => Assert.Equal((receives, false, false), s));
        await endpoint.DisposeAsync();
        port.Serve(Serve);
        await ServedAsync(3);

        async Task ServedAsync(int count)
        {
            for (int i = 0; i < 5000 && served.Count < count; i++)
                await Task.Delay(1);
            Assert.Equal(count, served.Count);
        }
    }

    /// <summary>A piece that holds the ring, as it should not, has those that follow run by the thread pool: the ring receives and sends again, and for how long it was held is paid back before it runs any.</summary>
    [UringFact]
    public async Task What_follows_a_piece_that_held_the_ring_runs_elsewhere()
    {
        var ran = new ConcurrentQueue<bool>();
        var receiver = new Receiver
        {
            Does = (port, bytes, size, from) =>
            {
                if (bytes.Length == 1)
                    port.Serve(static _ => Thread.Sleep(100));
                else
                    port.Serve(_ => ran.Enqueue(Thread.CurrentThread.IsThreadPoolThread));
                Receiver.Answer(port, bytes, size, from);
            },
        };
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 }); // its own: what it holds here is not to serve another test
        await using IRingDatagramEndpoint endpoint = Bind(receiver, options: new RingTransportOptions { Pool = pool });
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        await client.SendAsync(Bytes(1));
        await ReceiveAsync(client);
        for (int i = 1; i <= 10; i++)
        {
            await client.SendAsync(Bytes(2));
            await ReceiveAsync(client);
            for (int waited = 0; waited < 5000 && ran.Count < i; waited++)
                await Task.Delay(1);
        }

        Assert.Equal((10, true), (ran.Count, ran.All(static isPool => isPool)));
    }

    /// <summary>A machine has several addresses, and a client hears from the one that it speaks to.</summary>
    [UringTheory]
    [InlineData("0.0.0.0", "127.0.0.1")]
    [InlineData("0.0.0.0", "127.0.0.2")]
    [InlineData("::", "127.0.0.3")]
    [InlineData("::", "::1")]
    public async Task An_answer_leaves_from_where_it_was_asked(string bound, string asked)
    {
        var receiver = new Receiver();
        IPAddress address = IPAddress.Parse(asked);
        await using IRingDatagramEndpoint endpoint = Bind(receiver, IPAddress.Parse(bound));
        using Socket client = Connect(address, endpoint.Address.Port);
        for (int i = 1; i <= 3; i++)
        {
            await client.SendAsync(Bytes(i));
            Assert.Equal(Bytes(i), await ReceiveAsync(client));
        }

        Assert.All(receiver.Came, c => Assert.Equal(address, c.From.LocalAddress!.IsIPv4MappedToIPv6 ? c.From.LocalAddress.MapToIPv4() : c.From.LocalAddress));

        // From another thread, and from the ring by several at once: the same
        (RingDatagramPort port, _, _, RingDatagramPath from) = receiver.Came.First();
        Receiver.Answer(port, Bytes(3000), 1200, from);
        for (int at = 0; at < 3000; at += 1200)
            Assert.Equal(Bytes(3000)[at..Math.Min(3000, at + 1200)], await ReceiveAsync(client));
        port.SendsTogether = false;
        Receiver.Answer(port, Bytes(3000), 1200, from);
        for (int at = 0; at < 3000; at += 1200)
            Assert.Equal(Bytes(3000)[at..Math.Min(3000, at + 1200)], await ReceiveAsync(client));
    }

    /// <summary>Several leave by one call, from the ring or from elsewhere; or one by one, where nothing cuts them.</summary>
    [UringTheory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task Datagrams_leave_together_or_not(bool onRing, bool isTogether)
    {
        const int Size = 1200, All = 54 * Size - 500;
        byte[] sent = Bytes(All);
        var receiver = new Receiver
        {
            Does = (port, _, _, from) =>
            {
                port.SendsTogether = isTogether;
                if (onRing)
                    Receiver.Answer(port, sent, Size, from);
                else
                    _ = Task.Run(() => Receiver.Answer(port, sent, Size, from));
            },
        };
        await using IRingDatagramEndpoint endpoint = Bind(receiver);
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        for (int round = 0; round < 5; round++)
        {
            await client.SendAsync(new byte[1]);
            for (int at = 0; at < All; at += Size)
                Assert.Equal(sent[at..Math.Min(All, at + Size)], await ReceiveAsync(client));
        }

        // A client that takes them as they left
        client.SetRawSocketOption(17, 104, BitConverter.GetBytes(1)); // UDP_GRO
        await client.SendAsync(new byte[1]);
        byte[] first = await ReceiveAsync(client);
        Assert.Equal(sent[..(isTogether ? All : Size)], first);
        Assert.Equal(isTogether, receiver.Came.Last().Port.SendsTogether);
    }

    /// <summary>As many as the kernel cuts apart at once: a client that takes them as they left gets them in one piece.</summary>
    [UringFact]
    public async Task A_hundred_and_twenty_eight_leave_by_one_call()
    {
        const int Count = 128, Size = 100;
        byte[] sent = Bytes(Count * Size);
        await using IRingDatagramEndpoint endpoint = Bind(new Receiver { Does = (port, _, _, from) => Receiver.Answer(port, sent, Size, from) });
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        client.SetRawSocketOption(17, 104, BitConverter.GetBytes(1)); // UDP_GRO
        await client.SendAsync(new byte[1]);
        Assert.Equal(sent, await ReceiveAsync(client));
    }

    /// <summary>The kernel cuts none of these: it says so, and they leave one by one.</summary>
    [UringTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task What_cannot_leave_together_leaves_all_the_same(bool onRing)
    {
        const int Count = 200; // more than it takes at once
        byte[] sent = Bytes(100 * Count);
        var receiver = new Receiver
        {
            Does = (port, _, _, from) =>
            {
                if (onRing)
                    Receiver.Answer(port, sent, 100, from);
                else
                    _ = Task.Run(() => Receiver.Answer(port, sent, 100, from));
            },
        };
        await using IRingDatagramEndpoint endpoint = Bind(receiver);
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        await client.SendAsync(new byte[1]);
        for (int i = 0; i < Count; i++)
            Assert.Equal(sent[(100 * i)..(100 * i + 100)], await ReceiveAsync(client));
        Assert.True(receiver.Came.Last().Port.SendsTogether);
    }

    /// <summary>What a rush needed is kept for a while, and no longer.</summary>
    [UringTheory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task What_a_rush_needed_is_let_go(bool onRing)
    {
        const int Rush = 500;
        using var over = new ManualResetEventSlim();
        var receiver = new Receiver
        {
            Does = (port, _, _, from) =>
            {
                void Rushes(RingDatagramPath to)
                {
                    for (int i = 0; i < Rush; i++) // on the ring, none has left when the last one is sent
                        port.Send(MemoryPool<byte>.Shared.Rent(1), 1, 1, to, RingDatagramMark.None);

                    over.Set();
                }

                RingDatagramPath path = from;
                if (onRing)
                    Rushes(path);
                else
                    _ = Task.Run(() => Rushes(path));
            },
        };
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 }); // its own: what other tests had on the shared rings may leave them as this one counts
        await using IRingDatagramEndpoint endpoint = Bind(receiver, options: new RingTransportOptions { Pool = pool });
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        await client.SendAsync(new byte[1]);
        await ReceiveAsync(client);
        Assert.True(over.Wait(s_guard)); // how many get to the client is the business of its buffers
        RingDatagramPort port = receiver.Came.First().Port;
        await WaitAsync(() => onRing ? port.RoomsKept == Rush : port.RoomsKept > 0); // a thread that sends by itself has one, and the ring those that found the socket full
        int streams = port.StreamsOfRing;
        await port.LetGoAsync().WaitAsync(s_guard); // the rush was since the last look: its rooms were needed
        if (onRing)
            Assert.Equal((Rush, streams), (port.RoomsKept, port.StreamsOfRing));
        await port.LetGoAsync().WaitAsync(s_guard);
        Assert.Equal(0, port.RoomsKept);
        if (onRing)
            Assert.Equal(streams - Rush, port.StreamsOfRing);
    }

    [UringFact]
    public async Task The_rings_that_receive_may_have_a_bound()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 4 });
        await using IRingDatagramEndpoint two = Bind(new Receiver(), options: new RingTransportOptions { Pool = pool, MaxDatagramPorts = 2 });
        await using IRingDatagramEndpoint all = Bind(new Receiver(), options: new RingTransportOptions { Pool = pool });
        Assert.Equal((2, 4), (((RingDatagramEndpoint)two).PortCount, ((RingDatagramEndpoint)all).PortCount));
        await pool.DisposeAsync().AsTask().WaitAsync(s_guard);
    }

    /// <summary>What a client sends together comes together, and its size is told.</summary>
    [UringFact]
    public async Task Datagrams_come_together()
    {
        var receiver = new Receiver();
        await using IRingDatagramEndpoint endpoint = Bind(receiver, IPAddress.Any);
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        LetSeveralLeave(client, 1200);
        byte[] sent = Bytes(40 * 1200 + 77);
        await client.SendAsync(sent);
        for (int at = 0; at < sent.Length; at += 1200)
            Assert.Equal(sent[at..Math.Min(sent.Length, at + 1200)], await ReceiveAsync(client));
        Assert.All(receiver.Came, static c => Assert.True(c.Size == 1200 || c.Bytes.Length == c.Size));
        Assert.Equal(sent, receiver.Came.SelectMany(static c => c.Bytes));
        Assert.InRange(receiver.Came.Count, 1, 3);
    }

    /// <summary>RFC 3168: what is said to routers gets to the other end, by IPv4, by IPv6, and by the one within the other; by one datagram, by several, and by several that leave one by one.</summary>
    [UringTheory]
    [InlineData("127.0.0.1", "127.0.0.1")]
    [InlineData("0.0.0.0", "127.0.0.2")]
    [InlineData("::1", "::1")]
    [InlineData("::", "::1")]
    [InlineData("::", "127.0.0.1")]
    public async Task A_mark_gets_to_the_other_end(string bound, string asked)
    {
        Receiver here = new() { Does = static (_, _, _, _) => { } }, there = new() { Does = static (_, _, _, _) => { } };
        await using IRingDatagramEndpoint server = Bind(there, IPAddress.Parse(bound));
        IPAddress address = IPAddress.Parse(asked);
        using Socket client = Connect(address, server.Address.Port);
        await client.SendAsync(new byte[1]); // to know the port
        await WaitAsync(() => there.Came.Count == 1);
        Assert.Equal(RingDatagramMark.None, Assert.Single(there.Marks));
        RingDatagramPort port = there.Came.First().Port;

        await using IRingDatagramEndpoint ours = Bind(here, address.AddressFamily == AddressFamily.InterNetwork ? IPAddress.Loopback : IPAddress.IPv6Loopback);
        bool isWithin = IPAddress.Parse(bound).AddressFamily != address.AddressFamily; // IPv4 by a socket of IPv6
        SocketAddress to = new IPEndPoint(isWithin ? ours.Address.Address.MapToIPv6() : ours.Address.Address, ours.Address.Port).Serialize();
        foreach (bool isTogether in (bool[])[true, false])
        {
            port.SendsTogether = isTogether;
            foreach (RingDatagramMark mark in Enum.GetValues<RingDatagramMark>())
            {
                foreach (int length in (int[])[100, 3000])
                {
                    here.Marks.Clear();
                    here.Came.Clear();
                    port.Send(new byte[length], 1200, new RingDatagramPath(to), mark);
                    await WaitAsync(() => here.Came.Sum(static c => c.Bytes.Length) == length);
                    Assert.All(here.Marks, m => Assert.Equal(mark, m));
                }
            }
        }
    }

    private static async Task WaitAsync(Func<bool> isSo)
    {
        for (int i = 0; i < 5000 && !isSo(); i++)
            await Task.Delay(1);
        Assert.True(isSo());
    }

    /// <summary>More at once than there are buffers: they wait in the socket, none is lost, and nothing is wrong.</summary>
    [UringFact]
    public async Task What_finds_no_buffer_waits()
    {
        const int Count = 300;
        var failures = new ConcurrentQueue<Exception>();
        using var goesOn = new ManualResetEventSlim();
        var receiver = new Receiver { Does = (_, _, _, _) => goesOn.Wait(s_guard) }; // which holds the ring
        await using IRingDatagramEndpoint endpoint = Bind(receiver, options: new RingTransportOptions { Failed = failures.Enqueue });
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        for (int i = 1; i <= Count; i++)
            await client.SendAsync(new byte[i]);
        goesOn.Set();
        for (int i = 0; i < 5000 && receiver.Came.Count < Count; i++)
            await Task.Delay(1);
        Assert.Equal(Enumerable.Range(1, Count), receiver.Came.Select(static c => c.Bytes.Length));
        Assert.Empty(failures);
    }

    /// <summary>Two addresses on the same rings: each has its own buffers.</summary>
    [UringFact]
    public async Task Several_endpoints_share_the_rings()
    {
        var failures = new ConcurrentQueue<Exception>();
        var transport = new RingTransport(new RingTransportOptions { Failed = failures.Enqueue });
        for (int round = 0; round < 3; round++)
        {
            Receiver one = new(), other = new();
            await using IRingDatagramEndpoint first = transport.Bind(new IPEndPoint(IPAddress.Loopback, 0), one), second = transport.Bind(new IPEndPoint(IPAddress.Loopback, 0), other);
            await Task.WhenAll(((IRingDatagramEndpoint[])[first, second]).Select(async (endpoint, e) =>
            {
                for (int i = 1; i <= 50; i++)
                {
                    using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port); // many, that each of its ports has some
                    await client.SendAsync(new byte[100 * e + i]);
                    Assert.Equal(100 * e + i, (await ReceiveAsync(client)).Length);
                }
            }));
            Assert.Equal((50, 50), (one.Came.Count, other.Came.Count));
        }

        Assert.Empty(failures);
    }

    [UringFact]
    public async Task Many_datagrams_of_many_clients_come_and_go()
    {
        const int Clients = 40, Each = 2000, Flying = 50;
        var receiver = new Receiver();
        await using IRingDatagramEndpoint endpoint = Bind(receiver);
        await Task.WhenAll(Enumerable.Range(0, Clients).Select(c => Task.Run(async () =>
        {
            using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
            var had = new bool[Each];
            for (int i = 0; i < Each; i += Flying)
            {
                for (int at = i; at < i + Flying; at++)
                    await client.SendAsync((byte[])[(byte)c, (byte)at, (byte)(at >> 8), .. new byte[at % 100]]);
                for (int at = i; at < i + Flying; at++)
                {
                    byte[] came = await ReceiveAsync(client);
                    int number = came[1] | (came[2] << 8);
                    Assert.Equal((c, number % 100 + 3, false), (came[0], came.Length, had[number]));
                    had[number] = true;
                }
            }

            Assert.All(had, Assert.True);
        })));
        Assert.Equal(Clients * Each, receiver.Came.Sum(static c => (c.Bytes.Length + c.Size - 1) / c.Size));
        Assert.InRange(receiver.Ended, 1, receiver.Came.Count);

        // Each client has its port, and they are shared
        Assert.All(receiver.Came.GroupBy(static c => c.From.RemoteAddress), static g => Assert.Single(g.Select(static c => c.Port).Distinct()));
        Assert.All(receiver.Came, static c => Assert.Null(c.Port.State)); // which is the receiver's
        Assert.InRange(receiver.Came.Select(static c => c.Port).Distinct().Count(), Environment.ProcessorCount > 2 ? 2 : 1, Clients);
    }

    [UringFact]
    public async Task A_receiver_that_fails_is_told_of_and_goes_on()
    {
        var failures = new ConcurrentQueue<Exception>();
        var receiver = new Receiver
        {
            Does = static (port, bytes, size, from) =>
            {
                if (bytes.Length == 13)
                    throw new InvalidOperationException("13");
                Receiver.Answer(port, bytes, size, from);
            },
        };
        await using IRingDatagramEndpoint endpoint = Bind(receiver, options: new RingTransportOptions { Failed = failures.Enqueue });
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        await client.SendAsync(new byte[13]);
        await client.SendAsync(Array.Empty<byte>()); // which says nothing
        await client.SendAsync(new byte[14]);
        Assert.Equal(14, (await ReceiveAsync(client)).Length);
        for (int i = 0; i < 1000 && failures.IsEmpty; i++)
            await Task.Delay(1);
        Assert.Equal("13", Assert.Single(failures).Message);
    }

    /// <summary>An address is one endpoint's, and free once it is disposed, whatever comes and goes meanwhile.</summary>
    [UringFact]
    public async Task An_address_is_of_one_endpoint()
    {
        var receiver = new Receiver();
        IRingDatagramEndpoint endpoint = Bind(receiver);
        Assert.NotEqual(0, endpoint.Address.Port);
        Assert.Equal(SocketError.AddressAlreadyInUse, Assert.Throws<SocketException>(() => new RingTransport().Bind(endpoint.Address, receiver)).SocketErrorCode);
        using (Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port))
        {
            using var stops = new CancellationTokenSource();
            Task sending = Task.Run(async () =>
            {
                try
                {
                    while (!stops.IsCancellationRequested)
                        await client.SendAsync(new byte[1000]);
                }
                catch (SocketException)
                {
                    // Nobody is there any more
                }
            });
            while (receiver.Came.Count < 1000)
                await Task.Delay(1);
            await endpoint.DisposeAsync().AsTask().WaitAsync(s_guard);
            await stops.CancelAsync();
            await sending.WaitAsync(s_guard);
        }

        await endpoint.DisposeAsync().AsTask().WaitAsync(s_guard); // twice is once
        (RingDatagramPort port, _, _, RingDatagramPath from) = receiver.Came.First();
        Receiver.Answer(port, [1], 1, from); // which goes nowhere
        await using IRingDatagramEndpoint next = new RingTransport().Bind(endpoint.Address, receiver);
        using Socket another = Connect(IPAddress.Loopback, next.Address.Port);
        await another.SendAsync(new byte[5]);
        Assert.Equal(5, (await ReceiveAsync(another)).Length);
    }

    [UringFact]
    public async Task A_pool_that_is_disposed_lets_go_of_its_ports()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        var receiver = new Receiver();
        IRingDatagramEndpoint endpoint = Bind(receiver, options: new RingTransportOptions { Pool = pool });
        using Socket client = Connect(IPAddress.Loopback, endpoint.Address.Port);
        await client.SendAsync(new byte[5]);
        Assert.Equal(5, (await ReceiveAsync(client)).Length);
        await pool.DisposeAsync().AsTask().WaitAsync(s_guard);
        await endpoint.DisposeAsync().AsTask().WaitAsync(s_guard);
        Assert.Throws<ObjectDisposedException>(() => new RingTransport(new RingTransportOptions { Pool = pool }).Bind(endpoint.Address, receiver));
        await using IRingDatagramEndpoint next = new RingTransport().Bind(endpoint.Address, receiver);
    }

    [Fact]
    public void A_path_is_of_a_client()
    {
        SocketAddress one = new IPEndPoint(IPAddress.Parse("10.1.2.3"), 1000).Serialize(), other = new IPEndPoint(IPAddress.Parse("10.1.2.3"), 1001).Serialize();
        SocketAddress far = new IPEndPoint(IPAddress.Parse("2001:db8::1"), 1000).Serialize();
        var path = new RingDatagramPath(one);
        Assert.True(path.HasSameRemote(new RingDatagramPath(one)));
        Assert.False(path.HasSameRemote(new RingDatagramPath(other)));
        Assert.False(path.HasSameRemote(new RingDatagramPath(far)));
        Assert.Equal("10.1.2.3:1000", path.RemoteAddress.ToString());
        Assert.Equal("[2001:db8::1]:1000", new RingDatagramPath(far).RemoteAddress.ToString());
        Assert.Throws<ArgumentNullException>(() => new RingDatagramPath(null!));
    }
}
