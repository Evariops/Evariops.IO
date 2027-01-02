using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>
/// Everything at once, for a while: connections that bring and take all that a server may send in every way there is, clients that leave in the middle, code that blocks and code that computes, datagrams, while threads are held for a
/// moment wherever two of them race, and the kernel takes a part of what it is given, or nothing. Every byte is checked, and in the end nothing is left. CI runs it for longer (<c>EVARIOPS_IO_SOAK_SECONDS</c>, tools/ci/load.sh).
/// </summary>
[Collection("Alone")]
public sealed class SoakTests : IDisposable
{
    private const int Head = 12, Most = 2 << 20;
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(30);
    private static readonly byte[] s_bytes = Random(4 * Most, 7);
    private static readonly string s_path = Path.Combine(AppContext.BaseDirectory, "soak-" + Environment.ProcessId);
    private static readonly object s_gate = new();
    private static readonly ManualResetEvent s_never = new(false);
    private static readonly RingLocal<List<int>> s_ofRing = new(static () => []);

    private static double Seconds => double.TryParse(Environment.GetEnvironmentVariable("EVARIOPS_IO_SOAK_SECONDS"), CultureInfo.InvariantCulture, out double given) ? given : 3;

    private readonly ConcurrentQueue<string> _wrong = new();
    private int _right, _rude, _echoed, _moved;
    private readonly int _share = RingThread.Share;
    private RingPool? _pool;
    private volatile bool _isOver, _stops;

    public void Dispose()
    {
        _isOver = _stops = true; // when it failed, its clients are still there: they would go on through the tests after it
        RaceWindow.Hook = null;
        RaceWindow.SubmitHook = null;
        RingThread.Share = _share;
        File.Delete(s_path);
    }

    private static byte[] Random(int length, int seed)
    {
        var bytes = new byte[length];
        new Random(seed).NextBytes(bytes);
        return bytes;
    }

    private enum Kind : byte { Echo, Upload, Lent, LentPieces, Written, FromFile, Blocks, Computes, Count }

    private enum Then : byte { GoesOn, Disposes, EndsItsSide, Cuts }

    private static ReadOnlyMemory<byte> Content(int seed, int size) => s_bytes.AsMemory((int)((uint)seed % (uint)(s_bytes.Length - size)), size);

    // ---- The server ---------------------------------------------------------------------------------------------

    private async Task ServeAsync(IRingConnection connection, RingFile file)
    {
        try
        {
            while (true)
            {
                ReadResult read = await connection.Input.ReadAsync();
                if (read.Buffer.Length < Head)
                {
                    connection.Input.AdvanceTo(read.Buffer.Start, read.Buffer.End);
                    if (read.IsCompleted)
                        break;
                    continue;
                }

                var head = new byte[Head];
                read.Buffer.Slice(0, Head).CopyTo(head);
                connection.Input.AdvanceTo(read.Buffer.GetPosition(Head));
                int size = BinaryPrimitives.ReadInt32LittleEndian(head.AsSpan(4)), seed = BinaryPrimitives.ReadInt32LittleEndian(head.AsSpan(8));
                if (seed % 5 == 0) // as a ring with too much to do gives one to another, while the answer is under way
                {
                    Interlocked.Increment(ref _moved);
                    ((IMovesBetweenRings)connection).MoveTo(_pool!.CodeRingAt(seed / 5 % _pool.CodeRingCount)!);
                }

                ValueTask<bool> answering = seed % 7 == 0 ? new(Task.Run(() => AnswerAsync(connection, file, (Kind)head[0], size, seed).AsTask())) : AnswerAsync(connection, file, (Kind)head[0], size, seed); // or from another thread
                if (!await answering)
                    break;
                switch ((Then)head[1])
                {
                    case Then.Disposes:
                        if (seed % 2 == 0) // while it waits for what its client still sends
                            _ = connection.Input.ReadAsync().AsTask().ContinueWith(static t => t.Exception, TaskScheduler.Default);
                        return;
                    case Then.Cuts:
                        connection.Abort("enough");
                        return;
                    case Then.EndsItsSide:
                        connection.EndSending();
                        while (!(read = await connection.Input.ReadAsync()).IsCompleted)
                            connection.Input.AdvanceTo(read.Buffer.End);
                        return;
                }
            }
        }
        catch (Exception e) when (e is IOException or OperationCanceledException)
        {
            // it was cut, or its client was
        }
        catch (Exception e)
        {
            if (!_stops || e is not (ObjectDisposedException or IoRingException))
                _wrong.Enqueue("The server: " + e);
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    private async ValueTask<bool> AnswerAsync(IRingConnection connection, RingFile file, Kind kind, int size, int seed)
    {
        ReadOnlyMemory<byte> content = Content(seed, size);
        switch (kind)
        {
            case Kind.Echo:
                for (int left = size; left > 0;)
                {
                    ReadResult read = await connection.Input.ReadAsync();
                    ReadOnlySequence<byte> mine = read.Buffer.Slice(0, Math.Min(left, read.Buffer.Length));
                    if (mine.IsEmpty && read.IsCompleted)
                        return false;
                    foreach (ReadOnlyMemory<byte> piece in mine)
                        connection.Output.Write(piece.Span);
                    left -= (int)mine.Length;
                    connection.Input.AdvanceTo(mine.End);
                    if ((await connection.Output.FlushAsync()).IsCompleted)
                        return false;
                }

                return true;
            case Kind.Upload:
                byte[] body = ArrayPool<byte>.Shared.Rent(size);
                int got = await connection.ReadIntoAsync(body.AsMemory(0, size));
                if (got < size)
                    return false;
                if (!body.AsSpan(0, size).SequenceEqual(content.Span))
                    _wrong.Enqueue($"An upload of {size} bytes came wrong");
                ArrayPool<byte>.Shared.Return(body);
                connection.Output.Write(content.Span[..Math.Min(8, size)]);
                break;
            case Kind.Lent:
                return !(await connection.WriteLentAsync(content)).IsCompleted;
            case Kind.LentPieces:
                var pieces = new ReadOnlyMemory<byte>[1 + seed % 50];
                for (int i = 0, each = size / pieces.Length; i < pieces.Length; i++)
                    pieces[i] = i == pieces.Length - 1 ? content[(i * each)..] : content.Slice(i * each, each);
                return !(await connection.WriteLentAsync(pieces)).IsCompleted;
            case Kind.Written:
                for (int at = 0, each = 1 + seed % 20_000; at < size; at += each)
                {
                    connection.Output.Write(content.Span.Slice(at, Math.Min(each, size - at)));
                    if ((await connection.Output.FlushAsync()).IsCompleted)
                        return false;
                }

                return true;
            case Kind.FromFile:
                using (var source = new RingFileSource(file))
                {
                    long from = (uint)seed % (uint)(s_bytes.Length - size);
                    for (int at = 0; at < size;)
                    {
                        at += await source.WriteAsync(connection, from + at, size - at);
                        if ((await connection.Output.FlushAsync()).IsCompleted)
                            return false;
                    }
                }

                return true;
            case Kind.Blocks:
                await file.ReadAsync(0, new byte[4096]); // with the context of a request from here
                lock (s_gate)
                {
                    List<int>? mine = s_ofRing.Current;
                    mine?.Clear();
                    s_never.WaitOne(2); // ends by itself. A task that the thread pool ends would wait for one of its threads, when all of them wait for this lock: most of the run went so, and the end of the pool with it
                    if (mine is { Count: > 0 })
                        _wrong.Enqueue("Other code ran inside one that blocks");
                }

                connection.Output.Write(content.Span);
                break;
            case Kind.Computes:
                for (long end = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 7000; Stopwatch.GetTimestamp() < end;)
                    Thread.SpinWait(10);
                connection.Output.Write(content.Span);
                break;
        }

        return !(await connection.Output.FlushAsync()).IsCompleted;
    }

    private sealed class Echo(SoakTests test) : IRingDatagramReceiver
    {
        void IRingDatagramReceiver.Receive(RingDatagramPort port, Span<byte> datagrams, int size, RingDatagramMark mark, in RingDatagramPath from)
        {
            s_ofRing.Current!.Add(1);
            Interlocked.Increment(ref test._echoed);
            int length = datagrams.Length;
            if (datagrams[0] % 2 == 0)
            {
                port.Send(datagrams, size, from);
            }
            else if (port.TryKeep() is { } kept)
            {
                RingDatagramPath to = from;
                ThreadPool.UnsafeQueueUserWorkItem(_ => port.Send(kept, length, size, to, RingDatagramMark.None), null); // where it came, and disposed of by whoever sends it last
            }
        }

        void IRingDatagramReceiver.EndReceive(RingDatagramPort port)
        {
        }
    }

    // ---- The clients --------------------------------------------------------------------------------------------

    private async Task AskAsync(IPEndPoint at, int seed)
    {
        var its = new Random(seed);
        while (!_isOver)
        {
            bool isCut = false; // as it should be
            string doing = "connects";
            try
            {
                using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
                if (its.Next(4) == 0)
                    client.ReceiveBufferSize = 8192;
                await client.ConnectAsync(at).WaitAsync(s_guard);
                for (int left = 1 + its.Next(12); left > 0 && !_isOver; left--)
                {
                    var kind = (Kind)its.Next((int)Kind.Count);
                    Then then = left == 1 ? (Then)its.Next(4) : Then.GoesOn;
                    int size = kind is Kind.Blocks or Kind.Computes ? 100 : its.Next(3) == 0 ? 1 + its.Next(Most) : 1 + its.Next(5000), what = its.Next();
                    bool leaves = its.Next(25) == 0;
                    doing = $"{kind} of {size}, then {then}{(leaves ? ", and leaves" : "")}";
                    isCut = then == Then.Cuts || leaves;
                    Task sending = SendAsync(client, kind, then, size, what, its.Next(6) == 0);
                    ReadOnlyMemory<byte> expected = Content(what, size);
                    if (kind == Kind.Upload)
                        expected = expected[..Math.Min(8, size)];
                    if (leaves)
                    {
                        await Task.Delay(its.Next(3));
                        if (its.Next(2) == 0)
                            client.Close(0);
                        else
                            client.Close();
                        await sending.ContinueWith(_ => { }, TaskScheduler.Default);
                        Interlocked.Increment(ref _rude);
                        break;
                    }

                    await ReceiveAsync(client, expected, its, doing);
                    await sending.WaitAsync(s_guard);
                    Interlocked.Increment(ref _right);
                    if (then is Then.Disposes or Then.EndsItsSide)
                    {
                        if (then == Then.EndsItsSide)
                            client.Shutdown(SocketShutdown.Send);
                        if (await client.ReceiveAsync(new byte[1]).WaitAsync(s_guard) != 0)
                            _wrong.Enqueue($"More than what was asked: {doing}");
                    }

                    if (then != Then.GoesOn)
                        break;
                }

                if (its.Next(3) == 0)
                    client.Shutdown(SocketShutdown.Both);
            }
            catch (TimeoutException)
            {
                _wrong.Enqueue($"Nothing ends: {doing}");
            }
            catch (Exception e) when (e is SocketException or ObjectDisposedException or EndOfStreamException)
            {
                if (!isCut && !_stops)
                    _wrong.Enqueue($"{e.GetType().Name} {(e as SocketException)?.SocketErrorCode}: {doing}");
                if (_stops && e is SocketException { SocketErrorCode: SocketError.ConnectionRefused })
                    return; // nobody listens any more: it would ask without end
            }
        }
    }

    private static async Task SendAsync(Socket client, Kind kind, Then then, int size, int what, bool isSlow)
    {
        var head = new byte[Head];
        (head[0], head[1]) = ((byte)kind, (byte)then);
        BinaryPrimitives.WriteInt32LittleEndian(head.AsSpan(4), size);
        BinaryPrimitives.WriteInt32LittleEndian(head.AsSpan(8), what);
        await SendAll(head);
        if (kind is Kind.Echo or Kind.Upload)
        {
            ReadOnlyMemory<byte> body = Content(what, size);
            if (isSlow && size < 400_000) // many more pieces than the kernel tries a receive for before it gives it a thread
            {
                for (int i = 0, each = Math.Max(200, size / 1000); i < size; i += each)
                {
                    await SendAll(body.Slice(i, Math.Min(each, size - i)));
                    if (i / each % 8 == 0)
                        await Task.Delay(1);
                }
            }
            else
            {
                await SendAll(body);
            }
        }

        if (then is Then.Disposes or Then.EndsItsSide) // what nobody asked for costs nothing of the answer
        {
            try
            {
                for (int i = 0; i < 3; i++)
                {
                    await SendAll(new byte[1000]);
                    await Task.Delay(1);
                }
            }
            catch (SocketException)
            {
                // the server had closed by then
            }
        }

        async Task SendAll(ReadOnlyMemory<byte> bytes)
        {
            while (!bytes.IsEmpty)
                bytes = bytes[await client.SendAsync(bytes)..];
        }
    }

    private async Task ReceiveAsync(Socket client, ReadOnlyMemory<byte> expected, Random its, string doing)
    {
        var buffer = new byte[its.Next(2) == 0 ? 64 * 1024 : 3000];
        bool isSlow = its.Next(8) == 0;
        for (int at = 0; at < expected.Length;)
        {
            int n = await client.ReceiveAsync(buffer.AsMemory(0, Math.Min(buffer.Length, expected.Length - at))).AsTask().WaitAsync(s_guard);
            if (n == 0)
                throw new EndOfStreamException();
            if (!buffer.AsSpan(0, n).SequenceEqual(expected.Span.Slice(at, n)))
            {
                _wrong.Enqueue($"Wrong bytes: {doing}");
                return;
            }

            at += n;
            if (isSlow && its.Next(20) == 0)
                await Task.Delay(1);
        }
    }

    private async Task SendDatagramsAsync(IPEndPoint at, int seed)
    {
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        await client.ConnectAsync(at);
        var its = new Random(seed);
        var buffer = new byte[2000];
        while (!_isOver)
        {
            int what = its.Next(), size = 1 + its.Next(1200);
            try
            {
                await client.SendAsync(Content(what, size));
                using var late = new CancellationTokenSource(200); // it may be lost
                int n = await client.ReceiveAsync(buffer, late.Token);
                if (!s_bytes.AsSpan().IndexOf(buffer.AsSpan(0, n)).Equals(-1))
                    continue;
                _wrong.Enqueue("A datagram came back wrong");
            }
            catch (OperationCanceledException)
            {
                // lost
            }
            catch (SocketException)
            {
                if (_stops)
                    return; // the port is over: refused at once, it asked again at once, and kept a thread of the thread pool for itself as the pool of rings stopped
            }
        }
    }

    // ---- The run ------------------------------------------------------------------------------------------------

    /// <summary>The sockets, rings and files that this process has: the runtime opens none of them by itself.</summary>
    private static int Descriptors
    {
        get
        {
            int count = 0;
            foreach (string descriptor in Directory.GetFiles("/proc/self/fd"))
            {
                try
                {
                    string what = new FileInfo(descriptor).LinkTarget ?? "";
                    count += what.StartsWith("socket:", StringComparison.Ordinal) || what.Contains("io_uring", StringComparison.Ordinal) || what.StartsWith(s_path, StringComparison.Ordinal) ? 1 : 0;
                }
                catch (IOException)
                {
                    // it is closed by now
                }
            }

            return count;
        }
    }

    private static int KernelThreads(RingPool pool)
    {
        string[] names = [.. pool.CodeRings.Select(r => $"iou-wrk-{r.ThreadId}")];
        int count = 0;
        foreach (string task in Directory.GetDirectories("/proc/self/task"))
        {
            try
            {
                count += names.Contains(File.ReadAllText(Path.Combine(task, "comm")).Trim()) ? 1 : 0;
            }
            catch (IOException)
            {
                // it ended
            }
        }

        return count;
    }

    private static async Task<bool> Until(Func<bool> condition, int seconds = 15)
    {
        for (long end = Environment.TickCount64 + seconds * 1000L; !condition(); await Task.Delay(10))
        {
            if (Environment.TickCount64 > end)
                return false;
        }

        return true;
    }

    [UringTheory]
    [InlineData(1, false)]
    [InlineData(2, false)]
    [InlineData(3, true)]
    [InlineData(4, true)]
    public async Task Every_byte_is_right_and_nothing_is_left(int seed, bool stopsUnderLoad)
    {
        File.WriteAllBytes(s_path, s_bytes);
        RingThread.Share = seed % 2 == 0 ? 50_000 : _share;
        int descriptors = Descriptors, mostThreads = 0;
        RingPool pool = _pool = new RingPool(new RingPoolOptions { Rings = 3 });
        using RingFile file = RingFile.Open(s_path, buffered: true, pool: pool);
        var transport = new RingTransport(new RingTransportOptions { Pool = pool, MaxUnsentSize = seed % 2 == 0 ? 16 * 1024 : null, Failed = Failed });
        IRingListener listener = transport.Listen(new IPEndPoint(IPAddress.Loopback, 0));
        IRingDatagramEndpoint endpoint = transport.Bind(new IPEndPoint(IPAddress.Loopback, 0), new Echo(this));
        var serving = new ConcurrentBag<Task>();
        Task accepting = Task.Run(async () =>
        {
            while (await listener.AcceptAsync() is { } connection)
                serving.Add(Task.Run(() => ServeAsync(connection, file)));
        });

        // Some of this code blocks on purpose, in a lock that all of it wants: it is right to say that it holds a ring for long, where threads are few. One that it held for good would end nothing, which is seen
        void Failed(Exception e)
        {
            if (e is not TimeoutException)
                _wrong.Enqueue("Failed: " + e);
        }

        int random = seed * 7919;
        uint Next() => (uint)Interlocked.Add(ref random, 0x61C88647) * 2654435761u >> 8;
        RaceWindow.Hook = _ =>
        {
            uint n = Next();
            if (n % 32 == 0)
                Thread.SpinWait((int)(n >> 5 & 1023));
            else if (n % 5003 == 0)
                Thread.Sleep(1);
        };
        int refusals = 0;
        RaceWindow.SubmitHook = count =>
        {
            uint n = Next();
            if (Volatile.Read(ref refusals) > 0)
                return Interlocked.Decrement(ref refusals) < 0 ? count : 0; // several in a row
            if (n % 211 == 0)
                Volatile.Write(ref refusals, (int)(n >> 8 & 7));
            return n % 97 == 0 ? 0 : n % 89 == 0 ? count / 2 : count;
        };

        Task clients = Task.WhenAll([
            .. Enumerable.Range(0, 32).Select(i => Task.Run(() => AskAsync(listener.Address, seed * 1000 + i))),
            .. Enumerable.Range(0, 4).Select(i => Task.Run(() => SendDatagramsAsync(endpoint.Address, seed * 1000 + 500 + i)))]);
        for (long end = Stopwatch.GetTimestamp() + (long)(Seconds * Stopwatch.Frequency); Stopwatch.GetTimestamp() < end && _wrong.IsEmpty; await Task.Delay(50))
            mostThreads = Math.Max(mostThreads, KernelThreads(pool));
        RingThread[] rings = [.. pool.CodeRings];
        if (stopsUnderLoad)
        {
            _stops = true;
            long start = Stopwatch.GetTimestamp();
            await pool.DisposeAsync().AsTask().WaitAsync(s_guard);
            if (Stopwatch.GetElapsedTime(start).TotalSeconds > 5) // where the disposal itself gives up; code that blocks is let be for a second, and a machine may be slow
                _wrong.Enqueue($"The pool took {Stopwatch.GetElapsedTime(start).TotalSeconds:F1} s to stop");
        }

        _isOver = true;
        await clients.WaitAsync(TimeSpan.FromSeconds(60));
        RaceWindow.Hook = null;
        RaceWindow.SubmitHook = null;
        await listener.DisposeAsync().AsTask().WaitAsync(s_guard);
        await endpoint.DisposeAsync().AsTask().WaitAsync(s_guard);
        await accepting.WaitAsync(s_guard);
        await Task.WhenAll(serving).WaitAsync(s_guard);

        // What is left
        if (!await Until(() => rings.All(r => r.StreamCount == 0)))
            _wrong.Enqueue($"Sockets are left on the rings: {string.Join(", ", rings.Select(r => r.StreamCount))}");
        long begun = rings.Sum(r => r.ConnectionsBegun.Sum()), ended = rings.Sum(r => r.ConnectionsEnded.Sum());
        if (begun != ended)
            _wrong.Enqueue($"{begun} connections began, and {ended} ended");
        if (!stopsUnderLoad)
        {
            foreach (RingThread ring in rings)
            {
                var read = new TaskCompletionSource<int>();
                ring.Post(new OnRing(() => read.SetResult(ring.ReceiveBuffers?.BeingRead ?? 0)));
                if (await read.Task.WaitAsync(s_guard) is > 0 and var lost)
                    _wrong.Enqueue($"{lost} buffers of ring {ring.Index} never came back");
            }
        }

        long lostWakes = pool.AllRings.Concat(rings).Distinct().Sum(r => r.WaitTimeouts);
        await pool.DisposeAsync().AsTask().WaitAsync(s_guard);
        file.Dispose();
        if (!await Until(() => Descriptors <= descriptors))
            _wrong.Enqueue($"{Descriptors} sockets, rings and files, and {descriptors} before");
        if (mostThreads > 2) // for a file whose pages are not there, perhaps
            _wrong.Enqueue($"{mostThreads} threads of the kernel");
        if (lostWakes > 0)
            _wrong.Enqueue($"{lostWakes} wake-ups were lost");
        Assert.True(_wrong.IsEmpty, $"Seed {seed}, {_right} right, {_rude} rude, {_echoed} datagrams, {begun} connections, {_moved} sent to another ring:\n{string.Join("\n", _wrong.GroupBy(w => w).OrderByDescending(g => g.Count()).Take(12).Select(g => $"{g.Count()} x {g.Key}"))}");
        Assert.True(_right > 20 && _rude > 0 && _echoed > 0 && _moved > 0, $"{_right} right, {_rude} rude, {_echoed} datagrams, {_moved} sent to another ring");
    }
}
