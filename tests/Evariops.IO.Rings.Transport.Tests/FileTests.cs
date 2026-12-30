using System.Buffers;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings.Transport.Tests;

/// <summary>
/// Files that a server of one's own sends. Where their bytes come from, and when a disk is asked for them, is tested through Kestrel too (Evariops.IO.Rings.Kestrel.Tests, FileTests), with the same files.
/// </summary>
public sealed class FileTests : IDisposable
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);
    private readonly string _directory = Directory.CreateDirectory(Path.Combine(AppContext.BaseDirectory, $"files-{Guid.NewGuid():n}")).FullName;
    private string? _elsewhere;

    public void Dispose()
    {
        Directory.Delete(_directory, recursive: true);
        if (_elsewhere is not null)
            File.Delete(_elsewhere);
    }

    private string Make(byte[] content)
    {
        string path = Path.Combine(_directory, "file.bin");
        using FileStream file = File.Create(path);
        file.Write(content);
        file.Flush(flushToDisk: true); // only what is on the disk can leave the cache (Forget)
        return path;
    }

    /// <summary>The same, on a file system that does not say what it has in its cache: that of a container's image does not either.</summary>
    private string MakeMute(byte[] content)
    {
        if (!Directory.Exists("/dev/shm"))
            return Make(content);
        _elsewhere = Path.Combine("/dev/shm", Path.GetFileName(_directory));
        File.WriteAllBytes(_elsewhere, content);
        return _elsewhere;
    }

    private static byte[] Bytes(int length)
    {
        var bytes = new byte[length];
        new Random(length).NextBytes(bytes);
        return bytes;
    }

    private static void Same(byte[] expected, byte[] actual) => Assert.True(expected.AsSpan().SequenceEqual(actual), $"They differ from byte {expected.AsSpan().CommonPrefixLength(actual)} on.");

    [DllImport("libc")]
    private static extern int posix_fadvise(int fd, long offset, long length, int advice);

    /// <summary>The next one to read it waits for the disk.</summary>
    private static void Forget(string path)
    {
        using var file = File.OpenHandle(path);
        Assert.Equal(0, posix_fadvise((int)file.DangerousGetHandle(), 0, 0, 4 /* POSIX_FADV_DONTNEED */));
    }

    private static async Task<(Socket Client, IRingConnection Server)> PairAsync(IRingListener listener)
    {
        var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await client.ConnectAsync(listener.Address);
        return (client, (await listener.AcceptAsync().AsTask().WaitAsync(s_guard))!);
    }

    private static IRingListener Listen(RingPool? pool = null) => new RingTransport(new RingTransportOptions { Pool = pool }).Listen(new IPEndPoint(IPAddress.Loopback, 0));

    private static async Task SendAsync(IRingConnection connection, RingFileSource file, long offset, long count)
    {
        while (count > 0)
        {
            int length = await file.WriteAsync(connection, offset, count);
            Assert.InRange(length, 1, (int)Math.Min(count, 1 << 20));
            offset += length;
            count -= length;
            if ((await connection.Output.FlushAsync()).IsCompleted)
                return;
        }
    }

    private static async Task<byte[]> ReceiveAsync(Socket client, int length)
    {
        var all = new byte[length];
        for (int at = 0; at < length;)
        {
            int read = await client.ReceiveAsync(all.AsMemory(at)).AsTask().WaitAsync(s_guard);
            Assert.NotEqual(0, read);
            at += read;
        }

        return all;
    }

    // On each side of what is read at once, of what is worth sending without a copy, and of a piece
    [UringTheory]
    [InlineData(1, false)]
    [InlineData(5_000, false)]
    [InlineData(65_536, false)]
    [InlineData(65_537, false)]
    [InlineData((3 << 20) + 12_345, false)]
    [InlineData(5_000, true)]
    [InlineData((3 << 20) + 12_345, true)]
    public async Task A_file_arrives_whole_and_in_its_place_wherever_its_bytes_are(int size, bool isMute)
    {
        byte[] content = Bytes(size);
        string path = isMute ? MakeMute(content) : Make(content);
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await using IRingConnection __ = server;
        int offset = size / 3, count = size - offset - size / 5;
        byte[] expected = [.. "before"u8, .. content, .. "between"u8, .. content[offset..(offset + count)], .. "after"u8];
        for (int cold = 0; cold < 2; cold++)
        {
            if (cold == 1)
                Forget(path);
            Task<byte[]> receiving = ReceiveAsync(client, expected.Length);
            using (RingFileSource file = RingFileSource.TryOpen(path)!)
            {
                Assert.Equal(size, file.Length);
                server.Output.Write("before"u8);
                await SendAsync(server, file, 0, size);
                server.Output.Write("between"u8);
                await SendAsync(server, file, offset, count);
                server.Output.Write("after"u8);
                await server.Output.FlushAsync();
            }

            Same(expected, await receiving);
        }

        Assert.Equal(size >= 65_536, ((RingConnection)server).Direct.FromFiles > 0);
    }

    [UringTheory]
    [InlineData(100, false)]
    [InlineData(300_000, false)]
    [InlineData((3 << 20) + 12_345, false)]
    [InlineData(300_000, true)]
    public async Task A_file_is_read_whole_and_not_past_its_end(int size, bool isMute)
    {
        byte[] content = Bytes(size);
        string path = isMute ? MakeMute(content) : Make(content);
        for (int cold = 0; cold < 2; cold++)
        {
            if (cold == 1)
                Forget(path);
            using RingFileSource file = RingFileSource.TryOpen(path)!;
            var read = new byte[size + 10];
            int at = 0;
            while (await file.ReadAsync(at, read.AsMemory(at, Math.Min(100_000, read.Length - at)), Math.Max(0, size - at - 100_000)).AsTask().WaitAsync(s_guard) is > 0 and var more)
                at += more;
            Assert.Equal(size, at);
            Same(content, read[..size]);
            Assert.Equal(0, await file.ReadAsync(size + 5, read));
            Assert.Equal(0, await file.ReadAsync(0, Memory<byte>.Empty));
        }
    }

    /// <summary>A thread that serves others asks first, and has a ring wait for it.</summary>
    [UringTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task What_a_disk_has_to_bring_is_said_and_not_waited_for(bool isMute)
    {
        byte[] content = Bytes(100_000);
        string path = isMute ? MakeMute(content) : Make(content);
        Forget(path);
        using RingFileSource file = RingFileSource.TryOpen(path)!;
        var read = new byte[content.Length];
        int count = file.TryRead(0, read);
        if (!isMute && count >= 0)
            return; // a file system that forgets nothing
        Assert.Equal(-1, count);
        for (int at = 0; at < content.Length;)
            at += await file.ReadAsync(at, read.AsMemory(at)).AsTask().WaitAsync(s_guard);
        using RingFileSource again = RingFileSource.TryOpen(path)!;
        Array.Clear(read);
        Assert.Equal(content.Length, again.TryRead(0, read)); // it is there now, for whoever opens it
        Same(content, read);
        Assert.Equal(1, again.TryRead(content.Length - 1, read));
        Assert.InRange(again.TryRead(content.Length, read), -1, 0); // the file may have grown: where nothing is said, a ring has a look
        Assert.Equal(0, await again.ReadAsync(content.Length, read));
        Assert.Equal(0, again.TryRead(0, default));
    }

    [UringFact]
    public async Task A_piece_is_no_longer_than_it_may_be()
    {
        byte[] content = Bytes(300_000);
        string path = Make(content);
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await using IRingConnection __ = server;
        using RingFileSource file = RingFileSource.TryOpen(path)!;
        int first = await file.WriteAsync(server, 0, content.Length, most: 128 * 1024), second = await file.WriteAsync(server, first, content.Length - first, most: 1000);
        await server.Output.FlushAsync();
        Assert.Equal((128 * 1024, 1000), (first, second));
        Same(content[..(first + second)], await ReceiveAsync(client, first + second));
    }

    [UringFact]
    public async Task What_is_no_file_is_not_opened_and_what_makes_no_sense_is_refused()
    {
        Assert.Null(RingFileSource.TryOpen(_directory));
        Assert.Null(RingFileSource.TryOpen(Path.Combine(_directory, "none")));
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await using IRingConnection __ = server;
        using RingFileSource file = RingFileSource.TryOpen(Make(Bytes(10)))!;
        Assert.Throws<ArgumentOutOfRangeException>(() => { file.WriteAsync(server, 0, 0); });
        Assert.Throws<ArgumentOutOfRangeException>(() => { file.WriteAsync(server, -1, 1); });
        Assert.Throws<ArgumentOutOfRangeException>(() => { file.WriteAsync(server, 0, 1, most: 0); });
        Assert.Throws<ArgumentOutOfRangeException>(() => { file.ReadAsync(-1, new byte[1]); });
        Assert.Throws<ArgumentOutOfRangeException>(() => file.TryRead(-1, new byte[1]));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await file.ReadAsync(0, new byte[1], cancellationToken: new CancellationToken(canceled: true)));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await file.WriteAsync(server, 0, 1, cancellationToken: new CancellationToken(canceled: true)));
    }

    [UringFact]
    public async Task A_file_that_was_closed_is_sent_all_the_same_once_it_was_written()
    {
        byte[] content = Bytes(200_000);
        string path = Make(content);
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await using IRingConnection __ = server;
        int length;
        using (RingFileSource file = RingFileSource.TryOpen(path)!)
            length = await file.WriteAsync(server, 0, content.Length);
        File.Delete(path);
        await server.Output.FlushAsync();
        Same(content[..length], await ReceiveAsync(client, length));
        Assert.Equal(length, ((RingConnection)server).Direct.FromFiles);
    }

    [UringFact]
    public async Task A_client_that_does_not_read_its_file_holds_nobody()
    {
        byte[] content = Bytes(16 << 20);
        string path = Make(content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await using IRingListener listener = Listen(pool);
        (Socket slow, IRingConnection toSlow) = await PairAsync(listener);
        (Socket quick, IRingConnection toQuick) = await PairAsync(listener);
        using Socket _ = slow, __ = quick;
        using RingFileSource file = RingFileSource.TryOpen(path, pool)!;
        Task sending = SendAsync(toSlow, file, 0, content.Length);
        for (int i = 0; i < 100; i++)
        {
            toQuick.Output.Write("quick"u8);
            await toQuick.Output.FlushAsync().AsTask().WaitAsync(s_guard);
            Assert.Equal("quick"u8.ToArray(), await ReceiveAsync(quick, 5));
        }

        Assert.False(sending.IsCompleted); // no socket holds that much
        Same(content, await ReceiveAsync(slow, content.Length));
        await sending.WaitAsync(s_guard);
        await toSlow.DisposeAsync();
        await toQuick.DisposeAsync();
    }

    /// <summary>Closed in order, the connection would tell a client that does not count the bytes that it has them all.</summary>
    [UringFact]
    public async Task A_file_that_became_shorter_ends_the_connection_or_is_told()
    {
        byte[] content = Bytes(200_000);
        string path = Make(content);
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await using IRingConnection __ = server;
        using RingFileSource file = RingFileSource.TryOpen(path)!;
        Assert.Equal(content.Length, await file.WriteAsync(server, 0, content.Length)); // it is in the cache: nobody has read it yet
        using (FileStream shorter = File.OpenWrite(path))
            shorter.SetLength(0);
        await Assert.ThrowsAsync<EndOfStreamException>(async () => await file.WriteAsync(server, 0, 10));
        await server.Output.FlushAsync();
        var received = new byte[10];
        SocketException error = await Assert.ThrowsAsync<SocketException>(async () => await client.ReceiveAsync(received).WaitAsync(s_guard));
        Assert.Equal(SocketError.ConnectionReset, error.SocketErrorCode);
    }
}
