using System.Buffers;
using System.Net;
using System.Net.Sockets;

namespace Evariops.IO.Rings.Transport.Tests;

/// <summary>
/// Files that a server of one's own sends. Where their bytes come from, and when a disk is asked for them, is tested through Kestrel too (Evariops.IO.Rings.Kestrel.Tests, FileTests).
/// </summary>
public sealed class FileTests : IDisposable
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);
    private readonly TestFile _file = new();

    public void Dispose() => _file.Dispose();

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
        byte[] content = TestFile.Bytes(size);
        string path = isMute ? _file.MakeMute(content) : _file.Make(content);
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await using IRingConnection __ = server;
        int offset = size / 3, count = size - offset - size / 5;
        byte[] expected = [.. "before"u8, .. content, .. "between"u8, .. content[offset..(offset + count)], .. "after"u8];
        for (int cold = 0; cold < 2; cold++)
        {
            if (cold == 1)
                TestFile.Forget(path);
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

            TestFile.Same(expected, await receiving);
        }

        Assert.Equal(size >= 65_536, ((RingConnection)server).Direct.FromFiles > 0);
    }

    [UringFact]
    public async Task A_piece_is_no_longer_than_it_may_be()
    {
        byte[] content = TestFile.Bytes(300_000);
        string path = _file.Make(content);
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await using IRingConnection __ = server;
        using RingFileSource file = RingFileSource.TryOpen(path)!;
        int first = await file.WriteAsync(server, 0, content.Length, most: 128 * 1024), second = await file.WriteAsync(server, first, content.Length - first, most: 1000);
        await server.Output.FlushAsync();
        Assert.Equal((128 * 1024, 1000), (first, second));
        TestFile.Same(content[..(first + second)], await ReceiveAsync(client, first + second));
    }

    [UringFact]
    public async Task What_makes_no_sense_is_not_sent()
    {
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await using IRingConnection __ = server;
        using RingFileSource file = RingFileSource.TryOpen(_file.Make(TestFile.Bytes(10)))!;
        Assert.Throws<ArgumentOutOfRangeException>(() => { file.WriteAsync(server, 0, 0); });
        Assert.Throws<ArgumentOutOfRangeException>(() => { file.WriteAsync(server, -1, 1); });
        Assert.Throws<ArgumentOutOfRangeException>(() => { file.WriteAsync(server, 0, 1, most: 0); });
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await file.WriteAsync(server, 0, 1, cancellationToken: new CancellationToken(canceled: true)));
    }

    [UringFact]
    public async Task A_file_that_was_closed_is_sent_all_the_same_once_it_was_written()
    {
        byte[] content = TestFile.Bytes(200_000);
        string path = _file.Make(content);
        await using IRingListener listener = Listen();
        (Socket client, IRingConnection server) = await PairAsync(listener);
        using Socket _ = client;
        await using IRingConnection __ = server;
        int length;
        using (RingFileSource file = RingFileSource.TryOpen(path)!)
            length = await file.WriteAsync(server, 0, content.Length);
        File.Delete(path);
        await server.Output.FlushAsync();
        TestFile.Same(content[..length], await ReceiveAsync(client, length));
        Assert.Equal(length, ((RingConnection)server).Direct.FromFiles);
    }

    [UringFact]
    public async Task A_client_that_does_not_read_its_file_holds_nobody()
    {
        byte[] content = TestFile.Bytes(16 << 20);
        string path = _file.Make(content);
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
        TestFile.Same(content, await ReceiveAsync(slow, content.Length));
        await sending.WaitAsync(s_guard);
        await toSlow.DisposeAsync();
        await toQuick.DisposeAsync();
    }

    /// <summary>Closed in order, the connection would tell a client that does not count the bytes that it has them all.</summary>
    [UringFact]
    public async Task A_file_that_became_shorter_ends_the_connection_or_is_told()
    {
        byte[] content = TestFile.Bytes(200_000);
        string path = _file.Make(content);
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
