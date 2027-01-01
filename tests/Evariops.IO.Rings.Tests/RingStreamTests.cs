using System.Security.Cryptography;

namespace Evariops.IO.Rings.Tests;

public sealed class RingStreamTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-stream-tests-" + Guid.NewGuid().ToString("N"));
    private RingPool _pool = null!;

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 8, BufferSize = 64 * 1024 });
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        await _pool.DisposeAsync();
        Directory.Delete(_dir, recursive: true);
    }

    private string NewPath() => Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".bin");

    private static byte[] Content(int length) => Enumerable.Range(0, length).Select(i => (byte)(i * 31 + (i >> 9))).ToArray();

    private string NewContentFile(byte[] content)
    {
        string path = NewPath();
        File.WriteAllBytes(path, content);
        return path;
    }

    private RingFile Open(string path, bool buffered = false) =>
        RingFile.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, buffered, _pool);

    // What was read ahead for it waited in its ring, which kept the stream's window and its file for as long as the pool: 25 MiB for a hundred
    [Fact]
    public async Task A_stream_that_was_forgotten_gives_its_window_back()
    {
        using RingFile file = Open(NewContentFile(Content(4 << 20)));
        const long OfFifty = 50 * (256 << 10); // three hundred forgotten ones kept six times as much
        for (int round = 0; round < 6; round++)
        {
            await Forget(50);
            for (long end = Environment.TickCount64 + 20_000; _pool.NativeBytes > OfFifty; await Task.Delay(10)) // the windows of some serve the next ones, and the rest is freed
            {
                Assert.True(Environment.TickCount64 < end, $"{_pool.NativeBytes} bytes");
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }
        }

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
        async Task Forget(int count)
        {
            var buffer = new byte[100];
            for (int i = 0; i < count; i++)
                Assert.Equal(100, await file.CreateReadStream().ReadAsync(buffer));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CopyToAsync_copies_the_whole_file(bool buffered)
    {
        byte[] content = Content(1_000_003); // not a multiple of the sector or chunk size
        using RingFile file = Open(NewContentFile(content), buffered);
        await using RingStream stream = file.CreateReadStream();
        var copy = new MemoryStream();

        await stream.CopyToAsync(copy);

        Assert.Equal(content, copy.ToArray());
        Assert.Equal(content.Length, stream.Position);
    }

    /// <summary>A consumer whose pace varies: the read-ahead grows and shrinks its chunks around odd file lengths.</summary>
    private sealed class JitteryStream(int seed) : MemoryStream
    {
        private readonly Random _random = new(seed);

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            switch (_random.Next(6))
            {
                case 0: await Task.Yield(); break;
                case 1: await Task.Delay(1, cancellationToken); break;
                case 2: Thread.SpinWait(_random.Next(20_000)); break;
            }

            await base.WriteAsync(buffer, cancellationToken);
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CopyToAsync_copies_every_byte_to_a_consumer_of_varying_pace(bool buffered)
    {
        for (int round = 0; round < 20; round++)
        {
            byte[] content = Content(1_000_003 + round * 4099);
            using RingFile file = Open(NewContentFile(content), buffered);
            await using RingStream stream = file.CreateReadStream();
            var copy = new JitteryStream(round);
            await stream.CopyToAsync(copy);
            byte[] got = copy.ToArray();
            Assert.True(got.Length == content.Length, $"round {round}: {got.Length} bytes instead of {content.Length}");
            Assert.True(got.AsSpan().SequenceEqual(content), $"round {round}: first difference at byte {got.AsSpan().CommonPrefixLength(content)}");
        }
    }

    [Fact]
    public async Task Small_odd_reads_return_every_byte_then_zero()
    {
        byte[] content = Content(300_001);
        using RingFile file = Open(NewContentFile(content));
        await using RingStream stream = file.CreateReadStream();
        var copy = new MemoryStream();
        byte[] buffer = new byte[1000];

        int n;
        while ((n = await stream.ReadAsync(buffer)) > 0)
            copy.Write(buffer, 0, n);

        Assert.Equal(content, copy.ToArray());
        Assert.Equal(0, await stream.ReadAsync(buffer));
    }

    // The read after one that failed went on with the chunks that followed it, or said that the stream had ended: a copy that
    // tried again took a part of the file for the whole.
    [Fact]
    public async Task A_read_that_failed_fails_again_and_does_not_end_the_stream()
    {
        string path = NewPath();
        File.WriteAllBytes(path, new byte[65_536]);
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Write, pool: _pool); // no read can succeed
        await using RingStream stream = file.CreateReadStream();
        byte[] buffer = new byte[4096];
        for (int i = 0; i < 3; i++)
            await Assert.ThrowsAsync<IoRingException>(async () => Assert.Fail($"{await stream.ReadAsync(buffer)} bytes"));
        Assert.Equal(0, stream.Position);
    }

    [Fact]
    public async Task A_file_cut_while_it_is_read_ends_the_stream_where_it_ends()
    {
        string path = NewPath();
        File.WriteAllBytes(path, new byte[4 << 20]);
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, buffered: true, pool: _pool);
        await using RingStream stream = file.CreateReadStream();
        byte[] buffer = new byte[4096];
        long total = await stream.ReadAsync(buffer);
        file.SetLength((1 << 20) + 100);
        for (int read; (read = await stream.ReadAsync(buffer)) > 0;)
            total += read;
        Assert.InRange(total, (1 << 20) + 100, 4 << 20); // what was read ahead before the cut may be there
    }

    [Fact]
    public async Task Seek_reads_from_any_offset()
    {
        byte[] content = Content(500_000);
        using RingFile file = Open(NewContentFile(content));
        await using RingStream stream = file.CreateReadStream(offset: 12_345);
        byte[] buffer = new byte[100];

        await stream.ReadExactlyAsync(buffer);
        Assert.Equal(content.AsSpan(12_345, 100).ToArray(), buffer);

        stream.Position = 12_300; // back, inside the current block
        await stream.ReadExactlyAsync(buffer);
        Assert.Equal(content.AsSpan(12_300, 100).ToArray(), buffer);

        stream.Seek(-10, SeekOrigin.End); // far ahead: a new read-ahead window
        Assert.Equal(10, await stream.ReadAsync(buffer));
        Assert.Equal(content.AsSpan(content.Length - 10).ToArray(), buffer.AsSpan(0, 10).ToArray());

        stream.Position = 70_000; // back again, several seeks without a read in between
        stream.Position = 4097;
        await stream.ReadExactlyAsync(buffer);
        Assert.Equal(content.AsSpan(4097, 100).ToArray(), buffer);
    }

    [Fact]
    public async Task Hashing_reads_the_stream_like_a_file_stream()
    {
        byte[] content = Content(2_500_000);
        using RingFile file = Open(NewContentFile(content));
        await using RingStream stream = file.CreateReadStream();

        Assert.Equal(SHA256.HashData(content), await SHA256.HashDataAsync(stream));
    }

    [Fact]
    public async Task Write_stream_writes_any_pattern_and_the_exact_length()
    {
        string path = NewPath();
        byte[] content = Content(3_000_001);
        await using (RingStream stream = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, pool: _pool).CreateWriteStream(leaveOpen: false))
        {
            Assert.False(stream.CanSeek);
            for (int offset = 0, size = 1; offset < content.Length; offset += size, size = size * 7 % 100_003 + 1)
                await stream.WriteAsync(content.AsMemory(offset, Math.Min(size, content.Length - offset)));
            await stream.FlushAsync();
            Assert.Equal(content.Length, stream.Position);
        }

        Assert.Equal(content, File.ReadAllBytes(path));
    }

    [Fact]
    public async Task Owning_streams_close_the_file()
    {
        string path = NewPath();
        await using (RingStream writer = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, pool: _pool).CreateWriteStream(leaveOpen: false))
            await writer.WriteAsync(Content(5000));

        await using (RingStream reader = RingFile.Open(path, pool: _pool).CreateReadStream(leaveOpen: false))
            Assert.Equal(5000, (await ReadAll(reader)).Length);

        File.Delete(path); // would fail if a handle were still open
    }

    [Fact]
    public async Task Synchronous_members_are_refused()
    {
        using RingFile file = Open(NewContentFile(Content(10_000)));
        await using RingStream stream = file.CreateReadStream();
#pragma warning disable EVA1002 // the refusal itself is what this test is about
        Assert.Throws<NotSupportedException>(() => stream.Read(new byte[10], 0, 10));
        Assert.Throws<NotSupportedException>(() => stream.ReadByte());
        Assert.Throws<NotSupportedException>(() => stream.Write(new byte[10]));
        Assert.Throws<NotSupportedException>(() => stream.CopyTo(new MemoryStream()));
#pragma warning restore EVA1002
        Assert.False(stream.CanWrite);
    }

    [Fact]
    public async Task Stream_used_on_a_ring_thread_reads_inline()
    {
        byte[] content = Content(400_000);
        using RingFile file = Open(NewContentFile(content));

        byte[] copy = await _pool.Run(async () =>
        {
            await using RingStream stream = file.CreateReadStream();
            return await ReadAll(stream);
        });

        Assert.Equal(content, copy);
    }

    [Fact]
    public async Task Synchronous_dispose_is_refused_and_leaves_the_stream_open()
    {
        string path = NewPath();
        RingStream stream = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, pool: _pool).CreateWriteStream(leaveOpen: false);
        await stream.WriteAsync(Content(70_000));
#pragma warning disable EVA1002 // the refusal itself is what this test is about
        Assert.Throws<NotSupportedException>(stream.Dispose);
        Assert.Throws<NotSupportedException>(stream.Close);
#pragma warning restore EVA1002

        await stream.WriteAsync(Content(70_000));   // still open
        await stream.DisposeAsync();
#pragma warning disable EVA1002
        stream.Dispose();                           // closed: nothing left to do
#pragma warning restore EVA1002
        Assert.Equal([.. Content(70_000), .. Content(70_000)], File.ReadAllBytes(path));
    }

    private static async Task<byte[]> ReadAll(Stream stream)
    {
        var copy = new MemoryStream();
        byte[] buffer = new byte[8192];
        int n;
        while ((n = await stream.ReadAsync(buffer)) > 0)
            copy.Write(buffer, 0, n);
        return copy.ToArray();
    }
}
