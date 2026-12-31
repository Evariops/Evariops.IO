using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings.Transport.Tests;

/// <summary>
/// Files that a server reads, to encrypt them or to cut them in frames: that needs no connection of the rings, nor io_uring, but Linux. And those that an application keeps open: Kestrel's library sends them
/// wherever the rings run (<c>SendFileAsync</c>).
/// </summary>
public sealed class FileSourceTests : IDisposable
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(20);
    private readonly TestFile _file = new();

    public void Dispose()
    {
        _opened?.Dispose();
        _file.Dispose();
    }

    private RingFile? _opened;

    /// <summary>By its path, or one that the application keeps open.</summary>
    private RingFileSource Open(string path, bool isKept)
    {
        if (!isKept)
            return RingFileSource.TryOpen(path)!;
        _opened?.Dispose();
        return new RingFileSource(_opened = RingFile.Open(path, FileMode.Open, FileAccess.Read, buffered: true));
    }

    [Theory]
    [InlineData(100, false, false)]
    [InlineData(300_000, false, false)]
    [InlineData((3 << 20) + 12_345, false, false)]
    [InlineData(300_000, true, false)]
    [InlineData(300_000, false, true)]
    [InlineData((3 << 20) + 12_345, false, true)]
    public async Task A_file_is_read_whole_and_not_past_its_end(int size, bool isMute, bool isKept)
    {
        if (!OperatingSystem.IsLinux())
            return;
        byte[] content = TestFile.Bytes(size);
        string path = isMute ? _file.MakeMute(content) : _file.Make(content);
        for (int cold = 0; cold < 2; cold++)
        {
            if (cold == 1)
                TestFile.Forget(path);
            using RingFileSource file = Open(path, isKept);
            var read = new byte[size + 10];
            int at = 0;
            while (await file.ReadAsync(at, read.AsMemory(at, Math.Min(100_000, read.Length - at)), Math.Max(0, size - at - 100_000)).AsTask().WaitAsync(s_guard) is > 0 and var more)
                at += more;
            Assert.Equal(size, at);
            TestFile.Same(content, read[..size]);
            Assert.Equal(0, await file.ReadAsync(size + 5, read));
            Assert.Equal(0, await file.ReadAsync(0, Memory<byte>.Empty));
        }
    }

    /// <summary>A thread that serves others asks first, and has a ring wait for it.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task What_a_disk_has_to_bring_is_said_and_not_waited_for(bool isMute)
    {
        if (!OperatingSystem.IsLinux())
            return; // nothing else tells what the system has in its cache: TryRead says -1 there
        byte[] content = TestFile.Bytes(100_000);
        string path = isMute ? _file.MakeMute(content) : _file.Make(content);
        TestFile.Forget(path);
        using RingFileSource file = Open(path, isKept: false);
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
        TestFile.Same(content, read);
        Assert.Equal(1, again.TryRead(content.Length - 1, read));
        Assert.InRange(again.TryRead(content.Length, read), -1, 0); // the file may have grown: where nothing is said, a ring has a look
        Assert.Equal(0, await again.ReadAsync(content.Length, read));
        Assert.Equal(0, again.TryRead(0, default));
    }

    /// <summary>Whatever the piece, and wherever it begins: what a file system asks of an unbuffered read is no concern of the caller's.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_piece_of_a_file_is_that_piece(bool isKept)
    {
        if (!OperatingSystem.IsLinux())
            return;
        byte[] content = TestFile.Bytes((1 << 20) + 777);
        using RingFileSource file = Open(_file.Make(content), isKept);
        Assert.Equal(content.Length, file.Length);
        foreach (int length in new[] { 1, 511, 4096, 5000, 65_536, 1 << 20 })
        {
            var read = new byte[length];
            for (long at = 0; at < content.Length; at += 97_003)
            {
                int most = (int)Math.Min(length, content.Length - at), count = file.TryRead(at, read);
                Assert.InRange(count, -1, most);
                if (count > 0)
                    TestFile.Same(content.AsSpan((int)at, count), read.AsSpan(0, count));
                count = await file.ReadAsync(at, read).AsTask().WaitAsync(s_guard);
                Assert.InRange(count, 1, most);
                TestFile.Same(content.AsSpan((int)at, count), read.AsSpan(0, count));
            }
        }
    }

    /// <summary>One that bypasses the system's cache is read by whole sectors, wherever the part that is sent begins and ends.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_part_of_a_file_that_is_kept_open_is_written_whole(bool isBuffered)
    {
        byte[] content = TestFile.Bytes(300_000);
        using RingFile kept = RingFile.Open(_file.Make(content), FileMode.Open, FileAccess.Read, buffered: isBuffered);
        foreach ((int offset, int count) in new[] { (0, content.Length), (0, 1), (4096, 8192), (5, 100_000), (99_999, 65_536), (content.Length - 1, 1) })
        {
            using var source = new RingFileSource(kept);
            var pipe = new Pipe(new PipeOptions(pauseWriterThreshold: 0));
            for (int at = 0; at < count;)
            {
                int length = await source.Write(pipe.Writer, offset + at, count - at, RingFileSource.Piece, default).AsTask().WaitAsync(s_guard);
                Assert.InRange(length, 1, count - at);
                at += length;
                await pipe.Writer.FlushAsync();
            }

            await pipe.Writer.CompleteAsync();
            ReadResult read = await pipe.Reader.ReadAtLeastAsync(count).AsTask().WaitAsync(s_guard);
            TestFile.Same(content[offset..(offset + count)], read.Buffer.ToArray());
        }

        using var past = new RingFileSource(kept);
        await Assert.ThrowsAsync<EndOfStreamException>(async () => await past.Write(new Pipe().Writer, content.Length, 10, RingFileSource.Piece, default));
    }

    [Fact]
    public async Task What_is_no_file_is_not_opened_and_what_makes_no_sense_is_not_read()
    {
        if (!OperatingSystem.IsLinux())
            return;
        Assert.Null(RingFileSource.TryOpen(_file.Folder));
        Assert.Null(RingFileSource.TryOpen(Path.Combine(_file.Folder, "none")));
        using RingFileSource file = Open(_file.Make(TestFile.Bytes(10)), isKept: false);
        Assert.Throws<ArgumentOutOfRangeException>(() => { file.ReadAsync(-1, new byte[1]); });
        Assert.Throws<ArgumentOutOfRangeException>(() => file.TryRead(-1, new byte[1]));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await file.ReadAsync(0, new byte[1], cancellationToken: new CancellationToken(canceled: true)));
    }
}

/// <summary>A file of a test's, in a folder that goes with it.</summary>
internal sealed class TestFile : IDisposable
{
    private string? _elsewhere;

    public string Folder { get; } = Directory.CreateDirectory(Path.Combine(AppContext.BaseDirectory, $"files-{Guid.NewGuid():n}")).FullName;

    public void Dispose()
    {
        Directory.Delete(Folder, recursive: true);
        if (_elsewhere is not null)
            File.Delete(_elsewhere);
    }

    public string Make(byte[] content)
    {
        string path = Path.Combine(Folder, "file.bin");
        using FileStream file = File.Create(path);
        file.Write(content);
        file.Flush(flushToDisk: true); // only what is on the disk can leave the cache (Forget)
        return path;
    }

    /// <summary>The same, on a file system that does not say what it has in its cache: that of a container's image does not either.</summary>
    public string MakeMute(byte[] content)
    {
        if (!Directory.Exists("/dev/shm"))
            return Make(content);
        _elsewhere = Path.Combine("/dev/shm", Path.GetFileName(Folder));
        File.WriteAllBytes(_elsewhere, content);
        return _elsewhere;
    }

    public static byte[] Bytes(int length)
    {
        var bytes = new byte[length];
        new Random(length).NextBytes(bytes);
        return bytes;
    }

    public static void Same(byte[] expected, byte[] actual) => Same(expected.AsSpan(), actual.AsSpan());

    public static void Same(ReadOnlySpan<byte> expected, ReadOnlySpan<byte> actual) => Assert.True(expected.SequenceEqual(actual), $"They differ from byte {expected.CommonPrefixLength(actual)} on.");

    [DllImport("libc")]
    private static extern int posix_fadvise(int fd, long offset, long length, int advice);

    /// <summary>The next one to read it waits for the disk, where the system can be asked for that.</summary>
    public static void Forget(string path)
    {
        if (!OperatingSystem.IsLinux())
            return;
        using var file = File.OpenHandle(path);
        Assert.Equal(0, posix_fadvise((int)file.DangerousGetHandle(), 0, 0, 4 /* POSIX_FADV_DONTNEED */));
    }
}
