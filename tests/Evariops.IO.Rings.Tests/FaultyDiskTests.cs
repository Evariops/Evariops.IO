using System.Diagnostics;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// A disk that cannot read a page, a system that transfers a part of what it is asked, a write that fails, a file system that is frozen: nobody is left with a part of a file taken for the whole, nor with more than was written.
/// </summary>
[Collection("Alone")] // the system answers so to everybody
public sealed class FaultyDiskTests : IAsyncLifetime
{
    private const int EIO = 5, Page = 4096;
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(30);

    private readonly string _dir = Path.Combine(AppContext.BaseDirectory, "faulty-" + Guid.NewGuid().ToString("N")); // not in memory: some of these bypass the cache
    private RingPool _pool = null!;

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 8, BufferSize = 256 * 1024 });
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        RaceWindow.FileAnswerHook = null;
        RaceWindow.AlignmentHook = null;
        RaceWindow.Hook = null;
        await _pool.DisposeAsync();
        Directory.Delete(_dir, recursive: true);
    }

    private static byte[] Content(int length)
    {
        var bytes = new byte[length];
        new Random(length).NextBytes(bytes);
        return bytes;
    }

    private (RingFile File, byte[] Content) Open(int length, bool buffered, FileAccess access = FileAccess.Read)
    {
        string path = Path.Combine(_dir, Guid.NewGuid().ToString("N"));
        byte[] content = Content(length);
        File.WriteAllBytes(path, content);
        return (RingFile.Open(path, FileMode.Open, access, buffered: buffered, pool: _pool), content);
    }

    /// <summary>As the kernel reads a file with a page that the disk cannot read: what comes before it, without a word, or an error when nothing does.</summary>
    private static void CannotRead(RingFile file, long page) => RaceWindow.FileAnswerHook = (op, status, bytes) =>
        op.File != file || op.Kind is not (OpKind.Read or OpKind.ReadScatter) || status < 0 || op.Offset + bytes <= page || op.Offset >= page + Page ? (status, bytes)
        : op.Offset >= page ? (Interop.Posix.StatusFromErrno(EIO), 0) : (0, (int)(page - op.Offset));

    /// <summary>A part of each, as of 2 GiB and more: by whole pages.</summary>
    private static Func<int> Shortens(RingFile file)
    {
        int shortened = 0;
        RaceWindow.FileAnswerHook = (op, status, bytes) =>
        {
            if (op.File != file || op.Kind > OpKind.WriteGather || status < 0 || bytes <= Page)
                return (status, bytes);
            Interlocked.Increment(ref shortened);
            return (status, Math.Max(Page, bytes / 2 & -Page));
        };
        return () => shortened;
    }

    private async Task<byte[]> Read(RingFile file, string how, int length)
    {
        using var all = new MemoryStream();
        switch (how)
        {
            case "memory":
                using (RingMemory memory = RingMemory.Allocate((length + Page - 1) & -Page))
                {
                    int read = await file.ReadAsync(0, memory.Memory);
                    all.Write(memory.Memory.Span[..read]);
                }

                break;
            case "lease":
                for (long at = 0; at < length;)
                {
                    using IoLease lease = await file.ReadAsync(at, 256 * 1024);
                    all.Write(lease.Span);
                    at += 256 * 1024;
                }

                break;
            case "pages":
                using (RingMemory memory = RingMemory.Allocate(2 * ((length + Page - 1) & -Page)))
                {
                    Memory<byte>[] pages = [.. Enumerable.Range(0, (length + Page - 1) / Page).Select(i => memory.Memory.Slice(2 * i * Page, Page))]; // none beside the next
                    int read = await file.ReadScatterAsync(0, pages);
                    for (int at = 0; at < read; at += Page)
                        all.Write(pages[at / Page].Span[..Math.Min(Page, read - at)]);
                }

                break;
            case "scan":
                await foreach (IoBlock block in file.ScanAsync())
                {
                    Assert.Equal(all.Length, block.Offset);
                    all.Write(block.Span);
                }

                break;
            case "many":
                long[] offsets = [.. Enumerable.Range(0, (length + 256 * 1024 - 1) / (256 * 1024)).Select(i => i * 256L * 1024)];
                all.SetLength(length);
                await foreach (IoBlock block in file.ReadManyAsync(offsets, 256 * 1024))
                {
                    all.Position = block.Offset;
                    all.Write(block.Span);
                }

                break;
            case "stream":
                await using (Stream stream = file.CreateReadStream())
                    await stream.CopyToAsync(all);
                break;
        }

        return all.ToArray();
    }

    // A scan of a file of 1 MiB ended at the page, one of 6 MiB left out what was between it and the next chunk, and a copy was short: none with an error
    [UnixTheory]
    [InlineData("memory", false)]
    [InlineData("memory", true)]
    [InlineData("lease", false)]
    [InlineData("lease", true)]
    [InlineData("pages", true)]
    [InlineData("scan", false)]
    [InlineData("scan", true)]
    [InlineData("many", false)]
    [InlineData("stream", false)]
    [InlineData("stream", true)]
    public async Task A_page_that_cannot_be_read_fails_who_reads_it(string how, bool unbuffered)
    {
        foreach (int length in how == "pages" ? [1 << 20] : new[] { 1 << 20, 6 << 20 })
        {
            (RingFile file, byte[] content) = Open(length, !unbuffered);
            using RingFile _ = file;
            CannotRead(file, 200 * 1024);
            var e = await Assert.ThrowsAsync<IoRingException>(() => Read(file, how, length));
            Assert.Equal(Interop.Posix.StatusFromErrno(EIO), e.HResult);
            RaceWindow.FileAnswerHook = null;
            Assert.Equal(content, await Read(file, how, length)); // and the next one, which finds it, has it all
        }
    }

    [UnixTheory]
    [InlineData("memory", false)]
    [InlineData("memory", true)]
    [InlineData("lease", false)]
    [InlineData("lease", true)]
    [InlineData("pages", true)]
    [InlineData("scan", false)]
    [InlineData("scan", true)]
    [InlineData("many", false)]
    [InlineData("stream", false)]
    [InlineData("stream", true)]
    public async Task A_read_that_the_system_cuts_short_goes_on(string how, bool unbuffered)
    {
        foreach (int length in new[] { 100, 300_000, (1 << 20) + 4321, (5 << 20) + 1 })
        {
            if (how == "pages" && length > 2 << 20)
                continue; // more pages than one call takes
            (RingFile file, byte[] content) = Open(length, !unbuffered);
            using RingFile _ = file;
            Func<int> shortened = Shortens(file);
            Assert.Equal(content, await Read(file, how, length));
            Assert.True(length < 2 * Page || shortened() > 0);
        }
    }

    [UnixFact]
    public async Task A_short_read_asks_the_end_of_its_file_and_reads_no_more_there()
    {
        (RingFile file, byte[] content) = Open(10_000, buffered: true);
        using RingFile _ = file;
        int reads = 0;
        RaceWindow.FileAnswerHook = (op, status, bytes) =>
        {
            reads += op.File == file ? 1 : 0;
            return (status, bytes);
        };
        var buffer = new byte[64 * 1024];
        for (int i = 0; i < 10; i++)
            Assert.Equal(10_000, await file.ReadAsync(0, buffer));
        Assert.Equal(content, buffer[..10_000]);
        Assert.Equal(10, reads);
    }

    // Every operation ended with an invalid argument, and nothing said why
    [LinuxTheory]
    [InlineData(16384u, FileMode.CreateNew)]
    [InlineData(65536u, FileMode.Open)]
    public void A_disk_of_larger_blocks_than_our_memory_is_said_to_be_so(uint alignment, FileMode mode)
    {
        string path = Path.Combine(_dir, "blocks");
        if (mode == FileMode.Open)
            File.WriteAllBytes(path, Content(Page));
        RaceWindow.AlignmentHook = _ => alignment;
        IOException refused = Assert.Throws<IOException>(() => RingFile.Open(path, mode, FileAccess.ReadWrite, pool: _pool));
        Assert.Contains(alignment.ToString("N0", System.Globalization.CultureInfo.InvariantCulture), refused.Message, StringComparison.Ordinal);
        Assert.Equal(mode == FileMode.Open, File.Exists(path)); // one that was to be new goes away with it
        using (RingFile.Open(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, buffered: true, pool: _pool))
            RaceWindow.AlignmentHook = null;
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: _pool);
        Assert.InRange(file.Alignment, 1, Page);
    }

    /// <summary>A device that does not answer holds nobody who gave up, and nothing is lost by that: the next read has what this one waited for.</summary>
    [UnixTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_read_of_a_stream_that_waits_for_the_device_can_be_given_up(bool onRing) // on that of another pool: this one's is held
    {
        (RingFile file, byte[] content) = Open(3 << 20, buffered: true);
        using RingFile _ = file;
        using var answers = new ManualResetEventSlim();
        RaceWindow.FileAnswerHook = (op, status, bytes) =>
        {
            if (op.File == file && !answers.IsSet)
                Thread.Sleep(300); // the ring that reads is held: the block does not come
            return (status, bytes);
        };
        if (onRing)
        {
            await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
            await pool.Run(async () => await ReadAsync()).WaitAsync(s_guard);
        }
        else
        {
            await ReadAsync().WaitAsync(s_guard);
        }

        async Task ReadAsync()
        {
            await using RingStream stream = file.CreateReadStream();
            var back = new byte[content.Length];
            for (int i = 0; i < 2; i++)
            {
                using var giveUp = new CancellationTokenSource(20);
                long start = Environment.TickCount64;
                OperationCanceledException given = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stream.ReadAsync(back, giveUp.Token).AsTask());
                Assert.Equal(giveUp.Token, given.CancellationToken);
                Assert.InRange(Environment.TickCount64 - start, 0, 250);
            }

            answers.Set();
            await stream.ReadExactlyAsync(back);
            Assert.True(content.AsSpan().SequenceEqual(back));

            // And one whose window is left behind meanwhile
            answers.Reset();
            stream.Position = 0;
            using (var giveUp = new CancellationTokenSource(20))
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stream.ReadAsync(back, giveUp.Token).AsTask());
            stream.Position = 1_000_000;
            answers.Set();
            int read = await stream.ReadAsync(back);
            Assert.True(read > 0 && content.AsSpan(1_000_000, read).SequenceEqual(back.AsSpan(0, read)));
        }
    }

    /// <summary>A token that is never cancelled changes nothing of what is read, on the ring that reads as elsewhere.</summary>
    [UnixTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_stream_read_with_a_token_gives_the_whole_file(bool onRing)
    {
        (RingFile file, byte[] content) = Open(5 << 20, buffered: false);
        using RingFile _ = file;
        using var token = new CancellationTokenSource();
        byte[] back = onRing ? await _pool.Run(async () => await ReadAsync()) : await ReadAsync();
        Assert.True(content.AsSpan().SequenceEqual(back));

        async Task<byte[]> ReadAsync()
        {
            await using RingStream stream = file.CreateReadStream();
            var all = new MemoryStream();
            await stream.CopyToAsync(all, token.Token);
            return all.ToArray();
        }
    }

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int setrlimit(int resource, in Interop.RLimit limit);

    /// <summary>Without a descriptor left, the zeros cannot be written: the file is as long as it was. The room made for them had made it longer.</summary>
    [LinuxFact]
    public void A_file_that_cannot_be_made_longer_is_as_long_as_it_was()
    {
        const int RLIMIT_NOFILE = 7;
        (RingFile file, byte[] content) = Open(100_000, buffered: true, FileAccess.ReadWrite);
        using RingFile _ = file;
        Assert.Equal(0, Interop.Linux.getrlimit(RLIMIT_NOFILE, out Interop.RLimit limit));
        bool isLonger;
        Assert.Equal(0, setrlimit(RLIMIT_NOFILE, limit with { rlim_cur = 3 }));
        try
        {
            isLonger = file.TrySetValidLength(1 << 20);
        }
        finally
        {
            Assert.Equal(0, setrlimit(RLIMIT_NOFILE, limit));
        }

        Assert.Equal(isLonger ? 1 << 20 : content.Length, file.Length); // a kernel that writes the zeros itself needs none
    }

    // ---- Where a file ends ------------------------------------------------------------------------------------

    // Each said where it would end, and was taken for data though it wrote nothing: the file kept 38 MiB of zeros, that the writer had asked room for
    [LinuxTheory]
    [InlineData("empty")]
    [InlineData("cancelled")]
    [InlineData("failed")]
    public async Task A_write_that_writes_nothing_leaves_the_file_as_long_as_it_was(string how)
    {
        string path = Path.Combine(_dir, "end-" + how);
        byte[] content = Content(2 << 20), other = Content(Page);
        using RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, buffered: true, pool: _pool);
        await using (RingWriter writer = file.CreateWriter())
        {
            await writer.WriteAsync(content);
            switch (how)
            {
                case "empty":
                    await file.WriteAsync(40L << 20, ReadOnlyMemory<byte>.Empty);
                    break;
                case "cancelled":
                    RaceWindow.FileAnswerHook = (op, status, bytes) => op.File == file && op.CancellationToken.CanBeCanceled ? (Interop.Native.HRESULT_OPERATION_ABORTED, 0) : (status, bytes);
                    using (var token = new CancellationTokenSource())
                    {
                        Task<int> writing = file.WriteAsync(40L << 20, other, cancellationToken: token.Token).AsTask();
                        await token.CancelAsync();
                        await Assert.ThrowsAnyAsync<Exception>(() => writing);
                    }

                    break;
                case "failed":
                    RaceWindow.FileAnswerHook = (op, status, bytes) => op.File == file && op.Target is null && op.Kind == OpKind.Write ? (Interop.Posix.StatusFromErrno(EIO), 0) : (status, bytes);
                    await Assert.ThrowsAsync<IoRingException>(() => file.WriteAsync(40L << 20, other).AsTask());
                    break;
            }

            RaceWindow.FileAnswerHook = null;
            await writer.CompleteAsync();
        }

        Assert.Equal(content.Length, file.Length);
        await file.WriteAsync(40L << 20, other); // and one that writes is kept
        await using (RingWriter writer = file.CreateWriter(content.Length))
        {
            await writer.WriteAsync(content);
            await writer.CompleteAsync();
        }

        Assert.Equal((40L << 20) + Page, file.Length);
        var back = new byte[Page];
        await file.ReadAsync(40L << 20, back);
        Assert.Equal(other, back);
    }

    /// <summary>The bytes that a file takes of its disk.</summary>
    private static long OnDisk(string path)
    {
        using var stat = Process.Start(new ProcessStartInfo("stat", ["-c", "%b", path]) { RedirectStandardOutput = true })!;
        return long.Parse(stat.StandardOutput.ReadToEnd()) * 512;
    }

    // Room was made from the end of the file: 258 MiB of the disk, for 2 MiB written
    [LinuxFact]
    public async Task A_writer_that_begins_far_in_a_file_leaves_what_is_before_it_empty()
    {
        string path = Path.Combine(_dir, "far");
        byte[] content = Content(2 << 20);
        using RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, buffered: true, pool: _pool);
        await using RingWriter writer = file.CreateWriter(256L << 20);
        await writer.WriteAsync(content);
        await writer.CompleteAsync(flushToDisk: true);
        Assert.True(writer.ExtendsAhead);
        Assert.Equal((256L << 20) + content.Length, file.Length);
        Assert.InRange(OnDisk(path), 0, 32L << 20);
        var back = new byte[content.Length];
        Assert.Equal(back.Length, await file.ReadAsync(256L << 20, back));
        Assert.Equal(content, back);
    }

    /// <summary>A write waits for the cut of its file in the ring that the cut is then given to: behind that write, it waited for the write, and the write for it.</summary>
    [LinuxFact]
    public async Task A_cut_does_not_wait_behind_what_waits_for_it()
    {
        string path = Path.Combine(_dir, "cut");
        byte[] content = Content(2 << 20), other = Content(Page);
        using RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, buffered: true, pool: _pool);
        await using RingWriter writer = file.CreateWriter();
        await writer.WriteAsync(content);
        Task<int>[] writing = [];
        RaceWindow.Hook = site =>
        {
            if (site != RaceWindow.FileCutting || writing.Length > 0)
                return;
            writing = [.. Enumerable.Range(0, 40).Select(i => file.WriteAsync((8L << 20) + i * Page, other).AsTask())]; // more than the ring has places
            SpinWait.SpinUntil(() => _pool.Rings[0].Waiting >= 40, 2000);
        };
        await writer.CompleteAsync().AsTask().WaitAsync(s_guard);
        RaceWindow.Hook = null;
        Assert.Equal(40, writing.Length);
        await Task.WhenAll(writing).WaitAsync(s_guard);
        Assert.Equal((8L << 20) + 40 * Page, file.Length);
    }

    /// <summary>The writes that come before the file is extended wait for it, and all leave, in their places, whether it can be or not.</summary>
    [LinuxTheory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Writes_wait_for_the_file_to_be_extended(bool cannot, bool onRing)
    {
        string path = Path.Combine(_dir, $"extended-{cannot}-{onRing}");
        byte[] content = Content((90 << 20) + 777); // past the first step
        int extended = 0;
        RaceWindow.FileAnswerHook = (op, status, bytes) =>
        {
            if (op.Kind != OpKind.Allocate)
                return (status, bytes);
            Interlocked.Increment(ref extended);
            return cannot ? (Interop.Posix.StatusFromErrno(28 /* ENOSPC */), 0) : (status, bytes);
        };
        using (RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, pool: _pool))
        {
            if (onRing)
                await _pool.Run(Write);
            else
                await Write();

            async ValueTask Write()
            {
                await using RingWriter writer = file.CreateWriter();
                for (int at = 0; at < content.Length; at += 300_000)
                    await writer.WriteAsync(content.AsMemory(at, Math.Min(300_000, content.Length - at)));
                await writer.CompleteAsync();
                Assert.Equal(!cannot, writer.ExtendsAhead);
            }

            Assert.Equal(content.Length, file.Length);
        }

        Assert.Equal(cannot ? 1 : 2, extended);
        Assert.Equal(content, File.ReadAllBytes(path));
    }

    /// <summary>A writer whose pool, or file, is disposed of while its first writes wait for the extension says so, and ends.</summary>
    [LinuxTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_writer_whose_writes_wait_ends_with_its_pool_or_its_file(bool byThePool)
    {
        for (int round = 0; round < 20; round++)
        {
            var pool = new RingPool(new RingPoolOptions { Rings = 2 });
            string path = Path.Combine(_dir, $"ends-{byThePool}-{round}");
            RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, buffered: true, pool: pool);
            RingWriter writer = file.CreateWriter();
            Task writing = Task.Run(async () =>
            {
                while (true)
                    await writer.WriteAsync(new byte[3 << 20]);
            });
            await Task.Delay(round % 5);
            if (byThePool)
                await pool.DisposeAsync().AsTask().WaitAsync(s_guard);
            else
                file.Dispose();
            await Assert.ThrowsAnyAsync<Exception>(() => writing.WaitAsync(s_guard));
            Assert.IsNotType<TimeoutException>(writing.Exception?.InnerException);
            try
            {
                await writer.DisposeAsync().AsTask().WaitAsync(s_guard);
            }
            catch (Exception e) when (e is ObjectDisposedException or IoRingException)
            {
                // it says it once more
            }

            file.Dispose();
            await pool.DisposeAsync();
            File.Delete(path);
        }
    }
}
