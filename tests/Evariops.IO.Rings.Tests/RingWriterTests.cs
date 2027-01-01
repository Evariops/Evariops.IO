namespace Evariops.IO.Rings.Tests;

/// <summary>
/// What a <see cref="RingWriter"/> leaves in its file: its bytes, those of the others, and the truth about what failed.
/// </summary>
public sealed class RingWriterTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-writer-" + Guid.NewGuid().ToString("N"));
    private RingPool _pool = null!;

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 4, BufferSize = 4096 });
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        await _pool.DisposeAsync();
        Directory.Delete(_dir, recursive: true);
    }

    private string NewPath() => Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".bin");

    private static byte[] Content(int length, int seed = 1) => Enumerable.Range(0, length).Select(i => (byte)(i * 31 + (i >> 9) + seed)).ToArray();

    private string NewContentFile(int length)
    {
        string path = NewPath();
        File.WriteAllBytes(path, Content(length));
        return path;
    }

    // A small new file was extended by 64 MiB before its only write, then cut: 40 to 60 us of the 450 it takes
    [LinuxFact]
    public async Task A_file_is_not_extended_ahead_of_its_last_write()
    {
        foreach ((int length, bool ahead) in new[] { (5_000, false), (3 << 20, true) })
        {
            string path = NewPath();
            byte[] content = Content(length);
            using (RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, pool: _pool))
            {
                await using RingWriter writer = file.CreateWriter();
                await writer.WriteAsync(content);
                await writer.CompleteAsync(flushToDisk: true);
                Assert.Equal(ahead, writer.ExtendsAhead);
                Assert.Equal(length, file.Length);
            }

            Assert.Equal(content, File.ReadAllBytes(path));
        }
    }

    // The first of two writers to complete cut the file at its own end, or at the length the file had when it started: what
    // the other one had written beyond was lost (2 MiB left of 132), and both completions succeeded.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Two_writers_of_one_file_keep_each_others_bytes(bool lowFirst)
    {
        const int High = 80 << 20; // beyond what the low one extends the file by
        string path = NewPath();
        byte[] low = Content((1 << 20) + 100), high = Content((1 << 20) + 300, seed: 7);
        using (RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, pool: _pool))
        {
            await using RingWriter first = file.CreateWriter(0), second = file.CreateWriter(High);
            await first.WriteAsync(low);
            await second.WriteAsync(high);
            await (lowFirst ? first : second).CompleteAsync();
            await (lowFirst ? second : first).CompleteAsync(flushToDisk: true);
            Assert.Equal(High + high.Length, file.Length);
        }

        byte[] all = File.ReadAllBytes(path);
        Assert.True(all.AsSpan(0, low.Length).SequenceEqual(low), "the low writer's bytes");
        Assert.True(all.AsSpan(High).SequenceEqual(high), "the high writer's bytes");
    }

    // The same with the file's own writes, issued while the writer completes: none is cut, whichever comes first.
    [Fact]
    public async Task Writes_beyond_a_writer_that_completes_stay_in_the_file()
    {
        using RingMemory block = RingMemory.Allocate(4096);
        block.Memory.Span.Fill(9);
        for (int round = 0; round < 60; round++)
        {
            string path = NewPath();
            using (RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, pool: _pool))
            {
                await using RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096);
                await writer.WriteAsync(new byte[5000]);
                int last = 2 + round % 5;
                Task[] writes = Enumerable.Range(2, last - 1).Select(i => Task.Run(async () => await file.WriteAsync(i * 4096L, block.Memory))).ToArray();
                await writer.CompleteAsync();
                await Task.WhenAll(writes).WaitAsync(Eventually.Guard);
                Assert.Equal((last + 1) * 4096L, file.Length);
            }

            Assert.Equal(9, File.ReadAllBytes(path)[^1]);
        }
    }

    // An unbuffered file is written by whole sectors: the end of the last one was written as zeros, over what the file held.
    [Theory]
    [InlineData(100, 65_536)]
    [InlineData(5_000, 5_100)]
    [InlineData(4_096, 65_536)]
    public async Task A_writer_that_ends_inside_the_file_leaves_the_bytes_after_it(int length, int fileLength)
    {
        string path = NewContentFile(fileLength);
        byte[] written = Content(length, seed: 99), before = File.ReadAllBytes(path);
        using (RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: _pool))
        {
            await using RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096);
            await writer.WriteAsync(written);
            await writer.CompleteAsync();
        }

        byte[] after = File.ReadAllBytes(path);
        Assert.Equal(fileLength, after.Length);
        Assert.True(after.AsSpan(0, length).SequenceEqual(written));
        Assert.True(after.AsSpan(length).SequenceEqual(before.AsSpan(length)), "the bytes after the writer's end");
    }

    [Fact]
    public async Task A_writer_that_cannot_read_back_the_end_of_its_last_sector_says_so_and_erases_nothing()
    {
        string path = NewContentFile(65_536);
        byte[] before = File.ReadAllBytes(path);
        using (RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Write, pool: _pool))
        {
            RingWriter writer = file.CreateWriter();
            await writer.WriteAsync(new byte[100]);
            IOException error = await Assert.ThrowsAsync<IOException>(async () => await writer.CompleteAsync());
            Assert.Contains("open the file for reading too", error.Message, StringComparison.Ordinal);
            await writer.DisposeAsync(); // reported already: not again
        }

        Assert.Equal(before, File.ReadAllBytes(path));
    }

    // The failure was reported once: the next CompleteAsync(flushToDisk: true) succeeded, over a hole in the file.
    [Fact]
    public async Task A_write_that_failed_is_reported_by_every_call()
    {
        using RingFile file = RingFile.Open(NewContentFile(65_536), FileMode.Open, FileAccess.Read, pool: _pool); // no write can succeed
        RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096);
        await writer.WriteAsync(new byte[4096]);
        for (int i = 0; i < 3; i++)
            await Assert.ThrowsAsync<IoRingException>(async () => await writer.CompleteAsync(flushToDisk: true));
        await writer.DisposeAsync();
    }

    [Fact]
    public async Task A_failure_nobody_has_seen_is_thrown_by_the_dispose()
    {
        using RingFile file = RingFile.Open(NewContentFile(65_536), FileMode.Open, FileAccess.Read, pool: _pool);
        RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096);
        await writer.WriteAsync(new byte[4096]);
        await Assert.ThrowsAsync<IoRingException>(async () => await writer.DisposeAsync());
    }

    // The second call returned at once, whatever it was asked: nothing was flushed, and its caller took the file for durable.
    [Fact]
    public async Task Completing_again_with_a_flush_flushes()
    {
        using RingFile file = RingFile.Open(NewContentFile(65_536), FileMode.Open, FileAccess.ReadWrite, pool: _pool);
        await using RingWriter writer = file.CreateWriter();
        await writer.WriteAsync(new byte[4096]);
        await writer.CompleteAsync();
        await Task.Delay(50); // a ring counts its completions at the end of its reap
        long before = Operations();
        await writer.CompleteAsync(flushToDisk: true);
        Assert.True(await Eventually.Until(() => Operations() > before, TimeSpan.FromSeconds(5)), "no flush was issued");
    }

    private long Operations() => _pool.AllRings.Sum(r => r.Completions);

    // With 100 bytes in front, a buffer cannot give its whole size any more: the span came back shorter than asked.
    [Fact]
    public async Task GetSpan_throws_when_it_cannot_give_what_was_asked()
    {
        using RingFile file = RingFile.Open(NewPath(), FileMode.CreateNew, FileAccess.ReadWrite, pool: _pool);
        await using RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 65_536);
        writer.GetSpan();
        writer.Advance(100);
        Assert.Throws<ArgumentOutOfRangeException>(() => writer.GetSpan(65_536).Length);
        Assert.True(writer.GetSpan(65_536 - 100).Length >= 65_536 - 100);
    }

    // The writer had made the file longer than its data itself, and took what lay there for the data of others: it wanted
    // to read it back, which this file does not allow, and its last bytes were never written.
    [Theory]
    [InlineData(FileAccess.Write)]
    [InlineData(FileAccess.ReadWrite)]
    public async Task A_writer_of_several_buffers_ends_where_its_data_does(FileAccess access)
    {
        string path = NewPath();
        byte[] content = Content((3 << 20) + 100);
        using (RingFile file = RingFile.Open(path, FileMode.CreateNew, access, pool: _pool))
        {
            RingWriter writer = file.CreateWriter();
            await writer.WriteAsync(content);
            await writer.CompleteAsync();
            await writer.DisposeAsync();
        }

        Assert.True(File.ReadAllBytes(path).AsSpan().SequenceEqual(content));
    }

    // On Linux a writer makes the file longer ahead of its writes, and cuts it when it completes. It cannot in a closed
    // file, and said nothing: the file ended with tens of megabytes of zeros.
    [LinuxFact]
    public async Task A_writer_whose_file_was_closed_says_that_its_end_was_not_set()
    {
        RingFile file = RingFile.Open(NewPath(), FileMode.CreateNew, FileAccess.ReadWrite, pool: _pool);
        RingWriter writer = file.CreateWriter();
        await writer.WriteAsync(Content(2 << 20)); // whole buffers: nothing is left to write
        file.Dispose();
        for (int i = 0; i < 2; i++)
            await Assert.ThrowsAsync<ObjectDisposedException>(async () => await writer.CompleteAsync());
        await writer.DisposeAsync();
    }

    // Thrown to the caller that filled the buffer, then forgotten: the completion succeeded without it.
    [Fact]
    public async Task A_buffer_that_was_refused_is_reported_by_the_completion_too()
    {
        RingFile file = RingFile.Open(NewContentFile(65_536), FileMode.Open, FileAccess.ReadWrite, pool: _pool);
        RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096);
        file.Dispose();
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await writer.WriteAsync(new byte[4096]));
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await writer.CompleteAsync());
        await writer.DisposeAsync();
    }

    [Fact]
    public void A_writer_that_cannot_start_keeps_no_memory()
    {
        RingFile file = RingFile.Open(NewPath(), FileMode.CreateNew, FileAccess.ReadWrite, pool: _pool);
        file.Dispose();
        long before = _pool.NativeBytes;
        Assert.Throws<ObjectDisposedException>(() => file.CreateWriter());
        Assert.Equal(before, _pool.NativeBytes);
    }

    private sealed class Held(ManualResetEventSlim until) : RingWorkItem
    {
        public override void Execute() => until.Wait();
    }

    // The token was looked at before the wait only: behind a device that does not answer, the caller waited with it
    [Fact]
    public async Task A_wait_for_a_buffer_is_cancelled_and_the_writer_goes_on()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        string path = NewPath();
        byte[] content = Content(5 * 4096);
        using (RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, pool: pool))
        await using (RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096))
        {
            var until = new ManualResetEventSlim(); // not disposed of: its ring may still be on its way to it, or back
            pool.Rings[0].Post(new Held(until)); // nothing is written meanwhile
            await writer.WriteAsync(content.AsMemory(0, 2 * 4096));
            for (int i = 0; i < 3; i++) // each wait has its own
            {
                using var giveUp = new CancellationTokenSource(20);
                OperationCanceledException given = await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await writer.FlushAsync(giveUp.Token));
                Assert.Equal(giveUp.Token, given.CancellationToken);
            }

            ValueTask waits = writer.FlushAsync();
            Assert.False(waits.IsCompleted); // the tokens of before say nothing to this one
            until.Set();
            await waits.AsTask().WaitAsync(Eventually.Guard);
            using var kept = new CancellationTokenSource();
            await writer.WriteAsync(content.AsMemory(2 * 4096), kept.Token);
            await writer.CompleteAsync();
        }

        Assert.Equal(content, await File.ReadAllBytesAsync(path));
    }

    // Ordinary code goes on on the ring that completes what it waits for. Nothing completes a wait that is cancelled: it went on inside the call to Cancel, on the thread of whoever cancels, and in the locks they have
    [Fact]
    public async Task Who_cancels_a_wait_does_not_run_what_follows_it()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        for (int i = 0; i < 10; i++)
        {
            using RingFile file = RingFile.Open(NewPath(), FileMode.CreateNew, FileAccess.ReadWrite, pool: pool);
            await using RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096);
            var until = new ManualResetEventSlim(); // not disposed of: its ring may still be on its way to it, or back
            using var giveUp = new CancellationTokenSource();
            var waits = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int resumedOn = 0;
            Task flow = Task.Run(Flow); // without the context of the test, which would take it back
            await waits.Task.WaitAsync(Eventually.Guard);
            int canceller = await Task.Run(() =>
            {
                giveUp.Cancel();
                return resumedOn == Environment.CurrentManagedThreadId ? -1 : Environment.CurrentManagedThreadId;
            });
            await flow.WaitAsync(Eventually.Guard);
            until.Set();
            Assert.NotEqual(-1, canceller);

            async Task Flow()
            {
                while (RingThread.Current is null)
                    (await file.ReadAsync(0, 4096)).Dispose(); // on the ring from here, unless it ended before it was awaited
                RingThread.Current.Post(new Held(until)); // it takes no completion after this piece
                await writer.WriteAsync(new byte[2 * 4096]);
                ValueTask wait = writer.FlushAsync(giveUp.Token);
                waits.SetResult();
                try
                {
                    await wait;
                }
                catch (OperationCanceledException)
                {
                    resumedOn = Environment.CurrentManagedThreadId;
                }
            }
        }
    }

    // The writes that end and the token that cancels race for each wait: it ends once, one way or the other
    [Fact]
    public async Task Waits_cancelled_as_buffers_come_back_lose_nothing()
    {
        string path = NewPath();
        byte[] content = Content(4096);
        const int Rounds = 3000;
        int cancelled = 0;
        using (RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, pool: _pool))
        await using (RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096))
        {
            for (int i = 0; i < Rounds; i++)
            {
                using var giveUp = new CancellationTokenSource();
                Task cancel = Task.Run(giveUp.Cancel);
                try
                {
                    await writer.FlushAsync(giveUp.Token).AsTask().WaitAsync(Eventually.Guard);
                }
                catch (OperationCanceledException)
                {
                    cancelled++;
                }

                await cancel;
                await writer.FlushAsync().AsTask().WaitAsync(Eventually.Guard);
                await writer.WriteAsync(content);
            }

            await writer.CompleteAsync();
        }

        Assert.Equal((long)Rounds * 4096, new FileInfo(path).Length);
        Assert.InRange(cancelled, 0, Rounds);
    }
}
