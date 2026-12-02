namespace DiskRing.Tests;

/// <summary>How code that consumes the library meets the rings: where continuations run, and what protects a ring.</summary>
public sealed class ConsumptionTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "diskring-consumption-tests-" + Guid.NewGuid().ToString("N"));

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        return Task.CompletedTask;
    }

    public Task DisposeAsync()
    {
        Directory.Delete(_dir, recursive: true);
        return Task.CompletedTask;
    }

    private static byte[] Content(int length) => Enumerable.Range(0, length).Select(i => (byte)(i * 31 + (i >> 9))).ToArray();

    private string NewContentFile(int length)
    {
        string path = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".bin");
        File.WriteAllBytes(path, Content(length));
        return path;
    }

    private static bool OnRingThread => Thread.CurrentThread.Name?.StartsWith("DiskRing ring", StringComparison.Ordinal) == true;

    [Fact]
    public async Task Thread_pool_callers_with_short_continuations_resume_on_the_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 16, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);

        int onRing = await Task.Run(async () =>
        {
            int count = 0;
            for (int i = 0; i < 200; i++)
            {
                using IoLease page = await file.ReadAsync(i * 4096L, 4096);
                if (OnRingThread)
                    count++;
            }

            return count;
        });

        RingPoolStatistics statistics = pool.GetStatistics();
        Assert.True(onRing > 100, $"only {onRing} of 200 continuations ran on a ring thread");
        Assert.True(statistics.InlineContinuations >= 1); // then the flow lives on the ring: its next reads may not even suspend
        Assert.True(statistics.Operations >= 200);
    }

    [Fact]
    public async Task A_continuation_that_blocks_a_ring_sends_the_next_ones_to_the_thread_pool()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);

        (bool blockedOnRing, int onRingAfterwards) = await Task.Run(async () =>
        {
            using (IoLease first = await file.ReadAsync(0, 4096))
            {
            }

            bool blocked = OnRingThread;
            Thread.Sleep(30); // what a consumer must not do: if this is a ring thread, the ring is held for 30 ms

            int count = 0;
            for (int i = 1; i <= 20; i++)
            {
                using IoLease page = await file.ReadAsync(i * 4096L, 4096);
                if (OnRingThread)
                    count++;
            }

            return (blocked, count);
        });

        // The first continuation normally runs inline (nothing else competes for the ring's budget here).
        if (blockedOnRing)
        {
            RingPoolStatistics statistics = pool.GetStatistics();
            Assert.True(statistics.InlineOverruns >= 1);
            Assert.True(statistics.HandedOverContinuations >= 1);
            Assert.True(onRingAfterwards <= 1, $"{onRingAfterwards} continuations still ran on the ring right after it was blocked for 30 ms");
        }
    }

    [Fact]
    public async Task Code_started_on_a_ring_stays_on_it_even_when_it_is_slow()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 16, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);

        bool stayed = await pool.Run(async () =>
        {
            int thread = Environment.CurrentManagedThreadId;
            bool same = OnRingThread;
            for (int i = 0; i < 10; i++)
            {
                using (IoLease page = await file.ReadAsync(i * 4096L, 4096))
                    same &= Environment.CurrentManagedThreadId == thread;
                Thread.Sleep(2); // slow on purpose: code that asked for a ring keeps it
            }

            return same;
        });

        Assert.True(stayed);
        Assert.Equal(0, pool.GetStatistics().HandedOverContinuations);
    }

    [Fact]
    public async Task Awaiting_something_else_after_an_inline_resume_does_not_come_back_to_the_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);

        (bool onRingAfterRead, bool onRingAfterDelay) = await Task.Run(async () =>
        {
            using (IoLease page = await file.ReadAsync(0, 4096))
            {
            }

            bool afterRead = OnRingThread;
            await Task.Delay(5);
            return (afterRead, OnRingThread);
        });

        Assert.False(onRingAfterDelay, $"a timer continuation ran on a ring thread (after the read: on ring = {onRingAfterRead})");
    }

    [Fact]
    public async Task Scans_read_large_chunks_whatever_the_size_of_the_pool_buffers()
    {
        byte[] content = Content((3 << 20) + 123);
        string path = Path.Combine(_dir, "scan.bin");
        File.WriteAllBytes(path, content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(path, pool: pool);

        var lengths = new List<int>();
        var copy = new MemoryStream();
        await foreach (IoBlock chunk in file.ScanAsync())
        {
            lengths.Add(chunk.Length);
            copy.Write(chunk.Span);
        }

        Assert.Equal([1 << 20, 1 << 20, 1 << 20, 123], lengths);
        Assert.Equal(content, copy.ToArray());
    }

    [Fact]
    public async Task Many_concurrent_scans_and_streams_share_the_pool()
    {
        byte[] content = Content((2 << 20) + 4097);
        string path = Path.Combine(_dir, "many.bin");
        File.WriteAllBytes(path, content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, pool: pool);

        byte[][] copies = await Task.WhenAll(Enumerable.Range(0, 12).Select(i => Task.Run(async () =>
        {
            var copy = new MemoryStream();
            if (i % 2 == 0)
            {
                await foreach (IoBlock chunk in file.ScanAsync(chunkSize: 64 * 1024))
                    copy.Write(chunk.Span);
            }
            else
            {
                await using RingStream stream = file.CreateReadStream();
                await stream.CopyToAsync(copy);
            }

            return copy.ToArray();
        })));

        foreach (byte[] copy in copies)
            Assert.Equal(content, copy);
    }
}
