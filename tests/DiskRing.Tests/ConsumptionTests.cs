namespace DiskRing.Tests;

/// <summary>How code that consumes the library meets the rings: where continuations run, and what protects a ring.</summary>
[Collection("Alone")]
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
        // On a loaded machine a preempted ring thread can overrun its inline budget: the ring then stops inlining for a
        // while, by design. Only an overrun excuses fewer continuations on the ring.
        Assert.True(onRing > 100 || statistics.InlineOverruns > 0, $"only {onRing} of 200 continuations ran on a ring thread, and no overrun explains it");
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

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_solo_flow_gets_the_same_results_through_direct_calls_and_through_the_ring(bool direct)
    {
        byte[] content = Content(10_000); // not a multiple of the sector size: the last read is short

        // A direct call slower than 1 ms (a loaded machine) suspends the direct path for a second, by design: then the
        // flow runs again on a fresh file and pool, at most three times.
        for (int attempt = 1; ; attempt++)
        {
            (int shortRead, string atEnd, bool written, long directOps) = await Flow(attempt);
            Assert.Equal(10_000 - 8192, shortRead);
            Assert.Equal("error 0x80070026", atEnd); // ERROR_HANDLE_EOF, on both paths
            Assert.True(written);
            if (!direct)
            {
                Assert.Equal(0, directOps);
                return;
            }

            if (directOps >= 5)
                return;
            Assert.True(attempt < 3, $"only {directOps} direct operations, three times");
        }

        async Task<(int, string, bool, long)> Flow(int attempt)
        {
            string path = Path.Combine(_dir, $"solo-{direct}-{attempt}.bin");
            File.WriteAllBytes(path, content);
            await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096, DirectIo = direct });
            using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, pool: pool);

            (int shortRead, string atEnd, bool written) = await pool.Run(async () =>
            {
                // dependent reads, one after the other: after a few of them a ring with direct I/O stops using the ring
                for (int i = 0; i < 40; i++)
                {
                    int offset = i % 2 * 4096;
                    using IoLease page = await file.ReadAsync(offset, 4096);
                    Assert.Equal(4096, page.Length);
                    Assert.True(page.Span.SequenceEqual(content.AsSpan(offset, 4096)));
                }

                int tail;
                using (IoLease last = await file.ReadAsync(8192, 4096))
                {
                    tail = last.Length;
                    Assert.True(last.Span.SequenceEqual(content.AsSpan(8192)));
                }

                string end;
                try
                {
                    using IoLease beyond = await file.ReadAsync(12288, 4096);
                    end = $"read {beyond.Length} bytes";
                }
                catch (IoRingException e)
                {
                    end = $"error 0x{e.HResult:X8}";
                }

                using RingMemory memory = RingMemory.Allocate(4096);
                memory.GetSpan().Fill(0x5A);
                Assert.Equal(4096, await file.WriteAsync(4096, memory.Memory, writeThrough: true));
                Assert.Equal(4096, await file.WriteAsync(4096, memory.Memory));
                using IoLease check = await file.ReadAsync(4096, 4096);
                return (tail, end, check.Span.IndexOfAnyExcept((byte)0x5A) < 0);
            });

            return (shortRead, atEnd, written, pool.GetStatistics().DirectOperations);
        }
    }

    [Fact]
    public async Task Operations_issued_together_stay_concurrent_on_a_ring_with_direct_io()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);

        long directAfterPairs = await pool.Run(async () =>
        {
            for (int i = 0; i < 40; i++)
            {
                // two reads issued before either result is read: a ring must never run them one after the other
                ValueTask<IoLease> a = file.ReadAsync(i * 8192L, 4096);
                ValueTask<IoLease> b = file.ReadAsync(i * 8192L + 4096, 4096);
                using IoLease first = await a;
                using IoLease second = await b;
            }

            return pool.GetStatistics().DirectOperations;
        });

        Assert.Equal(0, directAfterPairs);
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
        await foreach (IoBlock chunk in file.ScanAsync(chunkSize: 1 << 20))
        {
            lengths.Add(chunk.Length);
            copy.Write(chunk.Span);
        }

        Assert.Equal([1 << 20, 1 << 20, 1 << 20, 123], lengths);
        Assert.Equal(content, copy.ToArray());
    }

    [Fact]
    public async Task A_queue_limit_refuses_operations_instead_of_queueing_them()
    {
        byte[] content = Content(4 << 20);
        string path = Path.Combine(_dir, "limit.bin");
        File.WriteAllBytes(path, content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 4, Buffers = 4, BufferSize = 4096, QueueLimit = 8 });
        using RingFile file = RingFile.Open(path, pool: pool);

        // 400 reads issued at once on one ring that keeps 4 in the kernel and lets 8 wait
        (int completed, int refused, bool intact) = await pool.Run(async () =>
        {
            var reads = new List<(long Offset, ValueTask<IoLease> Read)>();
            int refusedNow = 0;
            for (int i = 0; i < 400; i++)
            {
                try
                {
                    reads.Add((i * 4096L, file.ReadAsync(i * 4096L, 4096)));
                }
                catch (RingOverloadedException)
                {
                    refusedNow++;
                }
            }

            bool ok = true;
            foreach ((long offset, ValueTask<IoLease> read) in reads)
            {
                using IoLease page = await read;
                ok &= page.Span.SequenceEqual(content.AsSpan((int)offset, 4096));
            }

            return (reads.Count, refusedNow, ok);
        });

        Assert.True(intact);
        Assert.Equal(400, completed + refused);
        Assert.InRange(completed, 12, 20); // 4 in flight + 8 waiting, a little more if some completed meanwhile
        RingPoolStatistics statistics = pool.GetStatistics();
        Assert.Equal(refused, statistics.RefusedOperations);
        Assert.Equal(0, statistics.Waiting);
        Assert.Equal(0, statistics.InFlight);

        // the ring is idle again: nothing is refused
        using IoLease after = await file.ReadAsync(0, 4096);
        Assert.Equal(4096, after.Length);
    }

    [Fact]
    public async Task Thread_pool_callers_find_an_idle_ring_and_submit_themselves()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, ResumeCallersOnRing = false });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);

        for (int i = 0; i < 50; i++)
        {
            // each read starts on this (non-ring) thread while the ring sleeps
            Assert.Equal(4096, await Task.Run(async () => await file.ReadAsync(i * 4096L, memory.Memory)));
            await Task.Delay(1);
        }

        RingPoolStatistics statistics = pool.GetStatistics();
        if (pool.Backend.StartsWith("io_uring", StringComparison.Ordinal))
            Assert.Equal(0, statistics.CallerSubmissions); // io_uring ties a request to its submitting thread: only rings submit
        else
            Assert.True(statistics.CallerSubmissions >= 25, $"only {statistics.CallerSubmissions} of 50 operations were submitted by their caller");
    }

    [Fact]
    public async Task A_scan_grows_its_chunks_while_the_consumer_keeps_up_with_the_device()
    {
        byte[] content = Content(48 << 20);
        string path = Path.Combine(_dir, "fast.bin");
        File.WriteAllBytes(path, content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(path, pool: pool);

        var lengths = new List<int>();
        long position = 0;
        bool intact = true;
        await foreach (IoBlock chunk in file.ScanAsync())
        {
            lengths.Add(chunk.Length);
            intact &= chunk.Offset == position && chunk.Span.SequenceEqual(content.AsSpan((int)position, chunk.Length));
            position += chunk.Length;
        }

        Assert.True(intact);
        Assert.Equal(content.Length, position);
        Assert.Equal(128 << 10, lengths[0]);
        Assert.Equal(4 << 20, lengths.Max()); // a consumer that only compares bytes waits for the device: the chunks grow to the limit
    }

    [Fact]
    public async Task A_scan_keeps_a_small_window_for_a_consumer_slower_than_the_device()
    {
        string path = NewContentFile(4 << 20);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(path, pool: pool);

        var lengths = new List<int>();
        await foreach (IoBlock chunk in file.ScanAsync())
        {
            lengths.Add(chunk.Length);
            await Task.Delay(5); // the next chunk is ready long before the consumer asks for it
        }

        Assert.Equal(4 << 20, lengths.Sum());
        Assert.True(lengths.Max() <= 256 << 10, $"a slow consumer got chunks of {lengths.Max()} bytes");
    }

    [Fact]
    public async Task A_stream_copied_on_a_ring_stays_on_it_and_grows_its_chunks()
    {
        byte[] content = Content(48 << 20);
        string path = Path.Combine(_dir, "copy.bin");
        File.WriteAllBytes(path, content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(path, pool: pool);
        var sink = new RecordingStream();

        await pool.Run(async () =>
        {
            await using RingStream stream = file.CreateReadStream();
            await stream.CopyToAsync(sink);
        });

        Assert.Equal(content.Length, sink.Sizes.Sum(s => (long)s));
        Assert.True(sink.OffRing == 0, $"{sink.OffRing} of {sink.Sizes.Count} writes ran off the ring");
        Assert.True(sink.Sizes.Max() == 4 << 20, $"largest chunk {sink.Sizes.Max()}, {sink.Sizes.Count} writes");
    }

    private sealed class RecordingStream : Stream
    {
        public List<int> Sizes { get; } = [];

        public int OffRing { get; private set; }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Sizes.Add(buffer.Length);
            if (!OnRingThread)
                OffRing++;
            return default;
        }

        public override bool CanRead => false;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override long Length => throw new NotSupportedException();

        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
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
