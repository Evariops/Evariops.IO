using System.Runtime.InteropServices;

namespace Evariops.IO.Rings.Tests;

public sealed class RingFileTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-tests-" + Guid.NewGuid().ToString("N"));
    private RingPool _pool = null!;

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 16, BufferSize = 64 * 1024 });
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        await _pool.DisposeAsync();
        Directory.Delete(_dir, recursive: true);
    }

    private string NewPath() => Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".bin");

    private static byte Expected(long position) => (byte)(position * 31 + (position >> 9));

    private string NewContentFile(int length)
    {
        string path = NewPath();
        File.WriteAllBytes(path, Enumerable.Range(0, length).Select(i => Expected(i)).ToArray());
        return path;
    }

    private RingFile Open(string path, FileAccess access = FileAccess.Read, bool buffered = false) =>
        RingFile.Open(path, FileMode.Open, access, FileShare.ReadWrite, buffered, _pool);

    // ---- consumers off the rings (pump mode: lock-free hand-over between the ring and the consumer) ----

    [Fact]
    public async Task Off_ring_consumers_of_scans_and_multi_reads_get_every_block_and_may_stop_early()
    {
        const int size = 8 << 20;
        string path = NewContentFile(size);
        using RingFile file = Open(path);
        long[] offsets = Enumerable.Range(0, size / 65536).Select(i => (long)i * 65536).OrderBy(_ => Random.Shared.Next()).ToArray();

        await Parallel.ForAsync(0, 48, new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (task, _) =>
        {
            var random = new Random(task);
            int stopAfter = task % 3 == 0 ? random.Next(1, 20) : int.MaxValue; // a third stop early: the window is disposed mid-flight
            int seen = 0;
            if (task % 2 == 0)
            {
                long expected = 0;
                await foreach (IoBlock block in file.ScanAsync())
                {
                    Assert.Equal(expected, block.Offset); // file order
                    Assert.Equal(Expected(block.Offset + block.Length - 1), block.Span[^1]);
                    expected += block.Length;
                    if (random.Next(4) == 0)
                        await Task.Yield(); // a consumer of varying pace
                    if (++seen == stopAfter)
                        break;
                }

                if (stopAfter == int.MaxValue)
                    Assert.Equal(size, expected);
            }
            else
            {
                var done = new HashSet<long>();
                await foreach (IoBlock block in file.ReadManyAsync(offsets, 65536))
                {
                    Assert.True(done.Add(block.Offset));
                    Assert.Equal(Expected(block.Offset + 4097), block.Span[4097]);
                    if (random.Next(4) == 0)
                        await Task.Delay(random.Next(2));
                    if (++seen == stopAfter)
                        break;
                }

                if (stopAfter == int.MaxValue)
                    Assert.Equal(offsets.Length, done.Count);
            }
        });
    }

    // A work item is in one inbox at a time (a lock-free intrusive stack): a second DisposeAsync issued before the first
    // one ran posted the same item twice, which links it to itself. Now the second call does nothing.
    [Fact]
    public async Task Disposing_an_off_ring_enumerator_twice_at_once_is_harmless()
    {
        string path = NewContentFile(1 << 20);
        using RingFile file = Open(path);
        for (int round = 0; round < 20; round++)
        {
            await Task.Run(async () =>
            {
                IAsyncEnumerator<IoBlock> blocks = (round % 2 == 0 ? file.ScanAsync(0, -1, 65536) : file.ReadManyAsync(new long[] { 0, 65536, 131072 }, 4096)).GetAsyncEnumerator();
                Assert.True(await blocks.MoveNextAsync());
                ValueTask first = blocks.DisposeAsync();
                ValueTask second = blocks.DisposeAsync();
                await first;
                await second;
            }).WaitAsync(TimeSpan.FromSeconds(10));
        }

        using IoLease after = await file.ReadAsync(0, 4096); // the ring still serves
        Assert.Equal(Expected(0), after.Span[0]);
    }

    // ---- single operations ---------------------------------------------------------------------

    [Fact]
    public async Task Leased_read_from_any_thread_returns_the_file_bytes()
    {
        using RingFile file = Open(NewContentFile(1 << 20));
        using IoLease lease = await file.ReadAsync(8192, 4096);
        Assert.Equal(4096, lease.Length);
        for (int i = 0; i < lease.Length; i++)
            Assert.Equal(Expected(8192 + i), lease.Span[i]);
    }

    [Fact]
    public async Task Read_into_caller_memory_works_on_and_off_ring()
    {
        using RingFile file = Open(NewContentFile(1 << 20));
        using RingMemory memory = RingMemory.Allocate(4096);

        int bytes = await file.ReadAsync(4096, memory.Memory);
        Assert.Equal(4096, bytes);
        Assert.Equal(Expected(4096), memory.GetSpan()[0]);

        int onRing = await _pool.Run(async () => await file.ReadAsync(12288, memory.Memory));
        Assert.Equal(4096, onRing);
        Assert.Equal(Expected(12288 + 4095), memory.GetSpan()[4095]);
    }

    // Linux: a ring registers each RingMemory it reads into or writes from once it is used again (1,024 places per ring).
    // More blocks than places, places freed by Dispose (on the ring and from another thread) and taken again, slices inside
    // a block, and writes: every byte must be where it belongs.
    [Fact]
    public async Task Caller_memory_reads_and_writes_right_through_registered_places_and_beyond()
    {
        using RingFile file = Open(NewContentFile(1 << 20));
        string written = NewPath();
        File.WriteAllBytes(written, new byte[1 << 20]);
        using RingFile output = Open(written, FileAccess.ReadWrite);
        var kept = new List<RingMemory>();

        await _pool.Run(async () =>
        {
            var blocks = new List<RingMemory>();
            for (int i = 0; i < 1100; i++)
            {
                RingMemory block = RingMemory.Allocate(4096);
                blocks.Add(block);
                long offset = (i % 256) * 4096L;
                Assert.Equal(4096, await file.ReadAsync((offset + 4096) % (1 << 20), block.Memory)); // its first use: a plain read
                Assert.Equal(4096, await file.ReadAsync(offset, block.Memory)); // again: through its registered place
                Assert.Equal(Expected(offset), block.GetSpan()[0]);
                Assert.Equal(Expected(offset + 4095), block.GetSpan()[4095]);
            }

            for (int i = 0; i < 600; i++)
                ((IDisposable)blocks[i]).Dispose(); // on the ring: its places are free at once
            for (int i = 0; i < 600; i++)
            {
                using RingMemory again = RingMemory.Allocate(8192);
                long offset = (i % 128) * 8192L;
                Assert.Equal(4096, await file.ReadAsync(offset + 4096, again.Memory.Slice(4096))); // inside the block
                Assert.Equal(Expected(offset + 4096), again.GetSpan()[4096]);
                again.GetSpan()[4096..].Fill((byte)i);
                Assert.Equal(4096, await output.WriteAsync(offset, again.Memory.Slice(4096)));
            }

            kept.AddRange(blocks.Skip(600));
        });

        foreach (RingMemory block in kept)
            ((IDisposable)block).Dispose(); // off the ring: posted to it

        for (int j = 0; j < 128; j += 13)
        {
            int lastWriter = j + 128 * ((599 - j) / 128); // the writes of i and i + 128 go to the same place
            using IoLease check = await output.ReadAsync(j * 8192L, 4096);
            Assert.True(check.Span.IndexOfAnyExcept((byte)lastWriter) < 0);
        }

        using RingMemory last = RingMemory.Allocate(4096);
        Assert.Equal(4096, await _pool.Run(async () => await file.ReadAsync(65536, last.Memory)));
        Assert.Equal(Expected(65536 + 17), last.GetSpan()[17]);
    }

    [Fact]
    public async Task Write_then_flush_then_read_back()
    {
        string path = NewPath();
        File.WriteAllBytes(path, new byte[64 * 1024]);
        using RingFile file = Open(path, FileAccess.ReadWrite);
        using RingMemory data = RingMemory.Allocate(4096);
        data.GetSpan().Fill(0xAB);

        Assert.Equal(4096, await file.WriteAsync(16384, data.Memory));
        await file.FlushAsync();

        using IoLease lease = await file.ReadAsync(16384, 4096);
        Assert.True(lease.Span.IndexOfAnyExcept((byte)0xAB) < 0);
    }

    [Fact]
    public async Task Lease_memory_can_be_written_back_without_copy()
    {
        string path = NewContentFile(64 * 1024);
        using RingFile file = Open(path, FileAccess.ReadWrite);
        using (IoLease page = await file.ReadAsync(4096, 4096))
        {
            page.Span[0] = 0x5A;
            await file.WriteAsync(4096, page.Memory);
        }

        using IoLease check = await file.ReadAsync(4096, 4096);
        Assert.Equal(0x5A, check.Span[0]);
        Assert.Equal(Expected(4097), check.Span[1]);
    }

    [Fact]
    public async Task Misaligned_requests_on_unbuffered_files_throw_before_any_io()
    {
        using RingFile file = Open(NewContentFile(64 * 1024));
        Assert.Throws<ArgumentException>(() => file.ReadAsync(100, 4096));
        using RingMemory memory = RingMemory.Allocate(8192);
        Assert.Throws<ArgumentException>(() => file.ReadAsync(0, memory.Memory[1..4097]));
        using IoLease lease = await file.ReadAsync(0, 4096); // still usable
        Assert.Equal(4096, lease.Length);
    }

    [Fact]
    public async Task Buffered_files_accept_any_offset_and_length()
    {
        using RingFile file = Open(NewContentFile(10_000), buffered: true);
        using IoLease lease = await file.ReadAsync(123, 777);
        Assert.Equal(777, lease.Length);
        Assert.Equal(Expected(123), lease.Span[0]);
        Assert.Equal(Expected(123 + 776), lease.Span[776]);
    }

    // At or past the end of the file a read returns 0 bytes, as every read API of .NET does: a loop that reads until 0 ends
    [Fact]
    public async Task A_read_past_the_end_of_the_file_returns_0_bytes()
    {
        using RingFile file = Open(NewContentFile(4096));
        using RingMemory memory = RingMemory.Allocate(4096);
        Assert.Equal(0, await file.ReadAsync(1L << 30, memory.Memory));
        Assert.Equal(0, await file.ReadAsync(4096, memory.Memory)); // exactly at the end

        IoLease empty = await file.ReadAsync(1L << 30, 4096);
        Assert.Equal(0, empty.Length);
        Assert.True(empty.Span.IsEmpty);
        empty.Dispose(); // holds no buffer: nothing to give back
        empty.Dispose();
    }

    [Theory]
    [InlineData(ResumeMode.Ring)]
    [InlineData(ResumeMode.ThreadPool)]
    public async Task A_loop_that_reads_until_0_bytes_ends(ResumeMode mode)
    {
        string path = NewContentFile(10_000); // the last read is short, the next one returns 0
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Resume = mode });
        using RingFile file = RingFile.Open(path, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        long offset = 0, total = 0;
        int reads = 0;
        while (true) // unbuffered: the offset stays aligned, the short read is the last one with data
        {
            int n = await file.ReadAsync(offset, memory.Memory);
            if (n == 0)
                break;
            Assert.Equal(Expected(offset), memory.GetSpan()[0]);
            total += n;
            offset += 4096;
            Assert.True(++reads <= 3, "the loop did not end");
        }

        Assert.Equal(10_000, total);
        await Task.WhenAll(Enumerable.Range(0, 3).Select(async b =>
        {
            await foreach (IoBlock block in file.ReadManyAsync(new long[] { 0, 4096, 8192, 12288, 1L << 30 }.AsMemory(), 4096))
                Assert.Equal(block.Offset >= 12288 ? 0 : block.Offset == 8192 ? 10_000 - 8192 : 4096, block.Length);
        }));
    }

    [Fact]
    public async Task A_cancelled_token_cancels_the_operation()
    {
        using RingFile file = Open(NewContentFile(64 * 1024));
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await file.ReadAsync(0, 4096, cts.Token));
    }

    [Fact]
    public async Task A_failed_operation_reports_its_status_before_its_exception()
    {
        using RingFile file = Open(NewContentFile(4096)); // opened for reading only: a write fails in the kernel
        using RingMemory memory = RingMemory.Allocate(4096);

        ValueTask<int> refused = file.WriteAsync(4096, memory.Memory);
        while (!refused.IsCompleted)
            await Task.Delay(1);
        Assert.True(refused.IsFaulted);
        Assert.False(refused.IsCanceled);
        Assert.Equal(4096, (await Assert.ThrowsAsync<IoRingException>(async () => await refused)).Offset);

        using var cts = new CancellationTokenSource();
        cts.Cancel();
        ValueTask<int> cancelled = file.ReadAsync(0, memory.Memory, cts.Token);
        while (!cancelled.IsCompleted)
            await Task.Delay(1);
        Assert.True(cancelled.IsCanceled);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await cancelled);
    }

    // ---- scatter / gather ----------------------------------------------------------------------

    [Fact]
    public async Task Scatter_reads_contiguous_pages_into_separate_buffers()
    {
        using RingFile file = Open(NewContentFile(1 << 20));
        using RingMemory memory = RingMemory.Allocate(8 * 4096);
        var pages = Enumerable.Range(0, 8).Select(i => memory.Memory.Slice((7 - i) * 4096, 4096)).ToArray(); // reversed order

        Assert.Equal(8 * 4096, await file.ReadScatterAsync(65536, pages));
        for (int i = 0; i < 8; i++)
        {
            Assert.Equal(Expected(65536 + i * 4096), pages[i].Span[0]);
            Assert.Equal(Expected(65536 + i * 4096 + 4095), pages[i].Span[4095]);
        }
    }

    [Fact]
    public async Task Gather_writes_separate_buffers_to_contiguous_pages()
    {
        string path = NewPath();
        File.WriteAllBytes(path, new byte[1 << 20]);
        using RingFile file = Open(path, FileAccess.ReadWrite);
        using RingMemory memory = RingMemory.Allocate(4 * 4096);
        var pages = Enumerable.Range(0, 4).Select(i => memory.Memory.Slice(i * 4096, 4096)).ToArray();
        for (int i = 0; i < 4; i++)
            pages[i].Span.Fill((byte)(0x10 + i));

        Assert.Equal(4 * 4096, await file.WriteGatherAsync(8192, pages, writeThrough: true));
        using IoLease check = await file.ReadAsync(8192 + 3 * 4096, 4096);
        Assert.True(check.Span.IndexOfAnyExcept((byte)0x13) < 0);
    }

    // A gather written in part goes on with its rest: whole pages on Windows, where a page written in part is written again,
    // and any byte elsewhere, where an entry is a run of memory.
    [Fact]
    public void A_list_of_pages_goes_on_after_those_that_are_written()
    {
        using RingMemory memory = RingMemory.Allocate(16 * 4096);
        var list = new PageList();
        list.Set(Enumerable.Range(0, 4).Select(i => memory.Memory.Slice(i * 2 * 4096, 4096)).ToArray());
        nint whole = list.Address;
        int entry = OperatingSystem.IsWindows() ? 8 : 16;
        Assert.Equal(2 * 4096, list.Skip(2 * 4096));
        Assert.Equal((2, whole + 2 * entry), (list.Count, list.Address));
        Assert.Equal(OperatingSystem.IsWindows() ? 4096 : 4096 + 512, list.Skip(4096 + 512));
        Assert.Equal((1, whole + 3 * entry), (list.Count, list.Address));
        list.Unpin();
    }

    // One call to the kernel writes 2 GiB less 4 KiB at most, or what is left of the file system: the count came back to a
    // caller that seldom looks at it, and the rest was lost. (/dev/null reads nothing of the memory: no page of it exists.)
    [UnixTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_the_system_cuts_short_is_carried_to_its_end(bool onRing)
    {
        using RingFile file = RingFile.Open("/dev/null", FileMode.Open, FileAccess.Write, FileShare.ReadWrite, buffered: true, _pool);
        using RingMemory memory = RingMemory.AllocateUninitialized(int.MaxValue);
        int written = onRing
            ? await _pool.Run(async () => await file.WriteAsync(0, memory.Memory))
            : await file.WriteAsync(0, memory.Memory);
        Assert.Equal(int.MaxValue, written);
    }

    // A pipe, a console, NUL on Windows: no length to ask for. Asked by the first write, for the writers that extend and cut
    // files, its refusal failed every write, and kept the file's handle and the caller's memory for good.
    [UnixFact]
    public async Task A_file_that_has_no_length_is_written_like_another()
    {
        string path = Path.Combine(Path.GetTempPath(), Path.GetRandomFileName());
        Assert.Equal(0, mkfifo(path, 0x180)); // rw for its owner
        try
        {
            await using var pool = new RingPool(new RingPoolOptions { Rings = 1, DirectIo = false });
            bool uring = pool.Backend.StartsWith("io_uring", StringComparison.Ordinal);
            RingFile file = RingFile.Open(path, access: FileAccess.ReadWrite, buffered: true, pool: pool);
            // Nobody reads the pipe, which holds 4 KiB at least and 8 once the user has too many of them (fs.pipe-user-pages-soft), not 64
            const int Length = 1024;
            using RingMemory memory = RingMemory.Allocate(Length);
            for (int i = 0; i < 3; i++)
            {
                try
                {
                    Assert.Equal(Length, await file.WriteAsync(i * (long)Length, memory.Memory[..Length]).AsTask().WaitAsync(TimeSpan.FromSeconds(30)));
                    Assert.True(uring);
                }
                catch (IoRingException) when (!uring)
                {
                    // pwrite has no meaning on a pipe: the system's own answer
                }
            }

            RingWriter writer = file.CreateWriter();
            await writer.DisposeAsync();
            file.Dispose();
            Assert.True(file.Handle.IsClosed, "a write kept the file open");
        }
        finally
        {
            File.Delete(path);
        }

        [System.Runtime.InteropServices.DllImport("libc")]
        static extern int mkfifo([System.Runtime.InteropServices.MarshalAs(System.Runtime.InteropServices.UnmanagedType.LPUTF8Str)] string path, uint mode);
    }

    [UnixFact]
    public void The_rest_of_a_gather_write_starts_where_the_system_stopped()
    {
        using RingMemory memory = RingMemory.Allocate(16 * 4096);
        var list = new PageList();
        list.Set(new[] { 0, 1, 2, 5, 7, 8 }.Select(i => memory.Memory.Slice(i * 4096, 4096)).ToArray()); // 3 runs: 0-2, 5, 7-8
        Assert.Equal(3, list.Count);
        (nint Address, long Length)[] before = Runs(list);

        list.Skip(4096);
        Assert.Equal([(before[0].Address + 4096, 8192L), before[1], before[2]], Runs(list));
        list.Skip(8192 + 512);
        Assert.Equal([(before[1].Address + 512, 4096L - 512), before[2]], Runs(list));
        list.Skip(4096 - 512 + 4096);
        Assert.Equal([(before[2].Address + 4096, 4096L)], Runs(list));
        list.Unpin();

        static (nint, long)[] Runs(PageList list) => Enumerable.Range(0, list.Count)
            .Select(i => (Marshal.ReadIntPtr(list.Address, i * 16), Marshal.ReadInt64(list.Address, i * 16 + 8))).ToArray();
    }

    // The kernel takes 1,024 runs of memory in one operation, and refused more with an EINVAL that named nothing.
    [UnixFact]
    public async Task Too_many_separate_pages_for_one_operation_are_refused_with_the_reason()
    {
        using RingFile file = Open(NewContentFile(8 * 4096));
        using RingMemory memory = RingMemory.Allocate(2 * 1025 * 4096);
        Memory<byte>[] pages = Enumerable.Range(0, 1025).Select(i => memory.Memory.Slice(2 * i * 4096, 4096)).ToArray();
        ArgumentException error = await Assert.ThrowsAsync<ArgumentException>(async () => await file.ReadScatterAsync(0, pages));
        Assert.Contains("1,025", error.Message, StringComparison.Ordinal);
        Assert.Equal(8 * 4096, await file.ReadScatterAsync(0, pages.AsMemory(0, 8)));
    }

    [Fact]
    public async Task Scatter_rejects_pages_that_are_not_4K_aligned()
    {
        using RingFile file = Open(NewContentFile(64 * 1024));
        using RingMemory memory = RingMemory.Allocate(3 * 4096);
        Assert.Throws<ArgumentException>(() => file.ReadScatterAsync(0, new[] { memory.Memory.Slice(512, 4096) }));
        Assert.Equal(4096, await file.ReadScatterAsync(0, new[] { memory.Memory.Slice(4096, 4096) })); // still usable
    }

    // ---- threads and continuations -------------------------------------------------------------

    [Fact]
    public async Task On_ring_awaits_resume_inline_on_the_same_ring_thread()
    {
        using RingFile file = Open(NewContentFile(1 << 20));
        bool sameThread = await _pool.Run(async () =>
        {
            int before = Environment.CurrentManagedThreadId;
            for (int i = 0; i < 20; i++)
            {
                using IoLease lease = await file.ReadAsync(i * 4096L, 4096);
                if (Environment.CurrentManagedThreadId != before || !RingPool.IsOnRingThread)
                    return false;
            }

            return true;
        });
        Assert.True(sameThread);
    }

    [Fact]
    public async Task Off_ring_awaits_resume_off_ring_by_default()
    {
        using RingFile file = Open(NewContentFile(64 * 1024));
        using IoLease lease = await file.ReadAsync(0, 4096);
        Assert.False(RingPool.IsOnRingThread);
    }

    [Fact(Skip = RuntimeAsync.NoBoxes)]
    public async Task Inline_external_continuations_move_the_flow_onto_the_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 8, BufferSize = 4096 }.With(ExternalContinuations.Inline));
        using RingFile file = RingFile.Open(NewContentFile(64 * 1024), pool: pool);
        using var token = new CancellationTokenSource(); // cancellable: not a direct call, completed as it is issued

        // Only a read that the caller waited for has a continuation to move. One complete before its await goes on
        // synchronously where it started: the ring was faster than the caller, in all of 100 reads on a CI runner with
        // two processors. The ring is now held by ring code of the test until the caller awaits: the read cannot
        // complete before. (The gate opens 20 ms after the read is issued: a caller kept from the processor that long
        // before its await tries again.)
        bool? onRing = null;
        int attempts = 0;
        while (onRing != true && attempts++ < 10)
        {
            using var entered = new ManualResetEventSlim();
            using var gate = new ManualResetEventSlim();
            Assert.True(pool.Rings[0].TryPost(new Gate(entered, gate)));
            Assert.True(entered.Wait(Eventually.Guard), "the ring did not run the work item that holds it");
            onRing = await Task.Run(async () =>
            {
                ValueTask<IoLease> read = file.ReadAsync(0, 4096, token.Token);
                bool waits = !read.IsCompleted;
                _ = Task.Delay(20).ContinueWith(_ => gate.Set(), TaskScheduler.Default);
                using IoLease lease = await read;
                return waits ? RingPool.IsOnRingThread : (bool?)null;
            });
        }

        Assert.True(onRing == true, $"on the ring after {attempts} attempts: {onRing?.ToString() ?? "the read completed before its await, with the ring held"}");
    }

    /// <summary>Holds its ring's thread until <paramref name="gate"/> opens.</summary>
    private sealed class Gate(ManualResetEventSlim entered, ManualResetEventSlim gate) : RingWorkItem
    {
        public override void Execute()
        {
            entered.Set();
            gate.Wait(Eventually.Guard);
        }
    }

    [Fact]
    public async Task Many_concurrent_external_readers()
    {
        using RingFile file = Open(NewContentFile(1 << 20));
        await Parallel.ForAsync(0, 2000, new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (i, _) =>
        {
            long offset = (i % 256) * 4096L;
            using IoLease lease = await file.ReadAsync(offset, 4096);
            Assert.Equal(Expected(offset), lease.Span[0]);
        });
    }

    // Regression: the completion core used to publish "completed" before claiming the continuation slot, so a
    // fast awaiter could recycle an operation while the ring was still writing to it (double resumption,
    // operations issued twice, wrong data). Many short reads from many threads over several rings hit it.
    // Writes to \\.\NUL complete in microseconds, so operations routinely finish before their awaiter
    // registers; the hook pauses the ring between the two steps of a completion signal, which is where the
    // old code let a fast awaiter recycle the operation under the ring's feet.
    [Fact]
    public async Task Fast_completions_stay_correct_when_the_ring_pauses_inside_a_signal()
    {
        int signals = 0;
        RaceWindow.SignalHook = () =>
        {
            if ((Interlocked.Increment(ref signals) & 31) == 0)
                Thread.SpinWait(20_000);
        };
        try
        {
            await using var pool = new RingPool(new RingPoolOptions
            {
                Rings = 8, Depth = 8, Buffers = 0, BufferSize = 4096,
            });
            using RingFile nul = RingFile.Open(OperatingSystem.IsWindows() ? @"\\.\NUL" : "/dev/null", FileMode.Open, FileAccess.Write, FileShare.ReadWrite, buffered: true, pool: pool);
            long writes = 0;
            await Parallel.ForAsync(0, 64, new ParallelOptions { MaxDegreeOfParallelism = 64 }, async (task, _) =>
            {
                using RingMemory memory = RingMemory.Allocate(4096);
                for (int i = 0; i < 3_000; i++)
                {
                    if (await nul.WriteAsync(0, memory.Memory) != 4096)
                        Assert.Fail("short write");
                    Interlocked.Increment(ref writes);
                }
            });
            Assert.Equal(64 * 3_000, writes);
        }
        finally
        {
            RaceWindow.SignalHook = null;
        }
    }

    [Fact]
    public async Task Stress_external_callers_over_several_rings_get_the_right_data()
    {
        await using var pool = new RingPool(new RingPoolOptions
        {
            Rings = 4, Depth = 8, Buffers = 8, BufferSize = 4096,
        });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);
        long reads = 0;
        await Parallel.ForAsync(0, 64, new ParallelOptions { MaxDegreeOfParallelism = 64 }, async (task, _) =>
        {
            for (int i = 0; i < 1500; i++)
            {
                long offset = ((task * 7919 + i) % 256) * 4096L;
                using IoLease lease = await file.ReadAsync(offset, 4096);
                if (lease.Span[0] != Expected(offset) || lease.Span[4095] != Expected(offset + 4095))
                    Assert.Fail($"wrong data at {offset}");
                Interlocked.Increment(ref reads);
            }
        });
        Assert.Equal(64 * 1500, reads);
    }

    [Fact]
    public async Task Steady_state_on_ring_reads_allocate_nothing()
    {
        using RingFile file = Open(NewContentFile(1 << 20));
        long allocated = await _pool.Run(async () =>
        {
            for (int i = 0; i < 400; i++) // warm-up: pools, tiering, and the ring's own handle of the file (after 256 reads)
            {
                using IoLease lease = await file.ReadAsync((i % 256) * 4096L, 4096);
            }

            // A cost of the reads shows in every window of 2000 reads; what the tests running meanwhile make the ring do
            // once does not (112 and 152 bytes, 3 runs in 12 on two processors: a worker of the fallback engine started
            // by the ring, an event written for a listener of another test). A window that allocated is measured again.
            var clock = System.Diagnostics.Stopwatch.StartNew();
            long bytes;
            do
            {
                long before = GC.GetAllocatedBytesForCurrentThread();
                for (int i = 0; i < 2000; i++)
                {
                    using IoLease lease = await file.ReadAsync((i % 256) * 4096L, 4096);
                }

                bytes = GC.GetAllocatedBytesForCurrentThread() - before;
            }
            while (bytes != 0 && clock.Elapsed < Eventually.Guard);

            return bytes;
        });
        Assert.Equal(0, allocated);
    }

    [Fact]
    public async Task Disposing_a_lease_twice_is_detected()
    {
        using RingFile file = Open(NewContentFile(64 * 1024));
        await _pool.Run(async () =>
        {
            IoLease lease = await file.ReadAsync(0, 4096);
            lease.Dispose();
            Assert.Throws<InvalidOperationException>(() => lease.Dispose());
            return true;
        });
    }

    // ---- streams -------------------------------------------------------------------------------

    [Fact]
    public async Task ReadMany_returns_every_block_once_with_its_index()
    {
        const int blocks = 512;
        using RingFile file = Open(NewContentFile(blocks * 4096));
        long[] offsets = Enumerable.Range(0, blocks).Select(i => i * 4096L).ToArray();
        new Random(1).Shuffle(offsets);

        async ValueTask<bool[]> Run()
        {
            var seen = new bool[blocks];
            await foreach (IoBlock block in file.ReadManyAsync(offsets, 4096))
            {
                Assert.Equal(offsets[block.Index], block.Offset);
                Assert.Equal(Expected(block.Offset), block.Span[0]);
                Assert.False(seen[block.Index]);
                seen[block.Index] = true;
            }

            return seen;
        }

        Assert.All(await Run(), Assert.True);                 // consumed off ring
        Assert.All(await _pool.Run(Run), Assert.True);        // consumed on ring
    }

    [Fact]
    public async Task Scan_delivers_a_sub_range_in_order_and_clamps_the_last_chunk()
    {
        byte[] content = Enumerable.Range(0, 1 << 20).Select(i => Expected(i)).ToArray();
        string path = NewPath();
        File.WriteAllBytes(path, content);
        using RingFile file = Open(path);

        async ValueTask<long> Run()
        {
            long expectedOffset = 4096, total = 0;
            await foreach (IoBlock chunk in file.ScanAsync(4096, 200_000))
            {
                Assert.Equal(expectedOffset, chunk.Offset);
                Assert.True(chunk.Span.SequenceEqual(content.AsSpan((int)chunk.Offset, chunk.Length)));
                expectedOffset += chunk.Length;
                total += chunk.Length;
            }

            return total;
        }

        Assert.Equal(200_000, await Run());
        Assert.Equal(200_000, await _pool.Run(Run));
    }

    // Past the end, a range read blocks of zero bytes: long.MaxValue from the start never ended, and from anywhere else the
    // sum of the two overflowed and the scan was empty.
    [Theory]
    [InlineData(0, long.MaxValue, 300_000)]
    [InlineData(4096, long.MaxValue, 300_000 - 4096)]
    [InlineData(4096, 1 << 20, 300_000 - 4096)]
    [InlineData(1 << 20, long.MaxValue, 0)]
    public async Task A_scan_whose_range_goes_past_the_end_stops_there(long offset, long length, long expected)
    {
        using RingFile file = Open(NewContentFile(300_000));
        long total = 0;
        int blocks = 0;
        await foreach (IoBlock block in file.ScanAsync(offset, length))
        {
            total += block.Length;
            Assert.True(++blocks < 100, "the scan does not end");
        }

        Assert.Equal(expected, total);
    }

    [Fact]
    public async Task A_scan_of_an_empty_file_ends()
    {
        using RingFile file = Open(NewContentFile(0));
        int blocks = 0;
        await foreach (IoBlock block in file.ScanAsync(0, long.MaxValue))
        {
            Assert.Equal(0, block.Length);
            Assert.True(++blocks < 100, "the scan does not end");
        }
    }

    // The blocks read ahead held every lease buffer of the ring: a leased read in the body of the loop waited for a buffer
    // that only the next turn of the loop would have given back.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_leased_read_inside_a_loop_over_many_reads_completes(bool onRing)
    {
        using RingFile file = Open(NewContentFile(64 * 4096));
        long[] offsets = Enumerable.Range(0, 64).Select(i => i * 4096L).ToArray();
        async Task<int> LoopAsync()
        {
            int seen = 0;
            await foreach (IoBlock block in file.ReadManyAsync(offsets, 4096))
            {
                using IoLease lease = await file.ReadAsync(block.Offset, 4096);
                Assert.True(lease.Span.SequenceEqual(block.Span));
                seen++;
            }

            return seen;
        }

        Assert.Equal(64, await (onRing ? _pool.Run(async () => await LoopAsync()) : LoopAsync()).WaitAsync(Eventually.Guard));
    }

    // Without lease buffers, both waited for one for ever.
    [Fact]
    public async Task A_pool_without_lease_buffers_refuses_leased_reads_and_still_reads_many()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 0 });
        using RingFile file = RingFile.Open(NewContentFile(8 * 4096), FileMode.Open, FileAccess.Read, pool: pool);
        InvalidOperationException error = Assert.Throws<InvalidOperationException>(() => { _ = file.ReadAsync(0, 4096); });
        Assert.Contains(nameof(RingPoolOptions.Buffers), error.Message, StringComparison.Ordinal);
        int seen = 0;
        await foreach (IoBlock block in file.ReadManyAsync(new long[] { 0, 4096, 8192 }, 4096))
        {
            Assert.Equal(Expected(block.Offset), block.Span[0]);
            seen++;
        }

        Assert.Equal(3, seen);
    }

    [Fact]
    public async Task Breaking_out_of_a_scan_returns_every_buffer()
    {
        using RingFile file = Open(NewContentFile(4 << 20));
        for (int round = 0; round < 10; round++) // 16 buffers per ring: a leak would starve quickly
        {
            int n = 0;
            await foreach (IoBlock _ in file.ScanAsync())
            {
                if (++n == 3)
                    break;
            }
        }

        using IoLease lease = await file.ReadAsync(0, 4096);
        Assert.Equal(4096, lease.Length);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task Writer_with_odd_sizes_round_trips_and_trims_padding(int parallelism)
    {
        string path = NewPath();
        long total = (3 << 20) + 12_345;
        var rng = new Random(parallelism);
        using (RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, pool: _pool))
        {
            await using RingWriter writer = file.CreateWriter(0, parallelism, bufferCount: 4, bufferSize: 64 * 1024);
            long position = 0;
            while (position < total)
            {
                await writer.FlushAsync();
                int want = (int)Math.Min(rng.Next(1, 20_000), total - position);
                Span<byte> span = writer.GetSpan(want);
                for (int i = 0; i < want; i++)
                    span[i] = Expected(position + i);
                writer.Advance(want);
                position += want;
            }

            await writer.CompleteAsync(flushToDisk: true);
            Assert.Equal(total, file.Length);
        }

        byte[] written = File.ReadAllBytes(path);
        Assert.Equal(total, written.Length);
        for (int i = 0; i < written.Length; i++)
        {
            if (written[i] != Expected(i))
                Assert.Fail($"byte {i}: {written[i]} != {Expected(i)}");
        }
    }

    [Fact]
    public async Task Writer_WriteAsync_handles_back_pressure()
    {
        string path = NewPath();
        byte[] data = Enumerable.Range(0, 1 << 20).Select(i => Expected(i)).ToArray();
        using (RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, pool: _pool))
        {
            await using RingWriter writer = file.CreateWriter(0, parallelism: 2, bufferCount: 2, bufferSize: 64 * 1024);
            for (int i = 0; i < 8; i++)
                await writer.WriteAsync(data);
        }

        Assert.Equal(8L << 20, new FileInfo(path).Length);
    }

    [Fact]
    public async Task GetSpan_without_flush_throws_when_every_buffer_is_in_flight()
    {
        string path = NewPath();
        using RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, pool: _pool);
        RingWriter writer = file.CreateWriter(0, parallelism: 2, bufferCount: 2, bufferSize: 4096);

        // The rings held by ring code of the test while the producer fills: no write completes, no buffer comes back.
        // (Free, a ring on two processors completed each write before the producer asked for the next buffer.)
        using var gate = new ManualResetEventSlim();
        foreach (RingThread ring in _pool.Rings)
        {
            using var entered = new ManualResetEventSlim();
            Assert.True(ring.TryPost(new Gate(entered, gate)));
            Assert.True(entered.Wait(Eventually.Guard), "a ring did not run the work item that holds it");
        }

        bool threw = false;
        int filled = 0;
        try
        {
            for (; filled < 100; filled++)
            {
                writer.GetSpan(4096);
                writer.Advance(4096);
            }
        }
        catch (InvalidOperationException)
        {
            threw = true;
        }
        finally
        {
            gate.Set();
        }

        Assert.True(threw, $"{filled} buffers filled, 2 in all, while no write could complete");
        Assert.Equal(2, filled);
        await writer.DisposeAsync();
    }

    // .NET refuses it. The system does what it is asked: it empties the file, for a caller that wanted to read it
    [Theory]
    [InlineData(FileMode.Create)]
    [InlineData(FileMode.Truncate)]
    [InlineData(FileMode.CreateNew)]
    public void A_file_opened_to_be_read_is_neither_emptied_nor_created(FileMode mode)
    {
        string path = Path.GetTempFileName();
        try
        {
            File.WriteAllBytes(path, new byte[4096]);
            Assert.Throws<ArgumentException>(() => RingFile.Open(path, mode, pool: _pool));
            Assert.Equal(4096, new FileInfo(path).Length);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public async Task Memory_that_was_freed_is_refused_and_is_freed_once()
    {
        for (int round = 0; round < 200; round++)
        {
            RingMemory memory = RingMemory.Allocate(4096);
            await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(((IDisposable)memory).Dispose))); // freed twice, the allocator ends the process
            Assert.Throws<ObjectDisposedException>(() => _ = memory.GetSpan().Length); // writing there ended it too
            Assert.Throws<ObjectDisposedException>(() => _ = memory.Pin());
        }
    }

    /// <summary>What .NET throws for a file that it cannot open, the library does, for the same reason and on every system: null when it opens.</summary>
    [Theory]
    [InlineData("missing")]
    [InlineData("missing/file")]
    [InlineData("folder")]
    [InlineData("there", FileMode.CreateNew, FileAccess.Write)]
    [InlineData("there/file")]
    [InlineData("denied")]
    [InlineData("readonly", FileMode.Open, FileAccess.Write)]
    [InlineData("folder", FileMode.Open, FileAccess.ReadWrite)]
    [InlineData("long")]
    [InlineData("there")]
    public void A_file_that_cannot_be_opened_throws_as_with_NET(string name, FileMode mode = FileMode.Open, FileAccess access = FileAccess.Read)
    {
        string dir = Path.Combine(_dir, Guid.NewGuid().ToString("N")), path = Path.Combine(dir, name == "long" ? new string('a', 300) : name);
        Directory.CreateDirectory(Path.Combine(dir, "folder"));
        foreach (string file in (string[])["there", "denied", "readonly"])
            File.WriteAllBytes(Path.Combine(dir, file), new byte[4096]);
        File.SetAttributes(Path.Combine(dir, "readonly"), FileAttributes.ReadOnly);
        if (!OperatingSystem.IsWindows())
            File.SetUnixFileMode(Path.Combine(dir, "denied"), UnixFileMode.None);
        Exception? expected = Record.Exception(() => File.OpenHandle(path, mode, access).Dispose());
        Assert.Equal(name != "there" || mode == FileMode.CreateNew || path.Contains("missing"), expected is not null || name is "denied" or "readonly"); // whoever may do all opens those two
        foreach (bool buffered in (bool[])[true, false])
        {
            Exception? thrown = Record.Exception(() => RingFile.Open(path, mode, access, buffered: buffered, pool: _pool).Dispose());
            Assert.Equal(expected?.GetType(), thrown?.GetType());
            if (thrown is not null)
                Assert.Contains(Path.GetFileName(path), thrown.Message);
        }

        File.SetAttributes(Path.Combine(dir, "readonly"), FileAttributes.Normal);
    }

    /// <summary>"Invalid argument" said nothing of what to do.</summary>
    [LinuxFact]
    public void A_file_system_without_unbuffered_transfers_is_told()
    {
        IOException refused = Assert.Throws<IOException>(() => RingFile.Open("/proc/version", pool: _pool));
        Assert.Contains("buffered: true", refused.Message);
        RingFile.Open("/proc/version", buffered: true, pool: _pool).Dispose();
    }
}
