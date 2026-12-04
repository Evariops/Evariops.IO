namespace Evariops.IO.Rings.Tests;

/// <summary>A test of the Linux backend: skipped elsewhere.</summary>
public sealed class LinuxFactAttribute : FactAttribute
{
    public LinuxFactAttribute()
    {
        if (!OperatingSystem.IsLinux())
            Skip = "Linux only";
    }
}

/// <summary>Tests that load the machine or depend on its load: never run next to other test classes.</summary>
[CollectionDefinition("Alone", DisableParallelization = true)]
public sealed class AloneCollection;

/// <summary>Engine mechanisms, and the defects they fixed (most found on Linux).</summary>
[Collection("Alone")]
public sealed class EngineTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-engine-" + Guid.NewGuid().ToString("N"));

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

    private string NewPath() => Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".bin");

    private static byte Expected(long position, byte seed = 0) => (byte)(position * 31 + (position >> 9) + seed);

    private string NewContentFile(int length, byte seed = 0)
    {
        string path = NewPath();
        File.WriteAllBytes(path, Enumerable.Range(0, length).Select(i => Expected(i, seed)).ToArray());
        return path;
    }

    // ---- A flush after preceding operations completes, after them -----------------------------

    [Fact]
    public async Task Flush_after_preceding_operations_completes_after_them()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewPath(), FileMode.Create, FileAccess.ReadWrite, pool: pool);
        using RingFile other = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(8 * 4096);
        using RingMemory scratch = RingMemory.Allocate(4096);

        await pool.Run(async () =>
        {
            for (int round = 0; round < 50; round++)
            {
                var writes = new ValueTask<int>[8];
                for (int i = 0; i < writes.Length; i++)
                    writes[i] = file.WriteAsync(i * 4096, memory.Memory.Slice(i * 4096, 4096));
                ValueTask flush = file.FlushAsync(FlushMode.Data, afterPrecedingOperations: true);
                ValueTask<int> unrelated = other.ReadAsync(round * 4096, scratch.Memory); // another file: not held
                await flush;
                for (int i = 0; i < writes.Length; i++)
                {
                    Assert.True(writes[i].IsCompleted, $"round {round}: the flush completed before write {i}, issued before it ({pool.GetStatistics().DirectOperations} direct operations, {pool.Backend})");
                    Assert.Equal(4096, await writes[i]);
                }

                Assert.Equal(4096, await unrelated);
            }

            return true;
        }).WaitAsync(TimeSpan.FromSeconds(60)); // Linux before the fix: the drained flush never started
    }

    // ---- Flows of one operation from the thread pool do not pile operations up ------------------

    [Fact]
    public async Task Isolated_reads_from_the_thread_pool_do_not_retain_operations()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        var memories = Enumerable.Range(0, 16).Select(_ => RingMemory.Allocate(4096)).ToArray();
        try
        {
            for (int round = 0; round < 1500; round++)
            {
                await Task.WhenAll(Enumerable.Range(0, 16).Select(i => Task.Run(async () =>
                {
                    long offset = (long)Random.Shared.Next(0, 256) * 4096;
                    Assert.Equal(4096, await file.ReadAsync(offset, memories[i].Memory));
                    Assert.Equal(Expected(offset), memories[i].GetSpan()[0]);
                })));
            }

            // 24,000 operations: before the fix, nearly every one stayed in the ring's own stack
            Assert.InRange(pool.Rings[0].IdleOps, 0, 4 * 16 + 64 + 64);
        }
        finally
        {
            foreach (RingMemory memory in memories)
                ((IDisposable)memory).Dispose();
        }
    }

    // ---- A ring asked to spin does not block in direct calls -----------------------------------

    [Fact]
    public async Task A_ring_asked_to_spin_does_not_run_solo_operations_as_blocking_calls()
    {
        string path = NewContentFile(1 << 20);
        foreach (bool spin in new[] { false, true })
        {
            await using var pool = new RingPool(new RingPoolOptions
            {
                Rings = 1, Depth = 4, Buffers = 4, BufferSize = 4096,
                SpinBeforeSleep = spin ? TimeSpan.FromMicroseconds(50) : TimeSpan.Zero,
            });
            using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, pool: pool);
            using RingMemory memory = RingMemory.Allocate(4096);
            await pool.Run(async () =>
            {
                for (int i = 0; i < 200; i++)
                    await file.ReadAsync(i % 256 * 4096L, memory.Memory);
                return true;
            });

            long direct = pool.GetStatistics().DirectOperations;
            if (spin)
                Assert.Equal(0, direct);
            else
                Assert.True(direct > 0, "dependent reads should run direct without spin"); // a slow call (busy machine) turns it off for a second

        }
    }

    // ---- Every ring reads the file that was opened, even after the path names another one -------

    [LinuxFact]
    public async Task Rings_read_the_opened_file_after_its_path_is_replaced()
    {
        string path = NewContentFile(1 << 20, seed: 1);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4, Depth = 8, Buffers = 4, BufferSize = 4096, AdaptiveRings = false });
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, pool: pool);

        File.Move(path, path + ".old");
        File.WriteAllBytes(path, new byte[1 << 20]); // the path now names a file of zeros

        await pool.ForEachRing(async ring =>
        {
            using RingMemory memory = RingMemory.Allocate(4096);
            long offset = (ring + 1) * 8192L;
            await file.ReadAsync(offset, memory.Memory); // each ring opens its own descriptor here, after the rename
            Assert.Equal(Expected(offset, seed: 1), memory.GetSpan()[0]);
            Assert.Equal(Expected(offset + 100, seed: 1), memory.GetSpan()[100]);
        });
    }

    // ---- Written extents for durable writes ------------------------------------------------------

    [LinuxFact]
    public async Task Valid_length_on_Linux_writes_zeros_and_takes_write_through_writes()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewPath(), FileMode.Create, FileAccess.ReadWrite, pool: pool);
        Assert.True(file.TrySetValidLength(8 << 20));
        Assert.Equal(8 << 20, file.Length);
        Assert.True(file.TrySetValidLength(4 << 20)); // shorter: nothing to do
        Assert.Equal(8 << 20, file.Length);

        using RingMemory memory = RingMemory.Allocate(4096);
        Assert.Equal(4096, await file.ReadAsync(5 << 20, memory.Memory));
        Assert.True(memory.GetSpan().IndexOfAnyExcept((byte)0) < 0);

        memory.GetSpan().Fill(0x5A);
        await pool.Run(async () =>
        {
            for (int i = 0; i < 64; i++)
                Assert.Equal(4096, await file.WriteAsync(i * 4096L, memory.Memory, writeThrough: true));
            await file.FlushAsync(RingFile.DefaultFlush, afterPrecedingOperations: true);
            return true;
        });

        memory.GetSpan().Clear();
        Assert.Equal(4096, await file.ReadAsync(63 * 4096, memory.Memory));
        Assert.True(memory.GetSpan().IndexOfAnyExcept((byte)0x5A) < 0);
    }

    // ---- A writer extends the file ahead and leaves the exact length -------------------------------

    [LinuxFact]
    public async Task Writer_extends_ahead_then_leaves_the_exact_length()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 8, Buffers = 4, BufferSize = 4096 });
        string path = NewPath();
        using RingFile file = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, pool: pool);
        byte[] data = Enumerable.Range(0, (3 << 20) + 1234).Select(i => Expected(i)).ToArray();

        RingWriter writer = file.CreateWriter(0, parallelism: 2, bufferCount: 4, bufferSize: 256 * 1024);
        await writer.WriteAsync(data.AsMemory(0, 1 << 20));
        Assert.True(file.Length >= 64 << 20, $"the file should be extended ahead ({file.Length})");
        await writer.WriteAsync(data.AsMemory(1 << 20));
        await writer.CompleteAsync();
        await writer.DisposeAsync();

        Assert.Equal(data.Length, file.Length);
        Assert.Equal(data, File.ReadAllBytes(path));
    }

    [LinuxFact]
    public async Task Writer_into_a_longer_file_keeps_its_length()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096 });
        string path = NewContentFile(8 << 20);
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: pool);
        await using (RingWriter writer = file.CreateWriter(1 << 20, parallelism: 2, bufferCount: 4, bufferSize: 64 * 1024))
            await writer.WriteAsync(new byte[1 << 20]);
        Assert.Equal(8 << 20, file.Length);
    }

    // ---- The fallback engine ---------------------------------------------------------------------

    [LinuxFact]
    public async Task Fallback_engine_serves_every_operation()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 8, BufferSize = 64 * 1024, LinuxBackend = LinuxBackend.Threads });
        Assert.StartsWith("threads", pool.Backend);
        string path = NewContentFile(4 << 20);
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: pool);

        using (IoLease lease = await file.ReadAsync(65536, 4096))
            Assert.Equal(Expected(65536), lease.Span[0]);

        using RingMemory memory = RingMemory.Allocate(8 * 4096);
        Assert.Equal(4096, await pool.Run(async () => await file.ReadAsync(8192, memory.Memory.Slice(0, 4096))));
        Assert.Equal(Expected(8192), memory.GetSpan()[0]);

        var pages = Enumerable.Range(0, 4).Select(i => memory.Memory.Slice((3 - i) * 4096, 4096)).ToArray();
        Assert.Equal(4 * 4096, await file.ReadScatterAsync(1 << 20, pages));
        Assert.Equal(Expected((1 << 20) + 4096), pages[1].Span[0]);

        memory.GetSpan().Fill(0x33);
        await pool.Run(async () =>
        {
            ValueTask<int> write = file.WriteAsync(0, memory.Memory.Slice(0, 4096), writeThrough: true);
            await file.FlushAsync(FlushMode.Data, afterPrecedingOperations: true);
            Assert.True(write.IsCompleted);
            await write;
            return true;
        });
        Assert.Equal(0x33, File.ReadAllBytes(path)[100]);

        long total = 0;
        await foreach (IoBlock block in file.ScanAsync())
            total += block.Length;
        Assert.Equal(4 << 20, total);

        await Task.WhenAll(Enumerable.Range(0, 64).Select(i => Task.Run(async () =>
        {
            using IoLease lease = await file.ReadAsync(i * 4096L + (2 << 20), 4096);
            Assert.Equal(Expected(i * 4096L + (2 << 20)), lease.Span[0]);
        })));
    }

    // ---- Light load is served by fewer rings, correctly ------------------------------------------

    [LinuxFact]
    public async Task Light_load_is_routed_to_fewer_rings()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 8, Depth = 16, Buffers = 8, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        Assert.Equal(8, pool.GetStatistics().ActiveRings);

        long until = Environment.TickCount64 + 1500;
        await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => Task.Run(async () =>
        {
            using RingMemory memory = RingMemory.Allocate(4096);
            while (Environment.TickCount64 < until)
            {
                long offset = (long)Random.Shared.Next(0, 256) * 4096;
                await file.ReadAsync(offset, memory.Memory);
                Assert.Equal(Expected(offset), memory.GetSpan()[0]);
                await Task.Delay(1); // a light load: the rings mostly wait
            }
        })));

        // 2 flows: a ring or two, unless the processors are contended (then every ring is kept, on purpose)
        if (!pool.Contended)
            Assert.InRange(pool.GetStatistics().ActiveRings, 1, 7);
    }

    // ---- Scatter over pages that are partly contiguous in memory --------------------------------

    [Fact]
    public async Task Scatter_over_runs_of_contiguous_pages()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        if (!RingPool.Capabilities.SupportsScatterGather)
            return;
        using RingMemory a = RingMemory.Allocate(3 * 4096);
        using RingMemory b = RingMemory.Allocate(2 * 4096);
        Memory<byte>[] pages = [a.Memory.Slice(0, 4096), a.Memory.Slice(4096, 4096), b.Memory.Slice(0, 4096), b.Memory.Slice(4096, 4096), a.Memory.Slice(8192, 4096)];
        Assert.Equal(5 * 4096, await file.ReadScatterAsync(16384, pages));
        for (int i = 0; i < pages.Length; i++)
        {
            Assert.Equal(Expected(16384 + i * 4096), pages[i].Span[0]);
            Assert.Equal(Expected(16384 + i * 4096 + 4095), pages[i].Span[4095]);
        }
    }

    // ---- One token shared by many operations --------------------------------------------------------

    [Fact]
    public async Task A_token_shared_by_many_operations_cancels_them_and_the_rest_complete()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        using var cts = new CancellationTokenSource();
        int completed = 0, cancelled = 0;
        Task[] callers = Enumerable.Range(0, 32).Select(c => Task.Run(async () =>
        {
            using RingMemory memory = RingMemory.Allocate(4096);
            for (int i = 0; ; i++)
            {
                long offset = (c * 8 + i) % 256 * 4096L;
                try
                {
                    await file.ReadAsync(offset, memory.Memory, cts.Token);
                    Assert.Equal(Expected(offset), memory.GetSpan()[0]);
                    Interlocked.Increment(ref completed);
                }
                catch (OperationCanceledException)
                {
                    Interlocked.Increment(ref cancelled);
                    return;
                }
            }
        })).ToArray();

        await Task.Delay(200);
        cts.Cancel();
        await Task.WhenAll(callers).WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(32, cancelled);
        Assert.True(completed > 0);
    }

    // ---- Concurrent flushes of a file share one flush ---------------------------------------

    [Fact]
    public async Task Concurrent_flushes_of_a_file_share_one_and_all_complete()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4, Depth = 16, Buffers = 4, BufferSize = 4096, ShareFlushes = true });
        using RingFile file = RingFile.Open(NewPath(), FileMode.Create, FileAccess.ReadWrite, pool: pool);
        file.SetLength(4 << 20);
        int[] commits = new int[4];

        // 4 committers per ring, each a write then a flush, on every ring at once
        await pool.ForEachRing(async ring =>
        {
            var committers = new Task[4];
            for (int c = 0; c < committers.Length; c++)
            {
                long region = (ring * 4 + c) * (256L << 10);
                committers[c] = Commit(region);
            }

            await Task.WhenAll(committers);

            async Task Commit(long region)
            {
                using RingMemory memory = RingMemory.Allocate(4096);
                for (int i = 0; i < 50; i++)
                {
                    memory.GetSpan().Fill((byte)i);
                    await file.WriteAsync(region + i % 64 * 4096L, memory.Memory);
                    await file.FlushAsync(FlushMode.Data);
                    Interlocked.Increment(ref commits[ring]);
                }
            }
        }).WaitAsync(TimeSpan.FromSeconds(60));

        Assert.All(commits, n => Assert.Equal(4 * 50, n));
        long shared = pool.Rings.Sum(r => r.SharedFlushes);
        Assert.True(shared > 0, "16 committers on 4 rings never shared a flush");
    }

    [Fact]
    public async Task A_pool_with_flushes_waiting_for_a_shared_one_disposes_cleanly()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 4, Depth = 16, Buffers = 4, BufferSize = 4096, ShareFlushes = true });
        using RingFile file = RingFile.Open(NewPath(), FileMode.Create, FileAccess.ReadWrite, pool: pool);
        Task flushes = pool.ForEachRing(async ring =>
        {
            for (int i = 0; i < 200; i++)
                await file.FlushAsync();
        });
        await flushes.WaitAsync(TimeSpan.FromSeconds(60));
        await pool.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30));
    }

    [Fact]
    public async Task Flushes_are_not_shared_when_switched_off_or_cancellable()
    {
        foreach (bool cancellable in new[] { false, true })
        {
            await using var pool = new RingPool(new RingPoolOptions { Rings = 4, Depth = 16, Buffers = 4, BufferSize = 4096, ShareFlushes = cancellable });
            using RingFile file = RingFile.Open(NewPath(), FileMode.Create, FileAccess.ReadWrite, pool: pool);
            using var cts = new CancellationTokenSource();
            await pool.ForEachRing(async ring =>
            {
                for (int i = 0; i < 100; i++)
                    await file.FlushAsync(cancellationToken: cancellable ? cts.Token : default);
            }).WaitAsync(TimeSpan.FromSeconds(60));
            Assert.Equal(0, pool.Rings.Sum(r => r.SharedFlushes));
        }
    }

    // ---- statistics ------------------------------------------------------------------------------------

    [Fact]
    public async Task Statistics_count_kernel_calls_and_name_the_backend()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        for (int i = 0; i < 20; i++)
            (await file.ReadAsync(i * 4096L, 4096)).Dispose();
        RingPoolStatistics s = pool.GetStatistics();
        Assert.True(s.KernelCalls > 0);
        Assert.Equal(0, s.WaitTimeouts);
        Assert.False(string.IsNullOrEmpty(pool.Backend));
        if (OperatingSystem.IsLinux() && !RingPool.Capabilities.IsEmulated)
            Assert.StartsWith("io_uring", pool.Backend);
    }

    // The thread handle of a ring was opened with THREAD_SET_LIMITED_INFORMATION instead of a query right: every
    // QueryThreadCycleTime failed and the ring threads reported no processor time on Windows.
    [Fact]
    public async Task Ring_threads_report_the_processor_time_they_use()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        for (int i = 0; i < 20; i++)
            (await file.ReadAsync(i * 4096L, 4096)).Dispose();
        Assert.True(pool.RingCycles > 0);
    }

    // ---- Windows privileges ----------------------------------------------------------------------------

    // LUID_AND_ATTRIBUTES is aligned on 4 bytes: laid out with the natural alignment of a long, the LUID was read at
    // the wrong offset and AdjustTokenPrivileges enabled nothing (TrySetValidLength could never succeed).
    [Fact]
    public void Token_privileges_have_the_native_layout()
    {
        Assert.Equal(4, (int)System.Runtime.InteropServices.Marshal.OffsetOf<Interop.Native.TOKEN_PRIVILEGES>(nameof(Interop.Native.TOKEN_PRIVILEGES.Luid)));
        Assert.Equal(12, (int)System.Runtime.InteropServices.Marshal.OffsetOf<Interop.Native.TOKEN_PRIVILEGES>(nameof(Interop.Native.TOKEN_PRIVILEGES.Attributes)));
        Assert.Equal(16, System.Runtime.InteropServices.Marshal.SizeOf<Interop.Native.TOKEN_PRIVILEGES>());
    }

    [WindowsFact]
    public void A_privilege_the_token_holds_can_be_enabled() =>
        Assert.True(RingFile.TryEnablePrivilege("SeChangeNotifyPrivilege")); // bypass traverse checking: in every token

    // ---- fallback engine: its worker threads -----------------------------------------------------------

    // A worker between two items takes the next one itself. The ring used to start a thread (on its own thread, with
    // the allocations that go with it) whenever no worker was waiting at that very moment: for a caller that waits for
    // each result, that is when the only worker is on its way back from the previous one.
    [LinuxFact]
    public async Task Fallback_engine_starts_no_thread_for_a_caller_that_waits_for_each_operation()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096, DirectIo = false, LinuxBackend = LinuxBackend.Threads });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        (await file.ReadAsync(0, 4096)).Dispose(); // the first worker, if this process has none yet
        int threads = ThreadEngine.WorkerThreads;
        await pool.Run(async () =>
        {
            for (int i = 0; i < 2000; i++)
                (await file.ReadAsync(i % 256 * 4096L, 4096)).Dispose();
        });
        Assert.Equal(threads, ThreadEngine.WorkerThreads);
    }
}
