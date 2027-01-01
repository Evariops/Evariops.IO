using System.Diagnostics;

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

/// <summary>A theory of the Linux backend: skipped elsewhere.</summary>
public sealed class LinuxTheoryAttribute : TheoryAttribute
{
    public LinuxTheoryAttribute()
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

    // ---- Which kernels --------------------------------------------------------------------------

    /// <summary>By its number: an older one that was given a part of what is new was tested by nobody. The rings then run on worker threads, and say why.</summary>
    [Theory]
    [InlineData("5.14.0", false)]  // RHEL 9
    [InlineData("6.12.124", false)]
    [InlineData("6.17.9", false)]
    [InlineData("6.18.0", true)]
    [InlineData("6.18.71", true)]
    [InlineData("7.0.0", true)]
    public void The_rings_run_on_Linux_6_18_or_later(string kernel, bool runs)
    {
        string? why = UringEngine.TooOld(Version.Parse(kernel));
        Assert.Equal(runs, why is null);
        if (!runs)
            Assert.Equal($"the kernel is Linux {string.Join('.', kernel.Split('.')[..2])}, and the rings need 6.18 or later", why);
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

    // ---- Dependent reads on a ring run as direct calls --------------------------------------------

    [Fact]
    public async Task Dependent_reads_on_an_idle_ring_run_as_direct_calls()
    {
        // whatever the device (a CI runner's disk is slower than 1 ms): direct calls are what this test checks
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 4, Buffers = 4, BufferSize = 4096, DirectSlowMicroseconds = 1_000_000 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        await pool.Run(async () =>
        {
            for (int i = 0; i < 200; i++)
                await file.ReadAsync(i % 256 * 4096L, memory.Memory);
            return true;
        });

        Assert.True(pool.GetStatistics().DirectOperations > 0, "dependent reads should run direct"); // a slow call (busy machine) turns it off for a second
    }

    // A code ring submits in the call that fetches the completions the kernel holds back for it: a batch of 16 at least,
    // once the device holds no more of its operations than wait to be submitted. One flow keeping 32 writes in flight,
    // bare metal: 519K -> 631K writes/s at the same CPU; without the batch of 16, 256 flows spent 5 to 17 % more CPU.
    // The count of operations in flight includes those that wait to be submitted.
    [Theory]
    [InlineData(16, 16, true)]  // a batch, and nothing in the device
    [InlineData(16, 32, true)]  // as many in the device as wait
    [InlineData(32, 64, true)]
    [InlineData(15, 15, false)] // short of a batch
    [InlineData(16, 33, false)] // more in the device than wait: it is not running dry
    [InlineData(31, 64, false)]
    public void A_code_ring_submits_while_fetching_a_batch_once_the_device_holds_no_more_than_waits(int unsubmitted, int inFlight, bool submits) =>
        Assert.Equal(submits, UringEngine.SubmitsWhenFetching(unsubmitted, inFlight));

    // Only code rings submit while fetching: on a service ring that call runs between the continuations of a turn, and a
    // submission there ate the turn's inline budget. The kernel holds a completion back while the ring is busy. When it is was left
    // to the device, and one that gives its reads back one by one never let sixteen wait at once (30 s, on a CI runner). So the
    // first of two reads keeps the ring until the other, longer, has ended, then asks for twenty: they leave in the call that
    // fetches that other one. How long that takes is the device's affair: twice as long each time.
    /// <summary>A system that is short of memory for a moment does not end the process; a ring that is broken does.</summary>
    [Theory]
    [InlineData(0x8007000E, true)] // E_OUTOFMEMORY
    [InlineData(0x800705AA, true)] // ERROR_NO_SYSTEM_RESOURCES
    [InlineData(0x80070718, true)] // ERROR_NOT_ENOUGH_QUOTA
    [InlineData(0x80070006, false)] // ERROR_INVALID_HANDLE
    [InlineData(0x80070057, false)] // E_INVALIDARG
    [InlineData(0x80460006, false)] // IORING_E_CORRUPT
    public void A_submission_that_fails_for_want_of_memory_may_pass(uint error, bool passes) => Assert.Equal(passes, IoRingEngine.MayPass(unchecked((int)error)));

    [LinuxFact]
    public async Task A_code_ring_with_a_deep_flow_submits_while_fetching_and_a_service_ring_never_does()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 64, Buffers = 64, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        static async Task Chain(RingFile file, int chain)
        {
            for (int i = 0; i < 64; i++)
            {
                using (await file.ReadAsync((chain * 64 + i) % 256 * 4096L, 4096))
                {
                }
            }
        }

        // Ordinary code, on the service rings
        await Task.WhenAll(Enumerable.Range(0, 32).Select(c => Task.Run(() => Chain(file, c))));

        // Ring code, on a code ring
        bool uring = pool.Backend.StartsWith("io_uring", StringComparison.Ordinal);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        int runs = 0;
        do
        {
            int microseconds = Math.Min(200 << runs, 20_000);
            await pool.Run(async () =>
            {
                using RingMemory memory = RingMemory.Allocate(512 << 10);
                Task other = file.ReadAsync(512 << 10, memory.Memory).AsTask();
                using (await file.ReadAsync(0, 4096))
                {
                }

                for (long start = System.Diagnostics.Stopwatch.GetTimestamp(); System.Diagnostics.Stopwatch.GetElapsedTime(start).TotalMicroseconds < microseconds;)
                    Thread.SpinWait(100);
                await Task.WhenAll(Enumerable.Range(0, 20).Select(c => Chain(file, c)));
                await other;
                return true;
            });
            runs = Math.Min(runs + 1, 20);
        }
        while (uring && pool.AllRings.Where(r => r.IsCodeRing).Sum(r => r.FetchSubmits) == 0 && clock.Elapsed < Eventually.Guard);

        Assert.All(pool.Rings, r => Assert.False(r.SubmitsWhileFetching));
        Assert.All(pool.AllRings.Where(r => r.IsCodeRing), r => Assert.True(r.SubmitsWhileFetching));
        Assert.Equal(0, pool.Rings.Sum(r => r.FetchSubmits));
        if (uring)
            Assert.True(pool.AllRings.Where(r => r.IsCodeRing).Sum(r => r.FetchSubmits) > 0,
                $"no code ring submitted while fetching in {runs} runs or more: {string.Join(" | ", pool.AllRings.Where(r => r.IsCodeRing).Select(r => r.DebugState))}");
    }

    // A device slower than the threshold of a direct call (1 ms) must not hold the ring's thread: the guard turned direct
    // calls off only after a first slow one. The reads a flow sends through the I/O ring before its
    // direct calls start are timed now, and a slow one turns them off first. Here every device is slow (1 µs).
    // The sockets of a ring share its submission queue with its files. When they had filled it, to the last place, an operation on a
    // file failed as "Device or resource busy", though the file was fine; with one place less, or one more operation of a socket, it did not
    [LinuxTheory]
    [InlineData(255)]
    [InlineData(256)]
    [InlineData(257)]
    public async Task A_full_submission_queue_refuses_nothing(int before)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        if (!pool.TryCarryStreams())
            return; // the worker threads have no such queue
        string path = Path.Combine(_dir, "full.bin");
        await File.WriteAllBytesAsync(path, new byte[8192]);
        using RingFile file = RingFile.Open(path, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        using var silent = new System.Net.Sockets.Socket(System.Net.Sockets.AddressFamily.InterNetwork, System.Net.Sockets.SocketType.Dgram, System.Net.Sockets.ProtocolType.Udp);
        silent.Bind(new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 0));
        int read = await pool.Run(async () =>
        {
            await file.ReadAsync(0, memory.Memory); // the file is known to the ring: the read below is the only entry it builds
            await Task.Yield();
            UringEngine uring = RingThread.Current!.Uring!;
            var waits = new Waits(RingThread.Current!);
            Assert.True(uring.AwaitBytes((int)silent.Handle, waits.Id));
            uring.Submit();
            for (int i = 0; i < before; i++)
                Assert.True(uring.Cancel(waits.Id, StreamOp.Bytes)); // asked again and again: each takes a place, and its answer is nobody's
            ValueTask<int> last = file.ReadAsync(4096, memory.Memory);
            return await last;
        }).WaitAsync(Eventually.Guard);
        Assert.Equal(4096, read);
    }

    /// <summary>A stream that waits for bytes that never come.</summary>
    private sealed class Waits : IRingStream
    {
        private readonly RingThread _ring;

        public Waits(RingThread ring)
        {
            _ring = ring;
            Id = ring.AddStream(this);
        }

        public int Id { get; }

        public void Completed(StreamOp op, int result, uint flags) => _ring.RemoveStream(Id);

        public void RingStopping()
        {
            // It was asked to end already
        }
    }

    [Fact]
    public async Task A_device_slower_than_a_direct_call_allows_gets_no_direct_call_at_all()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 4, Buffers = 4, BufferSize = 4096, DirectSlowMicroseconds = 1 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        await pool.Run(async () =>
        {
            for (int i = 0; i < 200; i++)
                Assert.Equal(4096, await file.ReadAsync(i % 256 * 4096L, memory.Memory));
            return true;
        });

        Assert.Equal(0, pool.GetStatistics().DirectOperations);
    }

    // ---- Every ring reads the file that was opened, even after the path names another one -------

    [UnixFact]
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

    [UnixFact]
    public async Task Valid_length_writes_zeros_and_takes_write_through_writes()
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
            await file.FlushAsync();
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
        Assert.True(await Eventually.Until(() => file.Length >= 64 << 20), $"the file should be extended ahead ({file.Length})"); // a ring asks for it, and the writes behind it wait, not their writer
        await writer.WriteAsync(data.AsMemory(1 << 20));
        await writer.CompleteAsync();
        await writer.DisposeAsync();

        Assert.Equal(data.Length, file.Length);
        Assert.Equal(data, File.ReadAllBytes(path));
    }

    [UnixFact]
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

    [UnixFact]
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
            Assert.Equal(4096, await file.WriteAsync(0, memory.Memory.Slice(0, 4096), writeThrough: true));
            await file.FlushAsync(FlushMode.Data);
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

    [UnixFact]
    public async Task Light_load_is_routed_to_fewer_rings()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 8, Depth = 16, Buffers = 8, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), FileMode.Open, FileAccess.Read, pool: pool);
        Assert.Equal(1, pool.GetStatistics().ActiveRings);
        using (var enough = new CancellationTokenSource())
        {
            Task[] flows = [.. Enumerable.Range(0, 128).Select(_ => Task.Run(async () =>
            {
                while (!enough.IsCancellationRequested)
                {
                    using IoLease lease = await file.ReadAsync(Random.Shared.Next(0, 256) * 4096L, 4096);
                }
            }))];
            bool every = await Eventually.Until(() => pool.GetStatistics().ActiveRings == 8);
            enough.Cancel();
            await Task.WhenAll(flows);
            Assert.True(every, $"{pool.GetStatistics().ActiveRings} rings for 128 flows");
        }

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

            // Where a flush costs the disk nothing, the committers above can go by without ever meeting. These cannot: asked
            // for in one piece of code, they are there before the ring can see the end of the one that leads
            var together = new ValueTask[4];
            for (int f = 0; f < together.Length; f++)
                together[f] = file.FlushAsync(FlushMode.Data);
            foreach (ValueTask flush in together)
                await flush;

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
        long shared = pool.AllRings.Sum(r => r.SharedFlushes);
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

    // Linux tells a flush once that the page cache lost writes. On a disk with 24 MiB left, 64 MiB were written, the first two flushes
    // failed, the third succeeded: whoever tried a commit again was told that it was durable
    [UnixTheory]
    [InlineData(OpKind.Flush, false, true, Interop.Linux.ENOSPC, true)]
    [InlineData(OpKind.Flush, false, false, Interop.Linux.EIO, true)]
    [InlineData(OpKind.Write, true, true, Interop.Linux.EIO, true)] // it flushes its own range, and hears of the others'
    [InlineData(OpKind.Write, true, false, Interop.Linux.EIO, false)] // nothing in the page cache: its own bytes, its own error
    [InlineData(OpKind.Write, false, true, Interop.Linux.ENOSPC, false)]
    [InlineData(OpKind.Flush, false, true, Interop.Linux.ENOMEM, false)] // it never began
    [InlineData(OpKind.Flush, false, true, Interop.Linux.ECANCELED, false)]
    public async Task What_makes_a_file_durable_fails_for_good_once_it_has_failed(object kind, bool writeThrough, bool buffered, int errno, bool forGood)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        string path = Path.Combine(_dir, Guid.NewGuid().ToString("N"));
        using RingMemory memory = RingMemory.Allocate(4096);
        using RingFile file = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, buffered: buffered, pool: pool);
        Assert.Equal(4096, await file.WriteAsync(0, memory.Memory));
        await file.FlushAsync();
        if (OperatingSystem.IsMacOS())
        {
            errno = errno == Interop.Linux.ECANCELED ? Interop.MacOS.ECANCELED : errno;
            forGood |= writeThrough; // whatever the file, it flushes the drive's cache, and hears of the others' (Posix.Write)
        }

        int status = Interop.Posix.StatusFromErrno(errno);
        file.NoteFailure((OpKind)kind, writeThrough, status);

        for (int i = 0; i < 3; i++)
        {
            Exception? flushed = await Record.ExceptionAsync(() => file.FlushAsync().AsTask());
            Exception? through = await Record.ExceptionAsync(() => file.WriteAsync(0, memory.Memory, writeThrough: true).AsTask());
            Exception? shared = await Record.ExceptionAsync(() => Task.WhenAll(Enumerable.Range(0, 8).Select(_ => file.FlushAsync().AsTask())));
            foreach (Exception? said in new[] { flushed, through, shared })
            {
                if (!forGood)
                {
                    Assert.Null(said);
                    continue;
                }

                Assert.Equal(status, Assert.IsType<IoRingException>(said).HResult);
                Assert.Contains("Open the file again", said.Message, StringComparison.Ordinal);
            }
        }

        // What promises nothing goes on, and so does the file once it is opened again
        Assert.Equal(4096, await file.WriteAsync(4096, memory.Memory));
        Assert.Equal(4096, await file.ReadAsync(4096, memory.Memory));
        using RingFile again = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, buffered: buffered, pool: pool);
        await again.FlushAsync();
        await again.WriteAsync(0, memory.Memory, writeThrough: true);
    }

    [LinuxTheory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_flush_that_the_system_fails_is_remembered(bool ringCode)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open("/dev/full", access: FileAccess.Write, buffered: true, pool: pool); // it cannot be flushed
        async ValueTask Flush()
        {
            for (int i = 0; i < 20; i++) // on a ring, the last ones are direct calls
            {
                var refused = await Assert.ThrowsAsync<IoRingException>(() => file.FlushAsync().AsTask());
                Assert.Equal(Interop.Linux.StatusFromErrno(Interop.Linux.EINVAL), refused.HResult);
                Assert.Equal(refused.HResult, file.LostStatus);
            }
        }

        await (ringCode ? pool.Run(Flush) : Flush().AsTask()).WaitAsync(Eventually.Guard);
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
            Assert.Equal(0, pool.AllRings.Sum(r => r.SharedFlushes));
        }
    }

    // ---- statistics ------------------------------------------------------------------------------------

    private sealed class Nothing : RingWorkItem
    {
        public readonly TaskCompletionSource HasRun = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override void Execute() => HasRun.SetResult();
    }

    // A ring that has nothing but sockets counted none, for it has no operation in flight by the count of files; and a read of a device slower than a second counted as one
    [Fact]
    public async Task A_sleep_that_something_waited_through_is_counted_and_no_other()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        RingThread ring = pool.CodeRing(0);
        for (int i = 0; i < 300 && !ring.IsAsleep; i++)
            await Task.Delay(10);
        await Task.Delay(2_300); // two that last, with nothing to do after them
        Assert.Equal(0, ring.WaitTimeouts);
        long lost = 0;
        foreach (bool isLost in new[] { false, true, true, true })
        {
            long before;
            TimeSpan waited;
            int attempts = 0;
            do
            {
                Assert.True(++attempts < 20, "Something else always ends the sleep");
                await Task.Delay(50); // a wake-up that comes as the ring wakes by itself ends its next sleep at once
                for (int i = 0; i < 300 && !ring.IsAsleep; i++)
                    await Task.Delay(10);
                before = ring.WaitTimeouts;
                var item = new Nothing();
                long start = Stopwatch.GetTimestamp();
                Assert.True(ring.TryPostWithoutWaking(item)); // what is in no hurry waits for the end of the sleep
                if (isLost)
                    ring.ForgetWhatWasLeftQuietly(); // as if it had been in a hurry, and its wake-up lost
                await item.HasRun.Task.WaitAsync(TimeSpan.FromSeconds(20));
                waited = Stopwatch.GetElapsedTime(start);
                item = new Nothing();
                ring.Post(item); // it has counted by then
                await item.HasRun.Task;
            }
            while (waited.TotalSeconds < 0.7);

            lost = ring.WaitTimeouts;
            Assert.True(lost == before + (isLost ? 1 : 0), $"{lost} are counted, and {before} before: the sleep was {(isLost ? "" : "not ")}to count, and lasted {waited.TotalMilliseconds:F1} ms after it");
        }

        for (int i = 0; i < 20; i++) // one that wakes it counts for nothing
        {
            var next = new Nothing();
            Assert.True(ring.TryPost(next));
            await next.HasRun.Task;
        }

        Assert.Equal(lost, ring.WaitTimeouts);
    }

    private sealed class Holds(ManualResetEventSlim begun, ManualResetEventSlim release) : RingWorkItem
    {
        public override void Execute()
        {
            begun.Set();
            release.Wait();
        }
    }

    // The end of each ring is told through the thread pool. Its threads were all taken: after five seconds the disposal failed for rings that had stopped long before, and named none
    [Fact]
    public async Task A_pool_whose_rings_have_stopped_stops_however_late_the_thread_pool_is()
    {
        using ManualResetEventSlim release = new(), begun = new(), goesOn = new();
        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        RingThread[] rings = [pool.CodeRing(0), pool.CodeRing(1)];
        rings[0].Post(new Holds(begun, goesOn));
        Assert.True(begun.Wait(TimeSpan.FromSeconds(30)));
        int count = ThreadPool.ThreadCount + Environment.ProcessorCount + 64; // more than it has, and than it makes meanwhile
        using var gone = new CountdownEvent(count);
        for (int i = 0; i < count; i++)
        {
            ThreadPool.UnsafeQueueUserWorkItem(_ =>
            {
                release.Wait();
                gone.Signal();
            }, null);
        }

        long start = Stopwatch.GetTimestamp();
        Task stopping = pool.DisposeAsync().AsTask();
        goesOn.Set(); // the disposal waits by now: with one processor, the rings had sometimes stopped before it did
        bool haveStopped = SpinWait.SpinUntil(() => rings.All(static r => r.Exited.IsCompleted), 4_000);
        while (!stopping.IsCompleted && Stopwatch.GetElapsedTime(start).TotalSeconds < 20)
            Thread.Sleep(20); // a thread that the pool adds meanwhile sees first that the time is over, and the end of the rings last
        TimeSpan lasted = Stopwatch.GetElapsedTime(start);
        release.Set();
        gone.Wait();
        await stopping.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.True(haveStopped && lasted.TotalSeconds > 4.5, $"The rings {(haveStopped ? "have" : "have not")} stopped, and the disposal lasted {lasted.TotalSeconds:F1} s: this test shows nothing");
    }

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
        if (OperatingSystem.IsLinux() && UringEngine.Refusal() is null)
            Assert.StartsWith("io_uring", pool.Backend);
    }

    // The suite adapts to the machine: without io_uring, the tests of io_uring return early and the others run on the
    // worker threads, all green. A run of tools/linux/test.sh, or of the CI, names the engine it is for: one meant for
    // io_uring that got the worker threads (a kernel, a seccomp profile or a limit that refuses io_uring) fails, and
    // says why, instead of passing on the other engine.
    [Fact]
    public async Task The_suite_runs_on_the_engine_its_run_names()
    {
        string? expected = Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_TEST_ENGINE");
        if (string.IsNullOrEmpty(expected))
            return; // dotnet test by hand: whatever the machine has
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096 });
        Assert.True(pool.Backend.StartsWith(expected, StringComparison.Ordinal), $"the run is for {expected}, the pool runs on {pool.Backend}");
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

    // ---- The system calls a process may make ---------------------------------------------------------------

    // The C library has a gettid of its own since glibc 2.30 only: on RHEL 8 (2.28), the first ring ended the process.
    [LinuxFact]
    public void A_threads_id_is_the_kernels()
    {
        string self = new FileInfo("/proc/thread-self").ResolveLinkTarget(returnFinalTarget: false)!.FullName; // <pid>/task/<tid>
        Assert.Equal(Path.GetFileName(self), Interop.Linux.gettid().ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    // A seccomp profile completed by hand with io_uring_setup alone: the probe passed, and each ring failed on its thread,
    // which ended the process. The filter holds for the thread that installs it, which ends with the test.
    [LinuxTheory]
    [InlineData(426)] // io_uring_enter
    [InlineData(427)] // io_uring_register
    public void A_seccomp_profile_that_lets_a_ring_be_created_and_not_used_refuses_io_uring(int forbidden)
    {
        if (UringEngine.Probe(out _) is not null)
            return; // no io_uring here at all
        string? refusal = null;
        int installed = -1;
        var thread = new Thread(() =>
        {
            installed = Forbid((uint)forbidden);
            refusal = UringEngine.Probe(out _);
        });
        thread.Start();
        thread.Join();
        Assert.Equal(0, installed);
        Assert.Contains("seccomp", refusal, StringComparison.Ordinal);
        Assert.Null(UringEngine.Probe(out _)); // this thread has no filter

        static unsafe int Forbid(uint call)
        {
            // A = the number of the system call; the forbidden one fails with EPERM, the others pass
            ulong* filter = stackalloc ulong[4];
            filter[0] = Instruction(0x20, 0, 0, 0);
            filter[1] = Instruction(0x15, 0, 1, call);
            filter[2] = Instruction(0x06, 0, 0, 0x0005_0001);
            filter[3] = Instruction(0x06, 0, 0, 0x7FFF_0000);
            nint* program = stackalloc nint[2];
            program[0] = 4;
            program[1] = (nint)filter;
            return prctl(38 /* PR_SET_NO_NEW_PRIVS */, 1, 0, 0, 0) != 0 ? -1 : prctl(22 /* PR_SET_SECCOMP */, 2, (nint)program, 0, 0);
        }

        static ulong Instruction(ushort code, byte ifTrue, byte ifFalse, uint value) =>
            code | ((ulong)ifTrue << 16) | ((ulong)ifFalse << 24) | ((ulong)value << 32);
    }

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int prctl(int option, nint a, nint b, nint c, nint d);

    // ---- Linux scheduler statistics ------------------------------------------------------------------------

    // The adaptive rings divide the run delay by the times the thread got a processor (RingPool.Regulate): both come
    // from one read of schedstat, and a thread that sleeps gets a processor again on waking.
    [LinuxFact]
    public void A_threads_run_delay_comes_with_the_times_it_got_a_processor()
    {
        int tid = Interop.Linux.gettid();
        long waited = Interop.Linux.RunDelayNanoseconds(tid, out long ran, out long slices);
        Assert.True(waited >= 0, $"run delay {waited}");
        Assert.True(slices >= 1, $"slices {slices}");
        Assert.True(ran > 0, $"ran {ran}");
        Assert.True(Interop.Linux.IsRunnable(tid));
        Assert.True(Interop.Linux.RunDelayNanoseconds(tid) >= waited);
        for (int i = 0; i < 3; i++)
            Thread.Sleep(1);
        Interop.Linux.RunDelayNanoseconds(tid, out _, out long later);
        Assert.True(later >= slices + 3, $"slices {slices} then {later}");

        int sleeper = 0;
        using var release = new ManualResetEventSlim();
        var thread = new Thread(() =>
        {
            Volatile.Write(ref sleeper, Interop.Linux.gettid());
            release.Wait();
        });
        thread.Start();
        bool slept = SpinWait.SpinUntil(() => Volatile.Read(ref sleeper) is var id && id != 0 && !Interop.Linux.IsRunnable(id), TimeSpan.FromSeconds(10));
        release.Set();
        thread.Join();
        Assert.True(slept, "a thread that waits for an event looks runnable");
    }

    [WindowsFact]
    public void A_privilege_the_token_holds_can_be_enabled() =>
        Assert.True(RingFile.TryEnablePrivilege("SeChangeNotifyPrivilege")); // bypass traverse checking: in every token

    // ---- fallback engine: its worker threads -----------------------------------------------------------

    // A worker between two items takes the next one itself. The ring used to start a thread (on its own thread, with
    // the allocations that go with it) whenever no worker was waiting at that very moment: for a caller that waits for
    // each result, that is when the only worker is on its way back from the previous one.
    [UnixFact]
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
        Assert.True(ThreadEngine.WorkerThreads <= threads, $"{ThreadEngine.WorkerThreads} workers, {threads} before"); // fewer: an idle one ended meanwhile
    }
}
