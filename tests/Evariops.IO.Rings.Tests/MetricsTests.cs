using System.Diagnostics.Metrics;

namespace Evariops.IO.Rings.Tests;

public sealed class MetricsTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-tests-" + Guid.NewGuid().ToString("N"));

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

    [Fact]
    public async Task A_pool_publishes_its_counters_until_it_is_disposed()
    {
        string path = Path.Combine(_dir, "data.bin");
        File.WriteAllBytes(path, new byte[1 << 20]);
        RingPool pool = new(new RingPoolOptions { Rings = 2 });
        string id = pool.Id.ToString(System.Globalization.CultureInfo.InvariantCulture);

        var seen = new Dictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == "Evariops.IO.Rings")
                l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == "evariops.io.rings.pool" && Convert.ToString(tag.Value, System.Globalization.CultureInfo.InvariantCulture) == id)
                    seen[instrument.Name] = value;
            }
        });
        listener.Start();

        using (RingFile file = RingFile.Open(path, pool: pool))
        {
            for (int i = 0; i < 10; i++)
            {
                using IoLease lease = await file.ReadAsync(i * 4096L, 4096);
            }
        }

        // A ring counts a completion once it has resumed the caller: the last one may still be on its way
        for (int attempt = 0; attempt < 100; attempt++)
        {
            listener.RecordObservableInstruments();
            if (seen.GetValueOrDefault("evariops.io.rings.operations") >= 10)
                break;
            await Task.Delay(10);
        }

        Assert.True(seen["evariops.io.rings.operations"] >= 10, $"operations: {seen["evariops.io.rings.operations"]}");
        foreach (string name in new[]
        {
            "evariops.io.rings.operations.in_flight", "evariops.io.rings.operations.waiting", "evariops.io.rings.operations.refused", "evariops.io.rings.ordinary_code.inline",
            "evariops.io.rings.ordinary_code.handed_over", "evariops.io.rings.ordinary_code.overruns", "evariops.io.rings.ordinary_code.overrun_time",
            "evariops.io.rings.ordinary_code.held_rings", "evariops.io.rings.thread_pool.stalls", "evariops.io.rings.wait_timeouts", "evariops.io.rings.ring_code.held_rings",
        })
        {
            Assert.True(seen.ContainsKey(name), name);
        }

        await pool.DisposeAsync();
        seen.Clear();
        listener.RecordObservableInstruments();
        Assert.Empty(seen);
    }

    /// <summary>The meter's values for one pool, by instrument and by the tags other than the pool's.</summary>
    private static Dictionary<string, long> Collect(RingPool pool)
    {
        string id = pool.Id.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var seen = new Dictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == "Evariops.IO.Rings")
                l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            bool mine = false;
            string key = instrument.Name;
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == "evariops.io.rings.pool")
                    mine = Convert.ToString(tag.Value, System.Globalization.CultureInfo.InvariantCulture) == id;
                else
                    key += $"|{tag.Value}";
            }

            if (mine)
                seen[key] = value;
        });
        listener.Start();
        listener.RecordObservableInstruments();
        return seen;
    }

    private static long Sum(RingPool pool, Func<RingThread, long> value) => pool.AllRings.Sum(value);

    [Fact]
    public async Task The_native_memory_of_a_pool_is_published_allocated_and_registered()
    {
        string path = Path.Combine(_dir, "data.bin");
        File.WriteAllBytes(path, new byte[4 << 20]);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Buffers = 32, BufferSize = 64 * 1024 });
        const long Slabs = 2 * 32 * 64 * 1024;

        Dictionary<string, long> seen = Collect(pool);
        Assert.Equal(Slabs, seen["evariops.io.rings.memory.allocated"]);

        // A writer's buffers count while it lives (8 buffers of 1 MiB)
        using (RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: pool))
        {
            await using (RingWriter writer = file.CreateWriter())
            {
                Assert.Equal(Slabs + (8 << 20), Collect(pool)["evariops.io.rings.memory.allocated"]);
                await writer.WriteAsync(new byte[1 << 20]);
            }

            Assert.Equal(Slabs, Collect(pool)["evariops.io.rings.memory.allocated"]);

            // The rings register their slab (Windows: as they start; Linux: as they lend their first buffer, on their
            // threads): the meter says what they did
            using IoLease lease = await file.ReadAsync(0, 4096);
        }

        seen = Collect(pool);
        Assert.Equal(pool.AllRings.Sum(r => r.RegisteredBytes), seen["evariops.io.rings.memory.registered"]);
        if (pool.Backend.Contains("registered buffers", StringComparison.Ordinal) && !pool.Backend.Contains("rings:", StringComparison.Ordinal))
        {
            long registered = seen["evariops.io.rings.memory.registered"];
            if (OperatingSystem.IsWindows())
                Assert.Equal(Slabs, registered);
            else // the ring that lent the lease, or both
                Assert.True(registered is Slabs / 2 or Slabs, $"registered: {registered:N0} bytes");
        }
        Assert.Equal(0, seen["evariops.io.rings.memory.registrations_refused"]);

        using (var block = RingMemory.Allocate(1 << 20))
            Assert.True(RingMemory.LiveBytes >= 1 << 20, $"RingMemory bytes: {RingMemory.LiveBytes}");
    }

    [Fact]
    public async Task What_a_file_costs_the_pool_is_published_until_it_is_closed()
    {
        string path = Path.Combine(_dir, "data.bin");
        File.WriteAllBytes(path, new byte[1 << 20]);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        RingFile file = RingFile.Open(path, pool: pool);
        await Task.WhenAll(Enumerable.Range(0, 16).Select(f => Task.Run(async () =>
        {
            for (int i = 0; i < 100; i++)
            {
                using IoLease lease = await file.ReadAsync(((f + i) % 256) * 4096L, 4096);
            }
        })));

        Dictionary<string, long> seen = Collect(pool);
        Assert.Equal(file.OpenedHandles, seen["evariops.io.rings.files.handles"]);
        Assert.Equal(pool.AllRings.Sum(r => (long)r.RegisteredFiles), seen["evariops.io.rings.files.registered"]);
        if (OperatingSystem.IsWindows())
            Assert.True(seen["evariops.io.rings.files.handles"] > 0, "no handle opened by a ring after 1,600 reads");
        else if (pool.Backend.StartsWith("io_uring", StringComparison.Ordinal))
            Assert.True(seen["evariops.io.rings.files.registered"] > 0, "no file registered after 1,600 reads");
        Assert.Equal(0, seen["evariops.io.rings.files.registrations_refused"]);

        file.Dispose();
        for (int i = 0; i < 100 && Collect(pool)["evariops.io.rings.files.registered"] != 0; i++)
            await Task.Delay(10); // each ring empties its place on its thread
        seen = Collect(pool);
        Assert.Equal(0, seen["evariops.io.rings.files.handles"]);
        Assert.Equal(0, seen["evariops.io.rings.files.registered"]);
    }

    private sealed class RefusalListener : System.Diagnostics.Tracing.EventListener
    {
        public readonly List<(int Pool, string Reason)> Refusals = [];

        protected override void OnEventSourceCreated(System.Diagnostics.Tracing.EventSource source)
        {
            if (source.Name == "Evariops-IO-Rings")
                EnableEvents(source, System.Diagnostics.Tracing.EventLevel.Warning);
        }

        protected override void OnEventWritten(System.Diagnostics.Tracing.EventWrittenEventArgs e)
        {
            if (e.EventName == "MemoryRegistrationRefused")
            {
                lock (Refusals)
                    Refusals.Add(((int)e.Payload![0]!, (string)e.Payload[2]!));
            }
        }
    }

    // Linux, io_uring: a ring registers 1,024 RingMemory blocks; the next is refused, counted, and said once
    [LinuxFact]
    public async Task A_registration_refused_is_counted_and_said_once()
    {
        string path = Path.Combine(_dir, "data.bin");
        File.WriteAllBytes(path, new byte[1 << 20]);
        using var listener = new RefusalListener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        if (!pool.Backend.StartsWith("io_uring", StringComparison.Ordinal) || !pool.Backend.Contains("registered buffers", StringComparison.Ordinal))
            return; // worker threads, or a ring that registers nothing: no table of caller memory to fill

        var blocks = Enumerable.Range(0, 1025).Select(_ => RingMemory.Allocate(4096)).ToArray();
        try
        {
            using var cts = new CancellationTokenSource(); // a cancellable token: never a direct call, which registers nothing
            using (RingFile file = RingFile.Open(path, pool: pool))
                await Task.WhenAll(blocks.Select((b, i) => file.ReadAsync((i % 256) * 4096L, b.Memory, cts.Token).AsTask()));

            Dictionary<string, long> seen = Collect(pool);
            Assert.Equal(1, seen["evariops.io.rings.memory.registrations_refused"]);
            Assert.Equal(1024L * 4096, seen["evariops.io.rings.memory.registered"]); // no buffer lent: no slab registered
            lock (listener.Refusals)
            {
                var mine = listener.Refusals.Where(r => r.Pool == pool.Id).ToList();
                Assert.Single(mine);
                Assert.Contains("1,024", mine[0].Reason, StringComparison.Ordinal);
            }
        }
        finally
        {
            foreach (RingMemory block in blocks)
                ((IDisposable)block).Dispose();
        }

        // The ring forgets each block on its thread: nothing stays registered
        for (int i = 0; i < 100 && Collect(pool)["evariops.io.rings.memory.registered"] != 0; i++)
            await Task.Delay(10);
        Assert.Equal(0, Collect(pool)["evariops.io.rings.memory.registered"]);
    }

    // Linux 6.13, io_uring: a block used by several rings is registered by the first and cloned by the others: pinned and
    // counted once (an arena of 1 GiB on 16 rings counted 16 GiB before), and every ring reads into it with READ_FIXED.
    // Each block of the arena receives one read at a time: two reads in flight into the same memory can leave bytes of
    // neither on a virtual machine whose disk copies through bounce buffers (seen on WSL's disk, io_uring, 4 such reads)
    [LinuxFact]
    public async Task A_block_used_by_several_rings_is_registered_once()
    {
        string path = Path.Combine(_dir, "data.bin");
        byte[] data = new byte[1 << 20];
        Random.Shared.NextBytes(data);
        File.WriteAllBytes(path, data);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4, Buffers = 0 });
        if (!pool.Backend.StartsWith("io_uring", StringComparison.Ordinal))
            return;

        using var arena = RingMemory.Allocate(1 << 20);
        using var cts = new CancellationTokenSource(); // a cancellable token: through the I/O rings, never a direct call
        using (RingFile file = RingFile.Open(path, pool: pool))
        {
            for (int round = 0; round < 2; round++) // the second finds the block registered by a ring of the first
            {
                arena.Memory.Span.Clear();
                await Task.WhenAll(Enumerable.Range(0, 16).Select(t => Task.Run(async () =>
                {
                    for (int i = 0; i < 16; i++)
                        Assert.Equal(4096, await file.ReadAsync((t * 16 + i) * 4096L, arena.Memory.Slice((t * 16 + i) * 4096, 4096), cts.Token));
                })));
                Assert.True(arena.Memory.Span.SequenceEqual(data), $"round {round}: the bytes read into the shared block");
            }
        }

        int rings = pool.AllRings.Count(r => r.RegisteredBytes > 0 || r.ClonedBlocks > 0);
        long cloned = pool.AllRings.Sum(r => r.ClonedBlocks);
        Assert.True(rings >= 2, $"the block reached {rings} ring(s)");
        if (cloned == 0) // a kernel before 6.13: each ring registers it
            Assert.Equal(rings * (long)(1 << 20), Collect(pool)["evariops.io.rings.memory.registered"]);
        else
        {
            Assert.Equal(rings - 1, cloned);
            Assert.Equal(1L << 20, Collect(pool)["evariops.io.rings.memory.registered"]);
        }
    }

    // Linux, io_uring: an application that reads only into its own memory pins no slab; the first buffer a ring lends
    // registers its slab, and reads into the slab use it from then on
    [LinuxFact]
    public async Task A_ring_registers_its_slab_when_it_lends_its_first_buffer()
    {
        string path = Path.Combine(_dir, "data.bin");
        byte[] data = new byte[1 << 20];
        Random.Shared.NextBytes(data);
        File.WriteAllBytes(path, data);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Buffers = 32, BufferSize = 64 * 1024 });
        if (!pool.Backend.StartsWith("io_uring", StringComparison.Ordinal) || !pool.Backend.Contains("registered buffers", StringComparison.Ordinal))
            return;

        using var cts = new CancellationTokenSource(); // a cancellable token: through the I/O ring, never a direct call
        using RingFile file = RingFile.Open(path, pool: pool);
        byte[] mine = new byte[4096];
        for (int i = 0; i < 16; i++)
            await file.ReadAsync(i * 4096L, mine, cts.Token);
        Assert.Equal(0, Collect(pool)["evariops.io.rings.memory.registered"]);
        Assert.Equal(0, pool.AllRings.Sum(r => r.RegisteredSlabBytes));

        for (int i = 0; i < 16; i++)
        {
            using IoLease lease = await file.ReadAsync(i * 4096L, 4096, cts.Token);
            Assert.True(lease.Span.SequenceEqual(data.AsSpan(i * 4096, 4096)), $"block {i}");
        }

        Assert.Equal(32L * 64 * 1024, Collect(pool)["evariops.io.rings.memory.registered"]);
        Assert.Equal(32L * 64 * 1024, pool.AllRings.Sum(r => r.RegisteredSlabBytes));
        Assert.Equal(0, Collect(pool)["evariops.io.rings.memory.registrations_refused"]);
    }

    [Fact]
    public async Task Submissions_kernel_calls_and_direct_calls_are_published_as_the_rings_count_them()
    {
        string path = Path.Combine(_dir, "data.bin");
        File.WriteAllBytes(path, new byte[1 << 20]);

        // ResumeMode.Ring: concurrent reads go through the I/O ring; reads one after the other are the ring's direct calls
        await using (var pool = new RingPool(new RingPoolOptions { Rings = 2 }))
        {
            using (RingFile file = RingFile.Open(path, pool: pool))
            {
                await Task.WhenAll(Enumerable.Range(0, 16).Select(f => Task.Run(async () =>
                {
                    for (int i = 0; i < 50; i++)
                    {
                        using IoLease lease = await file.ReadAsync(((f + i) % 256) * 4096L, 4096);
                    }
                })));
                for (int i = 0; i < 300; i++)
                {
                    using IoLease lease = await file.ReadAsync((i % 256) * 4096L, 4096);
                }
            }

            await Task.Delay(50); // the last completions on their way
            Dictionary<string, long> seen = Collect(pool);
            Assert.Equal(Sum(pool, r => r.KernelSubmissions), seen["evariops.io.rings.submissions"]);
            Assert.Equal(Sum(pool, r => r.SubmittedOperations), seen["evariops.io.rings.operations.submitted"]);
            Assert.Equal(Sum(pool, r => r.KernelCalls), seen["evariops.io.rings.kernel_calls"]);
            Assert.Equal(Sum(pool, r => r.WakesSent), seen["evariops.io.rings.wakeups"]);
            Assert.Equal(Sum(pool, r => Volatile.Read(ref r.Sleeps)), seen["evariops.io.rings.sleeps"]);
            Assert.True(seen["evariops.io.rings.submissions"] > 0, "no submission counted");
            Assert.True(seen["evariops.io.rings.operations.submitted"] >= seen["evariops.io.rings.submissions"], "fewer operations than submissions");
            Assert.Equal(Sum(pool, r => Volatile.Read(ref r.DirectOps)), seen["evariops.io.rings.direct_calls|ring|read"]);
            Assert.True(seen["evariops.io.rings.direct_calls|ring|read"] > 0, "no direct call of the ring");
            Assert.Equal(0, seen["evariops.io.rings.direct_calls|caller|read"]);
            Assert.True(seen.ContainsKey("evariops.io.rings.direct_calls.time|ring|read"));
        }

        // ResumeMode.ThreadPool with callers' direct calls (an internal option, off by default): a caller alone makes them
        await using (var pool = new RingPool(new RingPoolOptions { Rings = 2, Resume = ResumeMode.ThreadPool, CallerDirect = true }))
        {
            using (RingFile file = RingFile.Open(path, pool: pool))
            {
                for (int i = 0; i < 300; i++)
                {
                    using IoLease lease = await file.ReadAsync((i % 256) * 4096L, 4096);
                }
            }

            Dictionary<string, long> seen = Collect(pool);
            Assert.Equal(Sum(pool, r => r.CallerDirectOps), seen["evariops.io.rings.direct_calls|caller|read"]);
            Assert.True(seen["evariops.io.rings.direct_calls|caller|read"] > 0, "no direct call of a caller");
            Assert.Equal(0, seen["evariops.io.rings.direct_calls|caller|write"]);
        }
    }
}
