using System.Diagnostics.Metrics;
using Xunit.Abstractions;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// What the meter counts. Alone: the memory a ring registers is pinned against the process's locked-memory limit (8 MiB
/// here and on the CI runners), and the pools of the tests running meanwhile took enough of it that the kernel refused
/// 763 registrations of a test that counts one (the table full).
/// </summary>
[Collection("Alone")]
public sealed class MetricsTests(ITestOutputHelper output) : IAsyncLifetime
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
            "evariops.io.rings.ordinary_code.debts", "evariops.io.rings.ordinary_code.faulty_handed_over", "evariops.io.rings.routing.active_rings",
            "evariops.io.rings.routing.active_ring_changes", "evariops.io.rings.routing.contended", "evariops.io.rings.routing.flows_moved",
        })
        {
            Assert.True(seen.ContainsKey(name), name);
        }

        await pool.DisposeAsync();
        seen.Clear();
        listener.RecordObservableInstruments();
        Assert.Empty(seen);
    }

    // The regulation's decisions are published, so that a service sees whether a threshold fires on its machine: here
    // more flows than one ring of the 8 is for, which the adaptive rings (Linux, macOS) route to more of them
    [Fact]
    public async Task The_routing_of_the_pool_is_published()
    {
        string path = Path.Combine(_dir, "data.bin");
        File.WriteAllBytes(path, new byte[1 << 20]);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 8 });
        using (RingFile file = RingFile.Open(path, buffered: true, pool: pool))
        {
            using var enough = new CancellationTokenSource();
            Task[] flows = [.. Enumerable.Range(0, 64).Select(_ => Task.Run(async () =>
            {
                byte[] block = new byte[4096];
                while (!enough.IsCancellationRequested)
                    await file.ReadAsync(0, block);
            }))];
            await Task.Delay(300);
            bool more = OperatingSystem.IsWindows() || await Eventually.Until(() => pool.ActiveRingChanges > 0);
            enough.Cancel();
            await Task.WhenAll(flows);
            Assert.True(more, "one ring all along for 64 flows");
        }

        // A regulation (every 20 ms) may fall between the collection and the reads of the pool: collected again then
        Dictionary<string, long> seen = Collect(pool);
        for (int attempt = 0; attempt < 10 && (seen["evariops.io.rings.routing.active_rings"] != pool.ActiveRings
            || seen["evariops.io.rings.routing.active_ring_changes"] != pool.ActiveRingChanges); attempt++)
            seen = Collect(pool);
        Assert.Equal(pool.ActiveRings, seen["evariops.io.rings.routing.active_rings"]);
        Assert.Equal(pool.ActiveRingChanges, seen["evariops.io.rings.routing.active_ring_changes"]);
        Assert.Equal(pool.Contended ? 1 : 0, seen["evariops.io.rings.routing.contended"]);
        Assert.Equal(pool.FlowMoves, seen["evariops.io.rings.routing.flows_moved"]);
        Assert.Equal(pool.AllRings.Sum(r => r.InlineDebts), seen["evariops.io.rings.ordinary_code.debts"]);
        Assert.Equal(pool.AllRings.Sum(r => r.FaultyHandOffs), seen["evariops.io.rings.ordinary_code.faulty_handed_over"]);
        if (!OperatingSystem.IsWindows())
        {
            // Not how many they are: fewer again by now, or every one on a machine that is busy
            Assert.True(seen["evariops.io.rings.routing.active_ring_changes"] > 0);
        }
        else
        {
            Assert.Equal(8, seen["evariops.io.rings.routing.active_rings"]); // no regulation: every ring
            Assert.Equal(0, seen["evariops.io.rings.routing.active_ring_changes"]);
        }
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

        // The locked-memory limit is the user's (8 MiB by default): the pools of the tests that run alongside use it up
        // now and then, and the kernel refuses a slab (2 runs of the suite in about ten). The meter says what the rings
        // counted; the slabs are checked when none was refused.
        long refused = Sum(pool, r => r.RegistrationsRefused);
        Assert.Equal(refused, seen["evariops.io.rings.memory.registrations_refused"]);
        if (refused == 0 && pool.Backend.Contains("registered buffers", StringComparison.Ordinal) && !pool.Backend.Contains("rings:", StringComparison.Ordinal))
        {
            long registered = seen["evariops.io.rings.memory.registered"];
            if (OperatingSystem.IsWindows())
                Assert.Equal(Slabs, registered);
            else // the ring that lent the lease, or both
                Assert.True(registered is Slabs / 2 or Slabs, $"registered: {registered:N0} bytes");
        }

        using (var block = RingMemory.Allocate(1 << 20))
            Assert.True(RingMemory.LiveBytes >= 1 << 20, $"RingMemory bytes: {RingMemory.LiveBytes}");
    }

    [Fact]
    public async Task What_a_file_costs_the_pool_is_published_until_it_is_closed()
    {
        string path = Path.Combine(_dir, "data.bin");
        File.WriteAllBytes(path, new byte[1 << 20]);
        // The rings open their own handles after 256 operations whatever their pace: the test is about what is published,
        // not about when a file earns them (by default, 256 operations within 10 ms)
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, OwnHandlesRate = 0 });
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

    /// <summary>Linux: the soft limit of locked memory, in bytes (-1: unlimited).</summary>
    private static long LockLimit()
    {
        string? line = File.ReadLines("/proc/self/limits").FirstOrDefault(l => l.StartsWith("Max locked memory", StringComparison.Ordinal));
        string? soft = line?["Max locked memory".Length..].Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries)[0];
        return soft is null or "unlimited" ? -1 : long.Parse(soft, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>Linux: the memory the process has pinned (io_uring's registered memory among it), in bytes.</summary>
    private static long Pinned()
    {
        string? line = File.ReadLines("/proc/self/status").FirstOrDefault(l => l.StartsWith("VmPin:", StringComparison.Ordinal));
        return line is null ? 0 : long.Parse(line["VmPin:".Length..].Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries)[0], System.Globalization.CultureInfo.InvariantCulture) * 1024;
    }

    /// <summary>
    /// Until every ring of the pool has attached to its thread: a ring registers its buffers there, and says so in the
    /// pool's description only then. The pool does not wait for it: read at once, on two processors, the description
    /// named no registered buffers, and the tests ended before they checked anything (2 runs in 5).
    /// </summary>
    private static async Task Attached(RingPool pool)
    {
        foreach (RingThread ring in pool.Rings)
        {
            var ran = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Assert.True(ring.TryPost(new Signal(ran)));
            Assert.True(await Task.WhenAny(ran.Task, Task.Delay(Eventually.Guard)) == ran.Task, $"ring {ring.Index} ran no work item in {Eventually.Guard.TotalSeconds:N0} s");
        }
    }

    private sealed class Signal(TaskCompletionSource ran) : RingWorkItem
    {
        public override void Execute() => ran.SetResult();
    }

    private static bool RoomToPin(long bytes) => LockLimit() is var limit && (limit < 0 || Pinned() + PinnedByOthers() + bytes <= limit);

    /// <summary>Linux: what the other processes of this user have pinned. The kernel counts it with this one's: another run of these tests, on a developer's machine, takes all the room.</summary>
    private static long PinnedByOthers()
    {
        long sum = 0;
        string[] mine = Fields("self", "Uid:");
        foreach (string process in Directory.EnumerateDirectories("/proc").Select(static d => Path.GetFileName(d)!).Where(static d => char.IsAsciiDigit(d[0]) && d != $"{Environment.ProcessId}"))
        {
            if (Fields(process, "Uid:").SequenceEqual(mine) && Fields(process, "VmPin:") is [var kilobytes, ..])
                sum += long.Parse(kilobytes, System.Globalization.CultureInfo.InvariantCulture) * 1024;
        }

        return sum;

        static string[] Fields(string process, string name)
        {
            try
            {
                return File.ReadLines($"/proc/{process}/status").FirstOrDefault(l => l.StartsWith(name, StringComparison.Ordinal))?[name.Length..].Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries) ?? [];
            }
            catch (IOException)
            {
                return []; // it ended meanwhile
            }
        }
    }

    /// <summary>
    /// A test that needs that much locked memory: once there is room for it, and once more if another process took some meanwhile. Without a result if others keep it all: there is none on the machines of CI.
    /// </summary>
    private async Task WithRoomToPin(long bytes, Func<Task> test)
    {
        for (int attempt = 0; ; attempt++)
        {
            if (!await Eventually.Until(() => RoomToPin(bytes)))
            {
                long others = PinnedByOthers();
                Assert.True(others > 0, $"no room to pin {bytes} bytes in {Eventually.Guard.TotalSeconds:N0} s: {Pinned()} pinned by the process, limit {LockLimit()}");
                output.WriteLine($"Not run: other processes of this user keep {others} bytes of locked memory, of the {LockLimit()} that they all may have.");
                return;
            }

            try
            {
                await test();
                return;
            }
            catch (Xunit.Sdk.XunitException) when (attempt < 20 && PinnedByOthers() > 0)
            {
                await Task.Delay(Random.Shared.Next(50, 500)); // two runs that wait for each other do not go on together
            }
        }
    }

    // Linux, io_uring: a ring registers 1,024 RingMemory blocks; the next is refused, counted, and said once
    [LinuxFact]
    public Task A_registration_refused_is_counted_and_said_once() => WithRoomToPin(1025 * 4096L, async () =>
    {
        string path = Path.Combine(_dir, "data.bin");
        File.WriteAllBytes(path, new byte[1 << 20]);
        using var listener = new RefusalListener();

        // The 1,024 blocks pinned need half of a locked-memory limit of 8 MiB (here and on the CI runners), which the
        // rings of the pools of the tests before still held: the kernel tears a ring down after its pool is disposed,
        // in the background (90 refusals once, the test alone; and a ring created with no room left registers nothing,
        // which ended the test before it checked anything, 2 runs in 5). Started once there is room for them.
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await Attached(pool);
        if (!pool.Backend.StartsWith("io_uring", StringComparison.Ordinal) || !pool.Backend.Contains("registered buffers", StringComparison.Ordinal))
            return; // worker threads, or a ring that registers nothing: no table of caller memory to fill

        var blocks = Enumerable.Range(0, 1025).Select(_ => RingMemory.Allocate(4096)).ToArray();
        try
        {
            using var cts = new CancellationTokenSource(); // a cancellable token: never a direct call, which registers nothing
            using (RingFile file = RingFile.Open(path, pool: pool))
            {
                // A block's first operation registers nothing (a block used once is not worth two system calls): each one twice
                await Task.WhenAll(blocks.Select((b, i) => file.ReadAsync((i % 256) * 4096L, b.Memory, cts.Token).AsTask()));
                Assert.Equal(0, Collect(pool)["evariops.io.rings.memory.registered"]);
                await Task.WhenAll(blocks.Select((b, i) => file.ReadAsync((i % 256) * 4096L, b.Memory, cts.Token).AsTask()));
            }

            Dictionary<string, long> seen = Collect(pool);
            Assert.Equal(1, seen["evariops.io.rings.memory.registrations_refused"]);
            Assert.Equal(1024L * 4096, seen["evariops.io.rings.memory.registered"]); // no buffer lent: no slab registered
            lock (listener.Refusals)
            {
                var mine = listener.Refusals.Where(r => r.Pool == pool.Id).ToList();
                Assert.Single(mine);
                Assert.Contains(1024.ToString("N0"), mine[0].Reason, StringComparison.Ordinal); // in the culture of the message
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
    });

    // Linux, io_uring: an application that reads only into its own memory pins no slab; the first buffer a ring lends
    // registers its slab, and reads into the slab use it from then on
    [LinuxFact]
    public Task A_ring_registers_its_slab_when_it_lends_its_first_buffer() => WithRoomToPin(32 * 64 * 1024, async () =>
    {
        string path = Path.Combine(_dir, "data.bin");
        byte[] data = new byte[1 << 20];
        Random.Shared.NextBytes(data);
        File.WriteAllBytes(path, data);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Buffers = 32, BufferSize = 64 * 1024 });
        await Attached(pool);
        if (!pool.Backend.StartsWith("io_uring", StringComparison.Ordinal) || !pool.Backend.Contains("registered buffers", StringComparison.Ordinal))
            return;

        using var cts = new CancellationTokenSource(); // a cancellable token: through the I/O ring, never a direct call
        using RingFile file = RingFile.Open(path, buffered: true, pool: pool); // the application's array is not aligned for an unbuffered file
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
    });

    [Fact]
    public async Task Submissions_kernel_calls_and_direct_calls_are_published_as_the_rings_count_them()
    {
        string path = Path.Combine(_dir, "data.bin");
        File.WriteAllBytes(path, new byte[1 << 20]);

        // ResumeMode.Ring: concurrent reads go through the I/O ring; reads one after the other are the ring's direct calls
        // whatever the device (a CI runner's disk is slower than 1 ms): direct calls are what this test checks
        await using (var pool = new RingPool(new RingPoolOptions { Rings = 2, DirectSlowMicroseconds = 1_000_000 }))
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
            Assert.Equal(Sum(pool, r => Volatile.Read(ref r.Posted)), seen["evariops.io.rings.posted"]);
            Assert.True(seen["evariops.io.rings.posted"] > 0, "the reads of the thread pool's callers were not posted to the rings");
            Assert.True(seen["evariops.io.rings.submissions"] > 0, "no submission counted");
            Assert.True(seen["evariops.io.rings.operations.submitted"] >= seen["evariops.io.rings.submissions"], "fewer operations than submissions");
            Assert.Equal(Sum(pool, r => Volatile.Read(ref r.DirectOps)), seen["evariops.io.rings.direct_calls|read"]);
            Assert.True(seen["evariops.io.rings.direct_calls|read"] > 0, "no direct call of the ring");
            Assert.True(seen.ContainsKey("evariops.io.rings.direct_calls.time|read"));
        }
    }

    [Fact]
    public void Times_of_many_days_do_not_overflow()
    {
        long day = 24 * 3600 * System.Diagnostics.Stopwatch.Frequency;
        Assert.Equal(300L * 24 * 3600 * 1000, RingMetrics.Milliseconds(300 * day));
        Assert.Equal(1234, RingMetrics.Milliseconds(System.Diagnostics.Stopwatch.Frequency * 1234 / 1000));
    }
}
