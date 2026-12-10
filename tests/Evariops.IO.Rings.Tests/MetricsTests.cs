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

        // ResumeMode.ThreadPool: a caller alone makes its direct calls on its own thread
        await using (var pool = new RingPool(new RingPoolOptions { Rings = 2, Resume = ResumeMode.ThreadPool }))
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
