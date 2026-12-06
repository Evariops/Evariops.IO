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
}
