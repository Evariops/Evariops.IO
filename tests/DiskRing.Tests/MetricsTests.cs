using System.Diagnostics.Metrics;

namespace DiskRing.Tests;

public sealed class MetricsTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "diskring-tests-" + Guid.NewGuid().ToString("N"));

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
            if (instrument.Meter.Name == "DiskRing")
                l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == "diskring.pool" && Convert.ToString(tag.Value, System.Globalization.CultureInfo.InvariantCulture) == id)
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
            if (seen.GetValueOrDefault("diskring.operations") >= 10)
                break;
            await Task.Delay(10);
        }

        Assert.True(seen["diskring.operations"] >= 10, $"operations: {seen["diskring.operations"]}");
        foreach (string name in new[]
        {
            "diskring.operations.in_flight", "diskring.operations.waiting", "diskring.operations.refused", "diskring.continuations.inline",
            "diskring.continuations.handed_over", "diskring.continuations.overruns", "diskring.thread_pool.stalls", "diskring.wait_timeouts",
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
