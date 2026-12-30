namespace Evariops.IO.Rings.Tests;

/// <summary>RingPoolOptions.MaxPerformance: a ring looks for work for a short while before it sleeps, and only where work comes.</summary>
[Collection("Alone")]
public sealed class MaxPerformanceTests : IAsyncLifetime
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), "evariops-io-max-" + Guid.NewGuid().ToString("N"));

    public async Task InitializeAsync()
    {
        byte[] content = new byte[64 * 4096];
        for (int b = 0; b < 64; b++)
            content.AsSpan(b * 4096, 4096).Fill((byte)b);
        await File.WriteAllBytesAsync(_path, content);
    }

    public Task DisposeAsync()
    {
        File.Delete(_path);
        return Task.CompletedTask;
    }

    private static long Looked(RingPool pool) => pool.AllRings.Sum(r => Volatile.Read(ref r.LookedTicks));

    /// <summary>One operation at a time from another thread, a little apart: the ring waits between them, for less than 50 µs mostly.</summary>
    private async Task Read(RingPool pool, int count)
    {
        using RingFile file = RingFile.Open(_path, FileMode.Open, FileAccess.Read, pool: pool);
        using var token = new CancellationTokenSource(); // cancellable: no direct calls
        for (int i = 0; i < count; i++)
        {
            using IoLease lease = await file.ReadAsync(i % 64 * 4096L, 4096, token.Token);
            Assert.Equal((byte)(i % 64), lease.Span[4095]);
        }
    }

    private sealed class Piece : RingWorkItem
    {
        public int Runs;

        public override void Execute() => Volatile.Write(ref Runs, Runs + 1);
    }

    /// <summary>
    /// Pieces of work, each posted as soon as the last one has run: the ring waits for some microseconds between them, whatever the machine.
    /// Reads left that to its disk: on a CI runner, where one takes more than 50 µs, the ring was right not to look.
    /// </summary>
    private static void Work(RingPool pool, int count, int milliseconds = 0)
    {
        var piece = new Piece();
        for (int i = 1; i <= count; i++)
        {
            if (milliseconds > 0)
                Thread.Sleep(milliseconds);
            Assert.True(pool.Rings[0].TryPost(piece));
            for (var wait = new SpinWait(); Volatile.Read(ref piece.Runs) < i;)
                wait.SpinOnce(sleep1Threshold: -1);
        }
    }

    [Fact]
    public async Task By_default_a_ring_never_looks_for_work()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Resume = ResumeMode.ThreadPool });
        await Read(pool, 2000);
        Work(pool, 2000);
        Assert.Equal(0, Looked(pool));
        Assert.True(pool.GetStatistics().Sleeps > 0);
    }

    [LinuxFact]
    public async Task Asked_for_performance_it_looks_while_work_comes_and_sleeps_when_none_does()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Resume = ResumeMode.ThreadPool, MaxPerformance = true });
        for (int round = 0; round < 3; round++) // it looks again after a rest
        {
            long looked = Looked(pool);
            Work(pool, 5000);
            Assert.True(Looked(pool) > looked, $"round {round}: it never looked");
            await Task.Delay(100);
            long idle = Looked(pool), slept = pool.GetStatistics().Sleeps;
            await Task.Delay(500);
            Assert.InRange(Looked(pool) - idle, 0, System.Diagnostics.Stopwatch.Frequency / 1000); // a millisecond in 500 at most
            Assert.InRange(pool.GetStatistics().Sleeps - slept, 0, 100);
        }
    }

    // Work that comes a millisecond apart is not worth looking for: the ring stops after the first few times
    [LinuxFact]
    public async Task Asked_for_performance_it_does_not_look_for_work_that_takes_long_to_come()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Resume = ResumeMode.ThreadPool, MaxPerformance = true });
        Work(pool, 50, milliseconds: 1);
        long looked = Looked(pool);
        Work(pool, 50, milliseconds: 1);
        Assert.Equal(looked, Looked(pool));
    }

    // The regulation takes it off the CPU time of the ring: counted while other threads had the processor, a busy ring seemed to have time left
    [LinuxFact]
    public async Task The_time_it_looks_is_time_it_had_a_processor()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Resume = ResumeMode.ThreadPool, MaxPerformance = true });
        bool over = false;
        Thread[] others = [.. Enumerable.Range(0, 2 * Environment.ProcessorCount).Select(_ => new Thread(() =>
        {
            while (!Volatile.Read(ref over))
                Thread.SpinWait(100);
        }))];
        Array.ForEach(others, t => t.Start());
        try
        {
            for (long end = Environment.TickCount64 + 1000; Environment.TickCount64 < end;)
                Work(pool, 10);
        }
        finally
        {
            Volatile.Write(ref over, true);
            Array.ForEach(others, t => t.Join());
        }

        double looked = Looked(pool) * 1e3 / System.Diagnostics.Stopwatch.Frequency, ran = pool.Rings[0].CycleTime / 1e6;
        // An interruption shorter than those it takes off is counted (up to 13 % more than it ran, on a shared runner). With them all, it was 12 times as much
        Assert.True(looked <= 2 * ran, $"it looked for {looked:F1} ms, and ran for {ran:F1} ms");
    }

    // Marked as awake while it looks, it is not woken by who posts to it: it has to see what comes by itself, whatever it is
    [LinuxFact]
    public async Task Nothing_is_left_waiting_by_a_ring_that_looks()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, MaxPerformance = true });
        using var token = new CancellationTokenSource(Eventually.Guard);
        await Task.WhenAll(Enumerable.Range(0, 8).Select(n => Task.Run(async () =>
        {
            var random = new Random(n);
            for (int i = 0; i < 20; i++)
            {
                await Read(pool, random.Next(200));
                Assert.Equal(n, await pool.Run(async () =>
                {
                    await Task.Yield();
                    return n;
                }).WaitAsync(token.Token));
                await Task.Delay(random.Next(2), token.Token);
            }
        })));
        Assert.Equal(0, pool.GetStatistics().WaitTimeouts); // no wake-up was lost: a sleep would have ended by its second
    }
}
