namespace Evariops.IO.Rings.Tests;

/// <summary>
/// Races of the lock-free code, replayed: <see cref="RaceWindow"/> holds one thread inside the window where the other
/// one acts. Each test fails on the code that had the race (a wake-up decided on a stale view, a drain decided on
/// counters read one after the other). Alone: the hook is static.
/// </summary>
[Collection("Alone")]
public sealed class LockFreeRaceTests : IAsyncLifetime
{
    private const int Hold = 250; // ms a thread is held at most in a window

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-race-" + Guid.NewGuid().ToString("N"));
    private RingPool _pool = null!;

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 4, BufferSize = 4096 });
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        RaceWindow.Hook = null;
        await _pool.DisposeAsync();
        Directory.Delete(_dir, recursive: true);
    }

    /// <summary>
    /// Installs a hook until the scope is disposed. Disposing removes it, then waits until no thread is inside it any
    /// more: what the hook uses (the test's events) must outlive every call. A call that read the hook just before its
    /// removal could otherwise run on a ring thread after the test disposed them, throw there, and kill the test host
    /// with every test not reported yet. Declared after the events, the scope is disposed before them, also when the
    /// test fails half-way.
    /// </summary>
    private sealed class RaceScope : IDisposable
    {
        private int _inside;
        private int _removed;

        public RaceScope(Action<int> hook) =>
            RaceWindow.Hook = site =>
            {
                Interlocked.Increment(ref _inside); // a full fence before _removed is read; Dispose sets it before reading _inside
                try
                {
                    if (Volatile.Read(ref _removed) == 0)
                        hook(site);
                }
                finally
                {
                    Interlocked.Decrement(ref _inside);
                }
            };

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _removed, 1) != 0)
                return;
            RaceWindow.Hook = null;
            if (!SpinWait.SpinUntil(() => Volatile.Read(ref _inside) == 0, TimeSpan.FromSeconds(10))) // a hook holds a thread 4 Hold at most
                throw new InvalidOperationException("A thread stayed inside the race hook.");
        }
    }

    private static byte Expected(long position) => (byte)(position * 31 + (position >> 9));

    private static byte[] Content(int length) => Enumerable.Range(0, length).Select(i => Expected(i)).ToArray();

    // The completion of a write reads "the producer waits for a buffer", then is held. Meanwhile the producer takes
    // the buffer that completion gave back, fills it, and waits again. The completion's wake-up, decided before, must
    // not resume the producer now: it has no buffer to take.
    // The ring is held from the start until the producer waits: its writes complete after that, and the completion
    // that gives a buffer back reads the wait. (Free, a ring on two processors completed them before the producer
    // published each of its waits: the window was not reached, 2 runs in 3.)
    [Fact]
    public async Task A_writer_is_not_woken_for_a_buffer_it_already_took()
    {
        string path = Path.Combine(_dir, "writer.bin");
        byte[] content = Content(256 << 10);
        int published = 0, stage = 0;
        using var read = new ManualResetEventSlim();
        using var race = new RaceScope(site =>
        {
            switch (site)
            {
                case RaceWindow.WriterWaitPublished:
                    Interlocked.Increment(ref published);
                    if (Volatile.Read(ref stage) == 0)
                        read.Wait(Eventually.Guard); // the first wait: a completion reads it before the producer looks again
                    break;
                case RaceWindow.WriterWake:
                    if (Interlocked.CompareExchange(ref stage, 1, 0) == 0)
                    {
                        int seen = Volatile.Read(ref published);
                        read.Set();
                        SpinWait.SpinUntil(() => Volatile.Read(ref published) > seen, Eventually.Guard); // until the producer waits again
                        Volatile.Write(ref stage, 2);
                    }

                    break;
                case RaceWindow.WriterWoken:
                    if (Interlocked.CompareExchange(ref stage, 3, 2) == 2)
                        Thread.Sleep(Hold / 2); // the ring is held: the producer runs before any other buffer comes back
                    break;
            }
        });

        Assert.True(_pool.Rings[0].TryPost(new HoldRing(() => Volatile.Read(ref published) > 0)));
        using (RingFile file = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, pool: _pool))
        {
            await Task.Run(async () =>
            {
                await using RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096);
                for (int i = 0; i < content.Length; i += 4096)
                    await writer.WriteAsync(content.AsMemory(i, 4096));
                await writer.CompleteAsync();
            }).WaitAsync(TimeSpan.FromSeconds(30));
        }

        race.Dispose();
        Assert.True(Volatile.Read(ref stage) >= 2, "the race window was not reached");
        Assert.Equal(content, File.ReadAllBytes(path));
    }

    // The completion of a write reads "the producer waits, and its wait is cancelled", then is held. Meanwhile that wait ends, by its token, and the producer fills the buffer that came back and
    // waits again, without a token. The completion's wake-up, decided before, must not cancel this wait: a flush that nobody cancelled threw OperationCanceledException.
    [Fact]
    public async Task A_wait_is_not_cancelled_for_the_one_before_it()
    {
        string path = Path.Combine(_dir, "cancelled.bin");
        byte[] content = Content(3 * 4096);
        int published = 0, ringCame = 0;
        using var cancels = new ManualResetEventSlim();
        using var ringRead = new ManualResetEventSlim();
        using var waitsAgain = new ManualResetEventSlim();
        using var race = new RaceScope(site =>
        {
            switch (site)
            {
                case RaceWindow.WriterWaitPublished:
                    if (Interlocked.Increment(ref published) == 2)
                        waitsAgain.Set();
                    break;
                case RaceWindow.WriterWake when RingThread.Current is null: // the token's: it lets the ring read the wait too
                    cancels.Set();
                    ringRead.Wait(Eventually.Guard);
                    break;
                case RaceWindow.WriterWake:
                    if (Interlocked.Exchange(ref ringCame, 1) == 0)
                    {
                        ringRead.Set();
                        waitsAgain.Wait(Eventually.Guard);
                    }

                    break;
            }
        });

        Assert.True(_pool.Rings[0].TryPost(new HoldRing(() => cancels.IsSet))); // nothing is written before
        using (RingFile file = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, pool: _pool))
        await using (RingWriter writer = file.CreateWriter(0, parallelism: 1, bufferCount: 2, bufferSize: 4096))
        {
            await writer.WriteAsync(content.AsMemory(0, 2 * 4096));
            using var giveUp = new CancellationTokenSource();
            Task first = writer.FlushAsync(giveUp.Token).AsTask();
            Assert.False(first.IsCompleted);
            Task cancel = Task.Run(giveUp.Cancel);
            await first.ContinueWith(static _ => { }, TaskScheduler.Default).WaitAsync(Eventually.Guard); // a buffer came back as it was cancelled: either end is right
            await cancel.WaitAsync(Eventually.Guard);
            await writer.WriteAsync(content.AsMemory(2 * 4096)).AsTask().WaitAsync(Eventually.Guard); // the buffer that came back
            await writer.FlushAsync().AsTask().WaitAsync(Eventually.Guard);
            await writer.CompleteAsync();
        }

        race.Dispose();
        Assert.True(waitsAgain.IsSet && ringCame == 1, "the race window was not reached");
        Assert.Equal(content, File.ReadAllBytes(path));
    }

    /// <summary>Holds its ring's thread until <paramref name="until"/> is true (<see cref="Eventually.Guard"/> at most).</summary>
    private sealed class HoldRing(Func<bool> until) : RingWorkItem
    {
        public override void Execute()
        {
            var clock = System.Diagnostics.Stopwatch.StartNew();
            while (!until() && clock.Elapsed < Eventually.Guard)
                Thread.Sleep(1);
        }
    }

    // The ring sees a block ready for the consumer, then is held. Meanwhile the consumer (busy until then) takes that
    // block and every other one, and waits. The ring's wake-up, decided before, must not resume the consumer now:
    // there is nothing to take.
    [Fact]
    public async Task A_consumer_is_not_woken_for_a_block_it_already_took()
    {
        const int size = 2 << 20;
        string path = Path.Combine(_dir, "scan.bin");
        File.WriteAllBytes(path, Content(size));
        int published = 0, stage = 0, busy = 0;
        using var race = new RaceScope(site =>
        {
            switch (site)
            {
                case RaceWindow.PumpWaitPublished:
                    Interlocked.Increment(ref published);
                    break;
                case RaceWindow.PumpWake:
                    if (Volatile.Read(ref busy) == 1 && Interlocked.CompareExchange(ref stage, 1, 0) == 0)
                    {
                        int seen = Volatile.Read(ref published);
                        SpinWait.SpinUntil(() => Volatile.Read(ref published) > seen, 8 * Hold); // until the consumer waits
                        Volatile.Write(ref stage, 2);
                    }

                    break;
                case RaceWindow.PumpWoken:
                    if (Interlocked.CompareExchange(ref stage, 3, 2) == 2)
                        Thread.Sleep(Hold / 2); // the ring is held: the consumer runs before any other block is ready
                    break;
            }
        });

        using RingFile file = RingFile.Open(path, pool: _pool);
        long expected = 0;
        await Task.Run(async () =>
        {
            int blocks = 0;
            await foreach (IoBlock block in file.ScanAsync(0, -1, 4096))
            {
                Assert.Equal(expected, block.Offset);
                Assert.Equal(Expected(block.Offset), block.Span[0]);
                expected += block.Length;
                if (++blocks > 32 && blocks < 200 && Volatile.Read(ref stage) == 0)
                {
                    // Slow, and not waiting: blocks become ready meanwhile
                    Volatile.Write(ref busy, 1);
                    Thread.Sleep(20);
                    Volatile.Write(ref busy, 0);
                }
            }
        }).WaitAsync(TimeSpan.FromSeconds(30));

        race.Dispose();
        Assert.True(Volatile.Read(ref stage) >= 2, "the race window was not reached");
        Assert.Equal(size, expected);
    }
}
