namespace DiskRing.Tests;

/// <summary>
/// Races of the lock-free code, replayed: <see cref="RaceWindow"/> holds one thread inside the window where the other
/// one acts. Each test fails on the code that had the race (a wake-up decided on a stale view, a drain decided on
/// counters read one after the other). Alone: the hook is static.
/// </summary>
[Collection("Alone")]
public sealed class LockFreeRaceTests : IAsyncLifetime
{
    private const int Hold = 250; // ms a thread is held at most in a window

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "diskring-race-" + Guid.NewGuid().ToString("N"));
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

    private static byte Expected(long position) => (byte)(position * 31 + (position >> 9));

    private static byte[] Content(int length) => Enumerable.Range(0, length).Select(i => Expected(i)).ToArray();

    // The completion of a write reads "the producer waits for a buffer", then is held. Meanwhile the producer takes
    // the buffer that completion gave back, fills it, and waits again. The completion's wake-up, decided before, must
    // not resume the producer now: it has no buffer to take.
    [Fact]
    public async Task A_writer_is_not_woken_for_a_buffer_it_already_took()
    {
        string path = Path.Combine(_dir, "writer.bin");
        byte[] content = Content(256 << 10);
        int published = 0, stage = 0;
        using var read = new ManualResetEventSlim();
        RaceWindow.Hook = site =>
        {
            switch (site)
            {
                case RaceWindow.WriterWaitPublished:
                    Interlocked.Increment(ref published);
                    if (Volatile.Read(ref stage) == 0)
                        read.Wait(Hold); // the first wait: a completion reads it before the producer looks again
                    break;
                case RaceWindow.WriterWake:
                    if (Interlocked.CompareExchange(ref stage, 1, 0) == 0)
                    {
                        int seen = Volatile.Read(ref published);
                        read.Set();
                        SpinWait.SpinUntil(() => Volatile.Read(ref published) > seen, 4 * Hold); // until the producer waits again
                        Volatile.Write(ref stage, 2);
                    }

                    break;
                case RaceWindow.WriterWoken:
                    if (Interlocked.CompareExchange(ref stage, 3, 2) == 2)
                        Thread.Sleep(Hold / 2); // the ring is held: the producer runs before any other buffer comes back
                    break;
            }
        };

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

        RaceWindow.Hook = null;
        Assert.True(Volatile.Read(ref stage) >= 2, "the race window was not reached");
        Assert.Equal(content, File.ReadAllBytes(path));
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
        RaceWindow.Hook = site =>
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
        };

        using RingFile file = RingFile.Open(path, pool: _pool);
        long expected = 0;
        await Task.Run(async () =>
        {
            int blocks = 0;
            await foreach (IoBlock block in file.ScanAsync(chunkSize: 4096))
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

        RaceWindow.Hook = null;
        Assert.True(Volatile.Read(ref stage) >= 2, "the race window was not reached");
        Assert.Equal(size, expected);
    }

    // One write slot. Record A is being written, record B waits for the slot. DisposeAsync finds the slot taken; then
    // A's completion frees the slot and, a moment later, takes it again for B. A drain check that reads "no write in
    // flight" in between, and "no batch waiting" after, would complete (and free the batches) before B is written.
    [Fact]
    public async Task Disposing_a_log_waits_for_the_batch_that_takes_the_slot_just_freed()
    {
        string path = Path.Combine(_dir, "log.bin");
        byte[] recordA = Content(512), recordB = Content(1024)[512..];
        using var disposePumped = new ManualResetEventSlim();
        using var slotFreed = new ManualResetEventSlim();
        using var drainChecked = new ManualResetEventSlim();
        using var batchTaken = new ManualResetEventSlim();
        using var released = new ManualResetEventSlim();
        int retiring = 0;
        RaceWindow.Hook = site =>
        {
            switch (site)
            {
                case RaceWindow.LogRetiring: // ring, A is written: the dispose looks for a slot before this one is freed
                    if (Interlocked.Exchange(ref retiring, 1) == 0)
                        disposePumped.Wait(4 * Hold);
                    break;
                case RaceWindow.LogDisposing: // dispose, found no slot: goes on once the ring has freed A's
                    disposePumped.Set();
                    slotFreed.Wait(Hold);
                    break;
                case RaceWindow.LogSlotFreed: // ring, slot freed and not taken again yet: the dispose checks now
                    if (disposePumped.IsSet && !slotFreed.IsSet)
                    {
                        slotFreed.Set();
                        drainChecked.Wait(Hold);
                    }

                    break;
                case RaceWindow.LogDrainCheck: // a drain check under way: the ring takes the slot for B meanwhile
                    if (!drainChecked.IsSet)
                    {
                        drainChecked.Set();
                        batchTaken.Wait(Hold);
                    }

                    break;
                case RaceWindow.LogBatchTaken: // ring, about to write B: the dispose finishes its check first
                    if (drainChecked.IsSet && !batchTaken.IsSet)
                    {
                        batchTaken.Set();
                        released.Wait(Hold);
                    }

                    break;
            }
        };

        long offsetA, offsetB;
        using (RingFile file = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, pool: _pool))
        {
            file.SetLength(1 << 20);
            RingLog log = file.CreateLog(0, 1 << 20, maxBatchSize: 16 << 10, maxWritesInFlight: 1);
            ValueTask<long> a = log.AppendAsync(recordA);
            ValueTask<long> b = log.AppendAsync(recordB);
            Task disposed = log.DisposeAsync().AsTask();
            try
            {
                await disposed.WaitAsync(TimeSpan.FromSeconds(30));
                Assert.True(a.IsCompleted && b.IsCompleted, "DisposeAsync completed before every record appended was written");
            }
            finally
            {
                released.Set();
                RaceWindow.Hook = null;
            }

            offsetA = await a;
            offsetB = await b;
        }

        Assert.True(disposePumped.IsSet && slotFreed.IsSet, "the race window was not reached");
        byte[] written = File.ReadAllBytes(path);
        Assert.Equal(recordA, written.AsSpan((int)offsetA, recordA.Length).ToArray());
        Assert.Equal(recordB, written.AsSpan((int)offsetB, recordB.Length).ToArray());
    }
}
