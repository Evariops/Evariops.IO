namespace Evariops.IO.Rings.Tests;

/// <summary>RingLog: group commit of records appended by concurrent writers.</summary>
public sealed class RingLogTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-log-" + Guid.NewGuid().ToString("N"));
    private RingPool _pool = null!;

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _pool = new RingPool(new RingPoolOptions { Rings = 4, Depth = 32, Buffers = 4, BufferSize = 4096 });
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        await _pool.DisposeAsync();
        Directory.Delete(_dir, recursive: true);
    }

    private static byte[] Record(int writer, int index, int length)
    {
        byte[] record = new byte[length];
        for (int i = 0; i < length; i++)
            record[i] = (byte)(writer * 7 + index * 13 + i);
        return record;
    }

    [Fact]
    public async Task Concurrent_appends_are_all_written_where_their_offsets_say()
    {
        string path = Path.Combine(_dir, "log.bin");
        using RingFile file = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, pool: _pool);
        file.SetLength(64 << 20);
        await using RingLog log = file.CreateLog(0, 64 << 20, maxBatchSize: 16 << 10, maxWritesInFlight: 4);

        const int Writers = 32, PerWriter = 100;
        var offsets = new long[Writers][];
        var lengths = new int[Writers][];
        await Task.WhenAll(Enumerable.Range(0, Writers).Select(w => Task.Run(async () =>
        {
            offsets[w] = new long[PerWriter];
            lengths[w] = new int[PerWriter];
            for (int i = 0; i < PerWriter; i++)
            {
                int length = 1 + (w * 31 + i * 17) % 3000; // unaligned lengths: records are packed, batches padded
                lengths[w][i] = length;
                offsets[w][i] = await log.AppendAsync(Record(w, i, length));
            }
        }))).WaitAsync(TimeSpan.FromSeconds(60));

        Assert.Equal(Writers * PerWriter, log.Records);
        Assert.True(log.Writes < log.Records, $"{log.Writes} writes for {log.Records} records: nothing was shared");
        Assert.Equal(0, log.Position % file.Alignment);

        await log.DisposeAsync();
        file.Dispose();
        byte[] content = File.ReadAllBytes(path);
        var seen = new HashSet<long>();
        for (int w = 0; w < Writers; w++)
        {
            for (int i = 0; i < PerWriter; i++)
            {
                long offset = offsets[w][i];
                Assert.True(seen.Add(offset), $"offset {offset} given twice");
                Assert.Equal(Record(w, i, lengths[w][i]), content.AsSpan((int)offset, lengths[w][i]).ToArray());
            }
        }
    }

    [Fact]
    public async Task Steady_state_appends_on_a_ring_allocate_nothing()
    {
        using RingFile file = RingFile.Open(Path.Combine(_dir, "alloc.bin"), FileMode.Create, FileAccess.ReadWrite, pool: _pool);
        file.SetLength(64 << 20);
        await using RingLog log = file.CreateLog(0, 64 << 20, maxBatchSize: 16 << 10, maxWritesInFlight: 4);
        byte[] record = Record(1, 1, 512);
        long allocated = await _pool.Run(async () =>
        {
            for (int i = 0; i < 1000; i++) // warm-up: pools, registries, tiering, the rings' own handles (after 256 writes)
                await log.AppendAsync(record);
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 2000; i++)
                await log.AppendAsync(record);
            return GC.GetAllocatedBytesForCurrentThread() - before;
        });
        Assert.Equal(0, allocated);
    }

    [Fact]
    public async Task A_record_that_does_not_fit_is_refused()
    {
        using RingFile file = RingFile.Open(Path.Combine(_dir, "small.bin"), FileMode.Create, FileAccess.ReadWrite, pool: _pool);
        file.SetLength(1 << 20);
        await using RingLog log = file.CreateLog(0, 64 << 10, maxBatchSize: 8 << 10, maxWritesInFlight: 1);
        for (int i = 0; i < 16; i++)
            await log.AppendAsync(new byte[4096]);
        Assert.Throws<InvalidOperationException>(() => { _ = log.AppendAsync(new byte[1]); });
        Assert.Throws<ArgumentOutOfRangeException>(() => { _ = log.AppendAsync(new byte[(8 << 10) + 1]); });
        Assert.Throws<ArgumentOutOfRangeException>(() => { _ = log.AppendAsync(ReadOnlySpan<byte>.Empty); });
    }

    [Fact]
    public async Task Dispose_waits_for_the_writes_in_flight()
    {
        using RingFile file = RingFile.Open(Path.Combine(_dir, "dispose.bin"), FileMode.Create, FileAccess.ReadWrite, pool: _pool);
        file.SetLength(16 << 20);
        RingLog log = file.CreateLog(0, 16 << 20);
        ValueTask<long>[] appends = Enumerable.Range(0, 64).Select(i => log.AppendAsync(Record(0, i, 4096))).ToArray();
        await log.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30));
        foreach (ValueTask<long> append in appends)
            Assert.True(append.IsCompletedSuccessfully);
        Assert.Throws<ObjectDisposedException>(() => { _ = log.AppendAsync(new byte[1]); });
    }
}
