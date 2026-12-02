using System.Diagnostics;

namespace DiskRing.Bench;

// Rows that complete the comparison: FileStream used for random access (what most code does), and DiskRing
// consumed the way an application consumes it by default: from thread-pool code, with the options of
// RingPool.Shared, no tuning.
internal sealed partial class Suite
{
    private const string FromPool = "thread pool, default pool";

    // =============================================================================================
    // FileStream for random access: one stream per thread or task
    // =============================================================================================

    private Counters FileStreamRandomRead(int threads)
    {
        long ops = OnThreads(threads, t =>
        {
            using var stream = new FileStream(_dataCached, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 4096, FileOptions.RandomAccess);
            byte[] block = new byte[Small];
            ArraySegment<long> segment = Segment(_readOffsets, t, threads);
            long n = 0;
            for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
            {
                long offset = segment[i];
                stream.Position = offset;
                stream.ReadExactly(block);
                Verify(block, offset);
                if ((++n & 7) == 0 && Expired)
                    return n;
            }
        });
        return new(ops, ops * Small);
    }

    private Counters FileStreamRandomReadAsync(int tasks)
    {
        long ops = Task.WhenAll(Enumerable.Range(0, tasks).Select(t => Task.Run(async () =>
        {
            await using var stream = new FileStream(_dataCached, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 4096, FileOptions.Asynchronous | FileOptions.RandomAccess);
            byte[] block = new byte[Small];
            ArraySegment<long> segment = Segment(_readOffsets, t, tasks);
            long n = 0;
            for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
            {
                long offset = segment[i];
                stream.Position = offset;
                await stream.ReadExactlyAsync(block);
                Verify(block, offset);
                if ((++n & 7) == 0 && Expired)
                    return n;
            }
        }))).GetAwaiter().GetResult().Sum();
        return new(ops, ops * Small);
    }

    private Counters FileStreamRandomWrite(int threads)
    {
        long ops = OnThreads(threads, t =>
        {
            using var stream = new FileStream(_writeCached, FileMode.Open, FileAccess.Write, FileShare.ReadWrite, 4096, FileOptions.RandomAccess);
            byte[] block = new byte[Small];
            ArraySegment<long> segment = Segment(_writeOffsets, t, threads);
            long n = 0;
            for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
            {
                long offset = segment[i];
                Produce(block, offset);
                stream.Position = offset;
                stream.Write(block);
                if ((++n & 7) == 0 && Expired)
                    break;
            }

            stream.Flush(flushToDisk: true);
            return n;
        });
        return new(ops, ops * Small);
    }

    // =============================================================================================
    // DiskRing from thread-pool code, default pool
    // =============================================================================================

    private T WithDefaultPool<T>(string path, FileMode mode, FileAccess access, Func<RingFile, T> body)
    {
        RingPool pool = new(new RingPoolOptions());
        RingFile file = RingFile.Open(path, mode, access, FileShare.ReadWrite, pool: pool);
        try
        {
            return body(file);
        }
        finally
        {
            file.Dispose();
            pool.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
    }

    private Counters PoolRandomRead(int callers) => WithDefaultPool(_dataUncached, FileMode.Open, FileAccess.Read, file =>
    {
        long total = Task.WhenAll(Enumerable.Range(0, callers).Select(w => Task.Run(async () =>
        {
            ArraySegment<long> segment = Segment(_readOffsets, w, callers);
            long n = 0;
            for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
            {
                long offset = segment[i];
                using (IoLease lease = await file.ReadAsync(offset, Small))
                    Verify(lease.Span, offset);
                if ((++n & 15) == 0 && Expired)
                    return n;
            }
        }))).GetAwaiter().GetResult().Sum();
        return new Counters(total, total * Small);
    });

    private Counters PoolRandomWrite(int callers) => WithDefaultPool(_writeUncached, FileMode.Open, FileAccess.Write, file =>
    {
        long total = Task.WhenAll(Enumerable.Range(0, callers).Select(w => Task.Run(async () =>
        {
            using RingMemory memory = RingMemory.Allocate(Small);
            ArraySegment<long> segment = Segment(_writeOffsets, w, callers);
            long n = 0;
            for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
            {
                long offset = segment[i];
                Produce(memory.GetSpan(), offset);
                await file.WriteAsync(offset, memory.Memory);
                if ((++n & 15) == 0 && Expired)
                    return n;
            }
        }))).GetAwaiter().GetResult().Sum();
        file.FlushAsync().AsTask().GetAwaiter().GetResult();
        return new Counters(total, total * Small);
    });

    private Counters PoolScan() => WithDefaultPool(_dataUncached, FileMode.Open, FileAccess.Read, file => Task.Run(async () =>
    {
        long bytes = 0, ops = 0;
        await foreach (IoBlock chunk in file.ScanAsync(0, _seqReadBytes))
        {
            VerifyChunk(chunk.Span, chunk.Offset);
            bytes += chunk.Length;
            ops++;
        }

        return new Counters(bytes / Large, bytes); // per MiB, whatever the chunk size the scan chose
    }).GetAwaiter().GetResult());

    private Counters PoolStreamRead() => WithDefaultPool(_dataUncached, FileMode.Open, FileAccess.Read, file => Task.Run(async () =>
    {
        await using RingStream stream = file.CreateReadStream();
        byte[] buffer = GC.AllocateUninitializedArray<byte>(Large);
        long bytes = 0;
        while (bytes < _seqReadBytes)
        {
            int n = await stream.ReadAsync(buffer);
            if (n == 0)
                break;
            VerifyChunk(buffer.AsSpan(0, n), bytes);
            bytes += n;
        }

        return new Counters(bytes / Large, bytes);
    }).GetAwaiter().GetResult());

    private Counters PoolSeqWrite(string path, FileMode mode, long bytes, bool stream) => WithDefaultPool(path, mode, FileAccess.ReadWrite, file => Task.Run(async () =>
    {
        if (stream)
        {
            byte[] buffer = GC.AllocateUninitializedArray<byte>(Large);
            await using (RingStream output = file.CreateWriteStream(0, parallelism: 4, bufferCount: 32))
            {
                for (long position = 0; position < bytes; position += Large)
                {
                    Produce(buffer, position);
                    await output.WriteAsync(buffer);
                }
            }

            await file.FlushAsync();
        }
        else
        {
            RingWriter writer = file.CreateWriter(0, parallelism: 4, bufferCount: 32, bufferSize: Large);
            for (long position = 0; position < bytes; position += Large)
            {
                await writer.FlushAsync();
                Produce(writer.GetSpan(Large)[..Large], position);
                writer.Advance(Large);
            }

            await writer.CompleteAsync(flushToDisk: true);
            await writer.DisposeAsync();
        }

        return new Counters(bytes / Large, bytes);
    }).GetAwaiter().GetResult());

    private Counters PoolWal(int writers) => WithDefaultPool(_walUncached, FileMode.Open, FileAccess.Write, file =>
    {
        Histogram[] histograms = Enumerable.Range(0, writers).Select(_ => new Histogram()).ToArray();
        long region = _walSize / writers / Small * Small;
        long total = Task.WhenAll(Enumerable.Range(0, writers).Select(w => Task.Run(async () =>
        {
            using RingMemory memory = RingMemory.Allocate(Small);
            Histogram histogram = histograms[w];
            long count = 0;
            for (long position = w * region; !Expired; position = w * region + (position - w * region + Small) % region)
            {
                Produce(memory.GetSpan(), position);
                long t0 = Stopwatch.GetTimestamp();
                await file.WriteAsync(position, memory.Memory, writeThrough: true);
                histogram.Record(Stopwatch.GetTimestamp() - t0);
                count++;
            }

            return count;
        }))).GetAwaiter().GetResult().Sum();
        foreach (Histogram h in histograms)
            _latency.Merge(h);
        return new Counters(total, total * Small);
    });
}
