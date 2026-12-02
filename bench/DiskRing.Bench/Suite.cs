using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using System.IO.MemoryMappedFiles;
using System.Runtime.InteropServices;
using System.Text;
using DiskRing.Interop;
using Microsoft.Win32.SafeHandles;

namespace DiskRing.Bench;

internal readonly record struct Counters(long Ops, long Bytes);

internal sealed record Case(string Group, string Api, string Shape, bool IsRing, Func<Counters> Run);

internal sealed record Row(Case Case, double Seconds, double ProcCpu, double SysCores, Counters Counters)
{
    public double Iops => Counters.Ops / Seconds;
    public double GBps => Counters.Bytes / Seconds / 1e9;
    public double ProcUsPerOp => ProcCpu * 1e6 / Counters.Ops;
    public double ProcCores => ProcCpu / Seconds;
}

/// <summary>
/// DiskRing vs every file API shipped with .NET, cold cache, every read verified, writes made durable
/// (flush included in the time). Medians of N repetitions.
/// </summary>
internal sealed class Suite
{
    private const FileOptions NoBuffering = (FileOptions)0x20000000; // honored by .NET, not publicly named
    private const int Small = 4096;
    private const int Large = 1 << 20;
    private const string RandomRead = "Random read 4 KiB";
    private const string SeqRead = "Sequential read 1 MiB";
    private const string RandomWrite = "Random write 4 KiB (+ durable flush)";
    private const string SeqWrite = "Sequential write 1 MiB (+ durable flush)";

    // Cached and uncached methods never share a file: once NTFS has a cache section for a file,
    // uncached I/O on it must stay coherent with the cache and collapses (measured: ~390K -> ~8K IOPS),
    // and the section outlives the handles and the purge. Each family gets its own pristine file.
    private readonly string _dataCached;
    private readonly string _dataUncached;
    private readonly string _writeCached;
    private readonly string _writeUncached;
    private readonly long _dataSize;
    private readonly long _writeSize;
    private readonly long _seqReadBytes;
    private readonly long _seqWriteBytes;
    private readonly double _readSeconds;
    private readonly double _writeSeconds;
    private readonly int _reps;
    private readonly string? _filter;
    private readonly AlignedBuffer _template = new(Large);
    private long[] _readOffsets = [];
    private long[] _writeOffsets = [];
    private long _deadline;

    public Suite(string dir, double readSeconds, double writeSeconds, int reps, string? filter, int dataGiB, int seqReadGiB, int seqWriteGiB)
    {
        Directory.CreateDirectory(dir);
        _dataCached = Path.Combine(dir, "data-cached.bin");
        _dataUncached = Path.Combine(dir, "data-uncached.bin");
        _writeCached = Path.Combine(dir, "write-cached.bin");
        _writeUncached = Path.Combine(dir, "write-uncached.bin");
        _dataSize = (long)dataGiB << 30;
        _writeSize = Math.Max(16L << 30, (long)seqWriteGiB << 30);
        _seqReadBytes = Math.Min(_dataSize, (long)seqReadGiB << 30);
        _seqWriteBytes = (long)seqWriteGiB << 30;
        _readSeconds = readSeconds;
        _writeSeconds = writeSeconds;
        _reps = reps;
        _filter = filter;
        TestData.Stamp(_template.GetSpan(), 0);
    }

    private bool Expired => Stopwatch.GetTimestamp() > _deadline;

    private string DataFor(FileOptions options) => options.HasFlag(NoBuffering) ? _dataUncached : _dataCached;

    private string WriteFor(FileOptions options) => options.HasFlag(NoBuffering) ? _writeUncached : _writeCached;

    private IEnumerable<string> Files => [_dataCached, _dataUncached, _writeCached, _writeUncached];

    private IEnumerable<Case> Cases()
    {
        // ---- random 4K reads
        yield return new(RandomRead, "RandomAccess.Read", "sync · 1 thread", false, () => SyncRandomRead(1, FileOptions.None));
        yield return new(RandomRead, "RandomAccess.Read", "sync · 32 threads", false, () => SyncRandomRead(32, FileOptions.None));
        yield return new(RandomRead, "RandomAccess.Read +NoBuffering", "sync · 32 threads", false, () => SyncRandomRead(32, NoBuffering));
        yield return new(RandomRead, "RandomAccess.ReadAsync", "async · QD128", false, () => AsyncRandomRead(128, FileOptions.None));
        yield return new(RandomRead, "RandomAccess.ReadAsync +NoBuffering", "async · QD128", false, () => AsyncRandomRead(128, NoBuffering));
        yield return new(RandomRead, "MemoryMappedFile", "1 thread", false, () => MmfRandomRead(1));
        yield return new(RandomRead, "MemoryMappedFile", "32 threads", false, () => MmfRandomRead(32));
        yield return new(RandomRead, "DiskRing", "1 thread · QD128", true, () => RingRandomRead(1, 128));
        yield return new(RandomRead, "DiskRing", "4 threads · QD64", true, () => RingRandomRead(4, 64));
        yield return new(RandomRead, "DiskRing", "16 threads · QD32", true, () => RingRandomRead(16, 32));
        yield return new(RandomRead, "DiskRing", "32 threads · QD16", true, () => RingRandomRead(32, 16));

        // ---- sequential 1 MiB reads
        yield return new(SeqRead, "FileStream", "sync · 1 thread", false, () => FileStreamSeqRead());
        yield return new(SeqRead, "FileStream (useAsync)", "async · 1 thread", false, () => FileStreamSeqReadAsync().GetAwaiter().GetResult());
        yield return new(SeqRead, "RandomAccess.Read +NoBuffering", "sync · 1 thread", false, () => SyncSeqRead());
        yield return new(SeqRead, "RandomAccess.ReadAsync +NoBuffering", "async · QD8", false, () => AsyncSeqRead(8));
        yield return new(SeqRead, "MemoryMappedFile", "1 thread", false, () => MmfSeqRead());
        yield return new(SeqRead, "DiskRing.Scan", "1 thread · QD8", true, () => RingScan(8));

        // ---- random 4K writes
        yield return new(RandomWrite, "RandomAccess.Write", "sync · 32 threads", false, () => SyncRandomWrite(32, FileOptions.None));
        yield return new(RandomWrite, "RandomAccess.Write +NoBuffering", "sync · 32 threads", false, () => SyncRandomWrite(32, NoBuffering));
        yield return new(RandomWrite, "RandomAccess.WriteAsync +NoBuffering", "async · QD128", false, () => AsyncRandomWrite(128));
        yield return new(RandomWrite, "MemoryMappedFile", "32 threads", false, () => MmfRandomWrite(32));
        yield return new(RandomWrite, "DiskRing", "1 thread · QD128", true, () => RingRandomWrite(1, 128));
        yield return new(RandomWrite, "DiskRing", "16 threads · QD32", true, () => RingRandomWrite(16, 32));
        yield return new(RandomWrite, "DiskRing", "32 threads · QD16", true, () => RingRandomWrite(32, 16));

        if (Environment.GetCommandLineArgs().Contains("--write-sweep"))
        {
            foreach (int threads in new[] { 8, 16, 32 })
            foreach (int depth in new[] { 1, 2, 4, 8 })
                yield return new(RandomWrite, "DiskRing (sweep)", $"{threads} threads · QD{depth}", true, () => RingRandomWrite(threads, depth));
        }

        // ---- sequential 1 MiB writes
        yield return new(SeqWrite, "FileStream", "sync · 1 thread", false, () => FileStreamSeqWrite());
        yield return new(SeqWrite, "RandomAccess.Write +NoBuffering", "sync · 1 thread", false, () => SyncSeqWrite());
        yield return new(SeqWrite, "RandomAccess.WriteAsync +NoBuffering", "async · QD8", false, () => AsyncSeqWrite(8));
        yield return new(SeqWrite, "MemoryMappedFile", "1 thread", false, () => MmfSeqWrite());
        yield return new(SeqWrite, "DiskRing.CreateWriter", "1 thread · QD8", true, () => RingSeqWrite(8));
        yield return new(SeqWrite, "DiskRing.CreateWriter", "2 threads (halves) · QD8", true, () => RingSeqWriteSplit(2, 8));
    }

    // =============================================================================================
    // Harness
    // =============================================================================================

    public void Run()
    {
        Console.WriteLine($"DiskRing bench | {CpuName()} | {Environment.ProcessorCount} logical CPUs | Windows {Environment.OSVersion.Version} | .NET {Environment.Version}");
        Console.WriteLine($"IoRing {IoRing.Capabilities} | files in {Path.GetDirectoryName(_dataCached)}: data {_dataSize >> 30} GiB, write target {_writeSize >> 30} GiB (one copy for cached APIs, one for uncached)");
        Console.WriteLine($"random: {_readSeconds}s reads / {_writeSeconds}s writes per run | sequential: {_seqReadBytes >> 30} GiB read / {_seqWriteBytes >> 30} GiB write | median of {_reps}");
        Console.WriteLine("cold cache before every run (file cache purged), every block read is verified, writes include FlushFileBuffers\n");

        TestData.Ensure(_dataCached, _dataSize);
        TestData.Ensure(_dataUncached, _dataSize);
        TestData.Ensure(_writeCached, _writeSize);
        TestData.Ensure(_writeUncached, _writeSize);
        int count = (int)Math.Min(_dataSize / Small, 8 << 20);
        _readOffsets = TestData.RandomBlockOffsets(_dataSize, count, seed: 1);
        _writeOffsets = TestData.RandomBlockOffsets(_writeSize, (int)Math.Min(_writeSize / Small, 8 << 20), seed: 2);

        var rows = new List<Row>();
        foreach (IGrouping<string, Case> group in Cases().Where(Selected).GroupBy(c => c.Group))
        {
            Console.WriteLine($"== {group.Key}");
            foreach (Case c in group)
            {
                Row row = Enumerable.Range(0, _reps).Select(_ => RunOnce(c)).OrderBy(r => r.Counters.Bytes / r.Seconds).ElementAt(_reps / 2);
                rows.Add(row);
                Console.WriteLine($"   {c.Api,-38} {c.Shape,-20} {Throughput(row),14} {row.ProcUsPerOp,9:F2} µs/op {row.ProcCores,6:F2} proc cores {row.SysCores,6:F2} sys cores");
            }

            Console.WriteLine();
        }

        string report = Markdown(rows);
        Console.WriteLine(report);
        string resultsDir = Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "results");
        Directory.CreateDirectory(resultsDir);
        string file = Path.GetFullPath(Path.Combine(resultsDir, $"{DateTime.Now:yyyyMMdd-HHmm}.md"));
        File.WriteAllText(file, report);
        Console.WriteLine($"saved {file}");
    }

    private bool Selected(Case c) =>
        _filter is null || $"{c.Group} {c.Api} {c.Shape}".Contains(_filter, StringComparison.OrdinalIgnoreCase);

    private Row RunOnce(Case c)
    {
        foreach (string file in Files)
            TestData.PurgeCache(file);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        double idleCores = IdleCores(TimeSpan.FromMilliseconds(250));
        TimeSpan cpu0 = Process.GetCurrentProcess().TotalProcessorTime;
        double sys0 = SystemBusySeconds();
        long t0 = Stopwatch.GetTimestamp();
        _deadline = t0 + (long)(Stopwatch.Frequency * (c.Group.StartsWith("Random write") ? _writeSeconds : _readSeconds));
        Counters counters = c.Run();
        double seconds = Stopwatch.GetElapsedTime(t0).TotalSeconds;
        double proc = (Process.GetCurrentProcess().TotalProcessorTime - cpu0).TotalSeconds;
        double sys = (SystemBusySeconds() - sys0) / seconds - idleCores;
        return new Row(c, seconds, proc, Math.Max(0, sys), counters);
    }

    private static string Throughput(Row r) =>
        r.Case.Group.StartsWith("Random") ? $"{r.Iops:N0} IOPS" : $"{r.GBps:F2} GB/s";

    private static double Score(Row r) => r.Counters.Bytes / r.Seconds;

    private string Markdown(List<Row> rows)
    {
        var sb = new StringBuilder();
        sb.AppendLine($"# DiskRing vs .NET file APIs — {DateTime.Now:yyyy-MM-dd HH:mm}");
        sb.AppendLine();
        sb.AppendLine($"- {CpuName()}, {Environment.ProcessorCount} logical CPUs, Windows {Environment.OSVersion.Version}, .NET {Environment.Version}");
        sb.AppendLine($"- IoRing v{IoRing.Capabilities.MaxVersion}, files on `{Path.GetPathRoot(_dataCached)}` (data {_dataSize >> 30} GiB, write target {_writeSize >> 30} GiB; cached and uncached APIs use separate copies)");
        sb.AppendLine($"- Cold cache for every run, every block read verified, writes include a durable flush. Median of {_reps}.");
        sb.AppendLine("- `proc cores`: CPU used by the benchmark process. `sys cores`: whole-machine CPU minus the idle baseline measured just before the run (includes DPCs, cache manager, BitLocker...).");
        foreach (IGrouping<string, Row> group in rows.GroupBy(r => r.Case.Group))
        {
            bool random = group.Key.StartsWith("Random");
            double bestNet = group.Where(r => !r.Case.IsRing).Select(Score).DefaultIfEmpty(double.NaN).Max();
            sb.AppendLine();
            sb.AppendLine($"## {group.Key}");
            sb.AppendLine();
            sb.AppendLine($"| API | Shape | {(random ? "IOPS" : "GB/s")} | vs best .NET | CPU µs / op | proc cores | sys cores |");
            sb.AppendLine("|---|---|---:|---:|---:|---:|---:|");
            foreach (Row r in group.OrderByDescending(Score))
            {
                string api = r.Case.IsRing ? $"**{r.Case.Api}**" : r.Case.Api;
                string value = random ? r.Iops.ToString("N0", CultureInfo.InvariantCulture) : r.GBps.ToString("F2", CultureInfo.InvariantCulture);
                string ratio = double.IsNaN(bestNet) ? "" : $"{Score(r) / bestNet:F2}×";
                sb.AppendLine(FormattableString.Invariant($"| {api} | {r.Case.Shape} | {value} | {ratio} | {r.ProcUsPerOp:F2} | {r.ProcCores:F2} | {r.SysCores:F2} |"));
            }
        }

        return sb.ToString();
    }

    private static string CpuName()
    {
        try
        {
            return (Microsoft.Win32.Registry.GetValue(@"HKEY_LOCAL_MACHINE\HARDWARE\DESCRIPTION\System\CentralProcessor\0", "ProcessorNameString", null) as string)?.Trim() ?? "?";
        }
        catch
        {
            return "?";
        }
    }

    internal static unsafe double SystemBusySeconds()
    {
        long idle, kernel, user;
        return Native.GetSystemTimes(&idle, &kernel, &user) != 0 ? (kernel + user - idle) / 1e7 : 0; // kernel time includes idle
    }

    private static double IdleCores(TimeSpan window)
    {
        double s0 = SystemBusySeconds();
        long t0 = Stopwatch.GetTimestamp();
        Thread.Sleep(window);
        return (SystemBusySeconds() - s0) / Stopwatch.GetElapsedTime(t0).TotalSeconds;
    }

    // =============================================================================================
    // Helpers
    // =============================================================================================

    private static long OnThreads(int threads, Func<int, long> body)
    {
        long total = 0;
        var workers = new Thread[threads];
        for (int t = 0; t < threads; t++)
        {
            int id = t;
            workers[t] = new Thread(() => Interlocked.Add(ref total, body(id))) { IsBackground = true };
        }

        foreach (Thread w in workers)
            w.Start();
        foreach (Thread w in workers)
            w.Join();
        return total;
    }

    private static ArraySegment<long> Segment(long[] offsets, int index, int count)
    {
        int stride = offsets.Length / count;
        return new ArraySegment<long>(offsets, index * stride, stride);
    }

    private static void Verify(ReadOnlySpan<byte> block, long offset)
    {
        if (MemoryMarshal.Read<long>(block) != offset)
            throw new InvalidDataException($"Unexpected data at offset {offset}");
    }

    private static void VerifyChunk(ReadOnlySpan<byte> chunk, long offset)
    {
        for (int b = 0; b < chunk.Length; b += Small)
            Verify(chunk[b..], offset + b);
    }

    private void Produce(Span<byte> block, long offset)
    {
        _template.GetSpan()[..block.Length].CopyTo(block);
        MemoryMarshal.Write(block, in offset);
    }

    private static SafeFileHandle Open(string path, FileAccess access, FileOptions options) =>
        File.OpenHandle(path, FileMode.Open, access, FileShare.ReadWrite, options);

    private static SafeFileHandle[] OpenMany(string path, int count, FileAccess access, FileOptions options) =>
        Enumerable.Range(0, count).Select(_ => Open(path, access, options)).ToArray();

    private static void FlushToDisk(SafeFileHandle handle)
    {
        if (Native.FlushFileBuffers(handle) == 0)
            throw new IOException($"FlushFileBuffers failed: {Marshal.GetLastPInvokeError()}");
    }

    private static void DisposeAll(SafeFileHandle[] handles)
    {
        foreach (SafeFileHandle h in handles)
            h.Dispose();
    }

    // =============================================================================================
    // Random 4K reads
    // =============================================================================================

    private Counters SyncRandomRead(int threads, FileOptions options)
    {
        SafeFileHandle[] handles = OpenMany(DataFor(options), threads, FileAccess.Read, options | FileOptions.RandomAccess); // one handle per thread: a shared sync handle serializes
        try
        {
            long ops = OnThreads(threads, t =>
            {
                using var buffer = new AlignedBuffer(Small);
                Span<byte> span = buffer.GetSpan();
                ArraySegment<long> segment = Segment(_readOffsets, t, threads);
                long n = 0;
                for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
                {
                    long offset = segment[i];
                    RandomAccess.Read(handles[t], span, offset);
                    Verify(span, offset);
                    if ((++n & 7) == 0 && Expired)
                        return n;
                }
            });
            return new(ops, ops * Small);
        }
        finally
        {
            DisposeAll(handles);
        }
    }

    private Counters AsyncRandomRead(int depth, FileOptions options)
    {
        using SafeFileHandle handle = Open(DataFor(options), FileAccess.Read, options | FileOptions.Asynchronous | FileOptions.RandomAccess);
        long total = 0;
        Task.WaitAll(Enumerable.Range(0, depth).Select(Worker).ToArray());
        return new(total, total * Small);

        async Task Worker(int w)
        {
            await Task.Yield();
            using var buffer = new AlignedBuffer(Small);
            ArraySegment<long> segment = Segment(_readOffsets, w, depth);
            long n = 0;
            for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
            {
                long offset = segment[i];
                await RandomAccess.ReadAsync(handle, buffer.Memory, offset);
                Verify(buffer.GetSpan(), offset);
                if ((++n & 7) == 0 && Expired)
                    break;
            }

            Interlocked.Add(ref total, n);
        }
    }

    private unsafe Counters MmfRandomRead(int threads)
    {
        using var mmf = MemoryMappedFile.CreateFromFile(_dataCached, FileMode.Open, null, 0, MemoryMappedFileAccess.Read);
        using MemoryMappedViewAccessor view = mmf.CreateViewAccessor(0, 0, MemoryMappedFileAccess.Read);
        byte* pointer = null;
        view.SafeMemoryMappedViewHandle.AcquirePointer(ref pointer);
        nint baseAddress = (nint)(pointer + view.PointerOffset);
        try
        {
            long ops = OnThreads(threads, t =>
            {
                ArraySegment<long> segment = Segment(_readOffsets, t, threads);
                long n = 0;
                for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
                {
                    long offset = segment[i];
                    Verify(new ReadOnlySpan<byte>((byte*)baseAddress + offset, Small), offset); // the access is the read (page fault)
                    if ((++n & 7) == 0 && Expired)
                        return n;
                }
            });
            return new(ops, ops * Small);
        }
        finally
        {
            view.SafeMemoryMappedViewHandle.ReleasePointer();
        }
    }

    private Counters RingRandomRead(int threads, int depth)
    {
        using RingFile file = RingFile.Open(_dataUncached);
        long ops = OnThreads(threads, t =>
        {
            using var ring = new IoRing(depth, Small);
            ReadOnlySpan<long> segment = Segment(_readOffsets, t, threads);
            long n = 0;
            while (true)
            {
                foreach (Block block in ring.Read(file, segment))
                {
                    Verify(block.Data, block.Offset);
                    if ((++n & 63) == 0 && Expired)
                        return n;
                }
            }
        });
        return new(ops, ops * Small);
    }

    // =============================================================================================
    // Sequential 1 MiB reads
    // =============================================================================================

    private Counters FileStreamSeqRead()
    {
        using var stream = new FileStream(_dataCached, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 4096, FileOptions.SequentialScan);
        byte[] buffer = GC.AllocateUninitializedArray<byte>(Large, pinned: true);
        long position = 0;
        while (position < _seqReadBytes)
        {
            stream.ReadExactly(buffer);
            VerifyChunk(buffer, position);
            position += Large;
        }

        return new(position / Large, position);
    }

    private async Task<Counters> FileStreamSeqReadAsync()
    {
        await using var stream = new FileStream(_dataCached, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 4096, FileOptions.Asynchronous | FileOptions.SequentialScan);
        byte[] buffer = GC.AllocateUninitializedArray<byte>(Large, pinned: true);
        long position = 0;
        while (position < _seqReadBytes)
        {
            await stream.ReadExactlyAsync(buffer);
            VerifyChunk(buffer, position);
            position += Large;
        }

        return new(position / Large, position);
    }

    private Counters SyncSeqRead()
    {
        using SafeFileHandle handle = Open(_dataUncached, FileAccess.Read, NoBuffering | FileOptions.SequentialScan);
        using var buffer = new AlignedBuffer(Large);
        Span<byte> span = buffer.GetSpan();
        long position = 0;
        while (position < _seqReadBytes)
        {
            int n = RandomAccess.Read(handle, span, position);
            VerifyChunk(span[..n], position);
            position += n;
        }

        return new(position / Large, position);
    }

    private Counters AsyncSeqRead(int depth)
    {
        using SafeFileHandle handle = Open(_dataUncached, FileAccess.Read, FileOptions.Asynchronous | NoBuffering | FileOptions.SequentialScan);
        long chunks = _seqReadBytes / Large;
        Task.WaitAll(Enumerable.Range(0, depth).Select(Worker).ToArray());
        return new(chunks, chunks * Large);

        async Task Worker(int w)
        {
            await Task.Yield();
            using var buffer = new AlignedBuffer(Large);
            for (long c = w; c < chunks; c += depth)
            {
                long offset = c * Large;
                int n = await RandomAccess.ReadAsync(handle, buffer.Memory, offset);
                VerifyChunk(buffer.GetSpan()[..n], offset);
            }
        }
    }

    private unsafe Counters MmfSeqRead()
    {
        using var mmf = MemoryMappedFile.CreateFromFile(_dataCached, FileMode.Open, null, 0, MemoryMappedFileAccess.Read);
        using MemoryMappedViewAccessor view = mmf.CreateViewAccessor(0, _seqReadBytes, MemoryMappedFileAccess.Read);
        byte* pointer = null;
        view.SafeMemoryMappedViewHandle.AcquirePointer(ref pointer);
        try
        {
            byte* data = pointer + view.PointerOffset;
            for (long offset = 0; offset < _seqReadBytes; offset += Small)
                Verify(new ReadOnlySpan<byte>(data + offset, Small), offset);
        }
        finally
        {
            view.SafeMemoryMappedViewHandle.ReleasePointer();
        }

        return new(_seqReadBytes / Large, _seqReadBytes);
    }

    private Counters RingScan(int depth)
    {
        using RingFile file = RingFile.Open(_dataUncached);
        using var ring = new IoRing(depth, Large);
        long bytes = 0, ops = 0;
        foreach (Block chunk in ring.Scan(file, 0, _seqReadBytes))
        {
            VerifyChunk(chunk.Data, chunk.Offset);
            bytes += chunk.Data.Length;
            ops++;
        }

        return new(ops, bytes);
    }

    // =============================================================================================
    // Random 4K writes (every run ends with a durable flush, included in the time)
    // =============================================================================================

    private Counters SyncRandomWrite(int threads, FileOptions options)
    {
        SafeFileHandle[] handles = OpenMany(WriteFor(options), threads, FileAccess.Write, options | FileOptions.RandomAccess);
        try
        {
            long ops = OnThreads(threads, t =>
            {
                using var buffer = new AlignedBuffer(Small);
                Span<byte> span = buffer.GetSpan();
                ArraySegment<long> segment = Segment(_writeOffsets, t, threads);
                long n = 0;
                for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
                {
                    long offset = segment[i];
                    Produce(span, offset);
                    RandomAccess.Write(handles[t], span, offset);
                    if ((++n & 7) == 0 && Expired)
                        return n;
                }
            });
            FlushToDisk(handles[0]);
            return new(ops, ops * Small);
        }
        finally
        {
            DisposeAll(handles);
        }
    }

    private Counters AsyncRandomWrite(int depth)
    {
        using SafeFileHandle handle = Open(_writeUncached, FileAccess.Write, FileOptions.Asynchronous | NoBuffering | FileOptions.RandomAccess);
        long total = 0;
        Task.WaitAll(Enumerable.Range(0, depth).Select(Worker).ToArray());
        FlushToDisk(handle);
        return new(total, total * Small);

        async Task Worker(int w)
        {
            await Task.Yield();
            using var buffer = new AlignedBuffer(Small);
            ArraySegment<long> segment = Segment(_writeOffsets, w, depth);
            long n = 0;
            for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
            {
                long offset = segment[i];
                Produce(buffer.GetSpan(), offset);
                await RandomAccess.WriteAsync(handle, buffer.Memory, offset);
                if ((++n & 7) == 0 && Expired)
                    break;
            }

            Interlocked.Add(ref total, n);
        }
    }

    private unsafe Counters MmfRandomWrite(int threads)
    {
        using var stream = new FileStream(_writeCached, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite);
        using var mmf = MemoryMappedFile.CreateFromFile(stream, null, 0, MemoryMappedFileAccess.ReadWrite, HandleInheritability.None, leaveOpen: true);
        using MemoryMappedViewAccessor view = mmf.CreateViewAccessor(0, 0, MemoryMappedFileAccess.ReadWrite);
        byte* pointer = null;
        view.SafeMemoryMappedViewHandle.AcquirePointer(ref pointer);
        nint baseAddress = (nint)(pointer + view.PointerOffset);
        try
        {
            long ops = OnThreads(threads, t =>
            {
                ArraySegment<long> segment = Segment(_writeOffsets, t, threads);
                long n = 0;
                for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
                {
                    long offset = segment[i];
                    Produce(new Span<byte>((byte*)baseAddress + offset, Small), offset);
                    if ((++n & 7) == 0 && Expired)
                        return n;
                }
            });
            view.Flush();
            stream.Flush(flushToDisk: true);
            return new(ops, ops * Small);
        }
        finally
        {
            view.SafeMemoryMappedViewHandle.ReleasePointer();
        }
    }

    private Counters RingRandomWrite(int threads, int depth)
    {
        using RingFile file = RingFile.Open(_writeUncached, FileMode.Open, FileAccess.Write, FileShare.ReadWrite);
        long ops = OnThreads(threads, t =>
        {
            using var ring = new IoRing(depth, Small);
            ArraySegment<long> segment = Segment(_writeOffsets, t, threads);
            long n = 0;
            for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
            {
                long offset = segment[i];
                Produce(ring.BeginWrite()[..Small], offset);
                ring.CommitWrite(file, offset, Small);
                if ((++n & 63) == 0 && Expired)
                {
                    ring.Drain();
                    return n;
                }
            }
        });
        FlushToDisk(file.Handle);
        return new(ops, ops * Small);
    }

    // =============================================================================================
    // Sequential 1 MiB writes
    // =============================================================================================

    private Counters FileStreamSeqWrite()
    {
        using var stream = new FileStream(_writeCached, FileMode.Open, FileAccess.Write, FileShare.ReadWrite, 4096, FileOptions.None);
        byte[] buffer = GC.AllocateUninitializedArray<byte>(Large, pinned: true);
        for (long position = 0; position < _seqWriteBytes; position += Large)
        {
            Produce(buffer, position);
            stream.Write(buffer);
        }

        stream.Flush(flushToDisk: true);
        return new(_seqWriteBytes / Large, _seqWriteBytes);
    }

    private Counters SyncSeqWrite()
    {
        using SafeFileHandle handle = Open(_writeUncached, FileAccess.Write, NoBuffering | FileOptions.SequentialScan);
        using var buffer = new AlignedBuffer(Large);
        Span<byte> span = buffer.GetSpan();
        for (long position = 0; position < _seqWriteBytes; position += Large)
        {
            Produce(span, position);
            RandomAccess.Write(handle, span, position);
        }

        FlushToDisk(handle);
        return new(_seqWriteBytes / Large, _seqWriteBytes);
    }

    private Counters AsyncSeqWrite(int depth)
    {
        using SafeFileHandle handle = Open(_writeUncached, FileAccess.Write, FileOptions.Asynchronous | NoBuffering | FileOptions.SequentialScan);
        long chunks = _seqWriteBytes / Large;
        Task.WaitAll(Enumerable.Range(0, depth).Select(Worker).ToArray());
        FlushToDisk(handle);
        return new(chunks, chunks * Large);

        async Task Worker(int w)
        {
            await Task.Yield();
            using var buffer = new AlignedBuffer(Large);
            for (long c = w; c < chunks; c += depth)
            {
                long offset = c * Large;
                Produce(buffer.GetSpan(), offset);
                await RandomAccess.WriteAsync(handle, buffer.Memory, offset);
            }
        }
    }

    private unsafe Counters MmfSeqWrite()
    {
        using var stream = new FileStream(_writeCached, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite);
        using var mmf = MemoryMappedFile.CreateFromFile(stream, null, 0, MemoryMappedFileAccess.ReadWrite, HandleInheritability.None, leaveOpen: true);
        using MemoryMappedViewAccessor view = mmf.CreateViewAccessor(0, _seqWriteBytes, MemoryMappedFileAccess.ReadWrite);
        byte* pointer = null;
        view.SafeMemoryMappedViewHandle.AcquirePointer(ref pointer);
        try
        {
            byte* data = pointer + view.PointerOffset;
            for (long position = 0; position < _seqWriteBytes; position += Large)
                Produce(new Span<byte>(data + position, Large), position);
            view.Flush();
            stream.Flush(flushToDisk: true);
        }
        finally
        {
            view.SafeMemoryMappedViewHandle.ReleasePointer();
        }

        return new(_seqWriteBytes / Large, _seqWriteBytes);
    }

    private Counters RingSeqWrite(int depth)
    {
        using RingFile file = RingFile.Open(_writeUncached, FileMode.Open, FileAccess.Write, FileShare.ReadWrite);
        using var ring = new IoRing(depth, Large);
        RingWriter writer = ring.CreateWriter(file);
        for (long position = 0; position < _seqWriteBytes; position += Large)
        {
            Produce(writer.GetSpan(Large)[..Large], position);
            writer.Advance(Large);
        }

        writer.Complete(flushToDisk: true);
        return new(_seqWriteBytes / Large, _seqWriteBytes);
    }

    // One ring per thread, each streaming its own contiguous part of the range.
    private Counters RingSeqWriteSplit(int threads, int depth)
    {
        using RingFile file = RingFile.Open(_writeUncached, FileMode.Open, FileAccess.Write, FileShare.ReadWrite);
        long share = _seqWriteBytes / threads / Large * Large;
        OnThreads(threads, t =>
        {
            using var ring = new IoRing(depth, Large);
            long start = t * share;
            RingWriter writer = ring.CreateWriter(file, start);
            for (long position = start; position < start + share; position += Large)
            {
                Produce(writer.GetSpan(Large)[..Large], position);
                writer.Advance(Large);
            }

            writer.Complete();
            return 0;
        });
        FlushToDisk(file.Handle);
        return new(share * threads / Large, share * threads);
    }
}

/// <summary>4 KiB-aligned native buffer usable as Span and as Memory (for the async baselines).</summary>
internal sealed unsafe class AlignedBuffer : MemoryManager<byte>
{
    private readonly byte* _pointer;
    private readonly int _length;
    private bool _freed;

    public AlignedBuffer(int length)
    {
        _pointer = (byte*)NativeMemory.AlignedAlloc((nuint)length, 4096);
        _length = length;
        NativeMemory.Clear(_pointer, (nuint)length);
    }

    public override Span<byte> GetSpan() => new(_pointer, _length);

    public override MemoryHandle Pin(int elementIndex = 0) => new(_pointer + elementIndex);

    public override void Unpin()
    {
    }

    protected override void Dispose(bool disposing)
    {
        if (!_freed)
        {
            _freed = true;
            NativeMemory.AlignedFree(_pointer);
        }
    }
}
