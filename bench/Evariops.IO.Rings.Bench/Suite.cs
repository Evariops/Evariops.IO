using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using System.IO.MemoryMappedFiles;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Evariops.IO.Rings.Interop;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

internal readonly record struct Counters(long Ops, long Bytes);

internal sealed record Case(string Group, string Api, string Shape, bool IsRing, Func<Counters> Run);

internal sealed record Row(Case Case, Sample Sample, double P50Us, double P99Us);

/// <summary>
/// Evariops.IO.Rings vs every file API shipped with .NET: cold cache, every read verified, writes made durable (flush
/// included in the time), CPU per operation from exact cycle counts plus DPC/ISR time. Medians of N runs.
/// </summary>
internal sealed partial class Suite
{
    private const FileOptions NoBuffering = (FileOptions)0x20000000; // honored by .NET, not publicly named
    private const int Small = 4096;
    private const int Large = 1 << 20;
    private const string RandomRead = "Random read 4 KiB";
    private const string SeqRead = "Sequential read 1 MiB";
    private const string RandomWrite = "Random write 4 KiB (+ durable flush)";
    private const string SeqWrite = "Sequential rewrite 1 MiB (+ durable flush)";
    private const string Create = "New file, 1 MiB writes (+ durable flush)";
    private const string Wal = "WAL: 4 KiB commits, each durable before the next";

    // Cached and uncached methods never share a file: once NTFS has a cache section for a file,
    // uncached I/O on it must stay coherent with the cache and collapses (measured: ~390K -> ~8K IOPS),
    // and the section outlives the handles and the purge. Each family gets its own pristine file.
    private readonly string _dataCached;
    private readonly string _dataUncached;
    private readonly string _writeCached;
    private readonly string _writeUncached;
    private readonly string _walCached;
    private readonly string _walUncached;
    private readonly string _createCached;
    private readonly string _createUncached;
    private readonly long _dataSize;
    private readonly long _writeSize;
    private readonly long _seqReadBytes;
    private readonly long _seqWriteBytes;
    private readonly long _createBytes = 4L << 30;
    private readonly long _walSize = 1L << 30;
    private readonly double _readSeconds;
    private readonly double _writeSeconds;
    private readonly int _reps;
    private readonly string? _filter;
    private readonly AlignedBuffer _template = new(Large);
    private long[] _readOffsets = [];
    private long[] _writeOffsets = [];
    private long _deadline;
    private Histogram _latency = new();
    private bool _canSetValidLength;

    public Suite(string dir, double readSeconds, double writeSeconds, int reps, string? filter, int dataGiB, int seqReadGiB, int seqWriteGiB)
    {
        Directory.CreateDirectory(dir);
        _dataCached = Path.Combine(dir, "data-cached.bin");
        _dataUncached = Path.Combine(dir, "data-uncached.bin");
        _writeCached = Path.Combine(dir, "write-cached.bin");
        _writeUncached = Path.Combine(dir, "write-uncached.bin");
        _walCached = Path.Combine(dir, "wal-cached.bin");
        _walUncached = Path.Combine(dir, "wal-uncached.bin");
        _createCached = Path.Combine(dir, "create-cached.bin");
        _createUncached = Path.Combine(dir, "create-uncached.bin");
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

    private IEnumerable<string> Files => [_dataCached, _dataUncached, _writeCached, _writeUncached, _walCached, _walUncached];

    private IEnumerable<Case> Cases()
    {
        // ---- random 4K reads
        yield return new(RandomRead, "RandomAccess.Read", "sync · 1 thread", false, () => SyncRandomRead(1, FileOptions.None));
        yield return new(RandomRead, "RandomAccess.Read", "sync · 32 threads", false, () => SyncRandomRead(32, FileOptions.None));
        yield return new(RandomRead, "RandomAccess.Read +NoBuffering", "sync · 32 threads", false, () => SyncRandomRead(32, NoBuffering));
        yield return new(RandomRead, "RandomAccess.ReadAsync", "async · QD128", false, () => AsyncRandomRead(128, FileOptions.None));
        yield return new(RandomRead, "RandomAccess.ReadAsync +NoBuffering", "async · QD128", false, () => AsyncRandomRead(128, NoBuffering));
        yield return new(RandomRead, "RandomAccess.ReadAsync +NoBuffering", "async · QD512", false, () => AsyncRandomRead(512, NoBuffering));
        yield return new(RandomRead, "FileStream", "sync · 32 streams", false, () => FileStreamRandomRead(32));
        yield return new(RandomRead, "FileStream (useAsync)", "async · 128 streams", false, () => FileStreamRandomReadAsync(128));
        yield return new(RandomRead, "MemoryMappedFile", "1 thread", false, () => MmfRandomRead(1));
        yield return new(RandomRead, "MemoryMappedFile", "32 threads", false, () => MmfRandomRead(32));
        yield return new(RandomRead, "Evariops.IO.Rings", "1 ring · QD128", true, () => RingRandomRead(1, 128));
        yield return new(RandomRead, "Evariops.IO.Rings", "16 rings · QD32", true, () => RingRandomRead(16, 32));
        yield return new(RandomRead, "Evariops.IO.Rings", "32 rings · QD16", true, () => RingRandomRead(32, 16));
        yield return new(RandomRead, "Evariops.IO.Rings", $"512 callers · {FromPool}", true, () => PoolRandomRead(512));

        // ---- sequential 1 MiB reads
        yield return new(SeqRead, "FileStream", "sync · 1 thread", false, () => FileStreamSeqRead());
        yield return new(SeqRead, "FileStream (useAsync)", "async · 1 thread", false, () => Harness.WaitFor(FileStreamSeqReadAsync()));
        yield return new(SeqRead, "RandomAccess.Read +NoBuffering", "sync · 1 thread", false, () => SyncSeqRead());
        yield return new(SeqRead, "RandomAccess.ReadAsync +NoBuffering", "async · QD8", false, () => AsyncSeqRead(8));
        yield return new(SeqRead, "MemoryMappedFile", "1 thread", false, () => MmfSeqRead());
        yield return new(SeqRead, "Evariops.IO.Rings ScanAsync", "1 ring · QD8", true, () => RingScan(8));
        yield return new(SeqRead, "Evariops.IO.Rings ScanAsync", FromPool, true, () => PoolScan());
        yield return new(SeqRead, "Evariops.IO.Rings RingStream", $"ReadAsync 1 MiB · {FromPool}", true, () => PoolStreamRead());

        // ---- random 4K writes
        yield return new(RandomWrite, "RandomAccess.Write", "sync · 32 threads", false, () => SyncRandomWrite(32, FileOptions.None));
        yield return new(RandomWrite, "RandomAccess.Write +NoBuffering", "sync · 32 threads", false, () => SyncRandomWrite(32, NoBuffering));
        yield return new(RandomWrite, "RandomAccess.WriteAsync +NoBuffering", "async · QD128", false, () => AsyncRandomWrite(128));
        yield return new(RandomWrite, "FileStream", "sync · 32 streams", false, () => FileStreamRandomWrite(32));
        yield return new(RandomWrite, "MemoryMappedFile", "32 threads", false, () => MmfRandomWrite(32));
        yield return new(RandomWrite, "Evariops.IO.Rings", "1 ring · QD128", true, () => RingRandomWrite(1, 128));
        yield return new(RandomWrite, "Evariops.IO.Rings", "8 rings · QD4", true, () => RingRandomWrite(8, 4));
        yield return new(RandomWrite, "Evariops.IO.Rings", "32 rings · QD16", true, () => RingRandomWrite(32, 16));
        yield return new(RandomWrite, "Evariops.IO.Rings", $"512 callers · {FromPool}", true, () => PoolRandomWrite(512));

        // ---- sequential 1 MiB rewrites
        yield return new(SeqWrite, "FileStream", "sync · 1 thread", false, () => FileStreamSeqWrite());
        yield return new(SeqWrite, "RandomAccess.Write +NoBuffering", "sync · 1 thread", false, () => SyncSeqWrite());
        yield return new(SeqWrite, "RandomAccess.WriteAsync +NoBuffering", "async · QD8", false, () => AsyncSeqWrite(8));
        yield return new(SeqWrite, "MemoryMappedFile", "1 thread", false, () => MmfSeqWrite());
        yield return new(SeqWrite, "Evariops.IO.Rings RingWriter", "1 ring · 8 x 1 MiB", true, () => RingSeqWrite(1));
        yield return new(SeqWrite, "Evariops.IO.Rings RingWriter", "2 rings · 16 x 1 MiB", true, () => RingSeqWrite(2));
        yield return new(SeqWrite, "Evariops.IO.Rings RingWriter", "4 rings · 32 x 1 MiB", true, () => RingSeqWrite(4));
        yield return new(SeqWrite, "Evariops.IO.Rings RingWriter", FromPool, true, () => PoolSeqWrite(_writeUncached, FileMode.Open, _seqWriteBytes, stream: false));
        yield return new(SeqWrite, "Evariops.IO.Rings RingStream", $"WriteAsync 1 MiB · {FromPool}", true, () => PoolSeqWrite(_writeUncached, FileMode.Open, _seqWriteBytes, stream: true));

        // ---- creating a new file (writes that extend the file)
        yield return new(Create, "FileStream", "sync · 1 thread", false, () => CreateFileStream());
        yield return new(Create, "RandomAccess.WriteAsync +NoBuffering", "async · QD8", false, () => CreateAsyncNoBuffering(8));
        yield return new(Create, "Evariops.IO.Rings RingWriter", "1 ring", true, () => CreateRing(1, preallocate: false, validLength: false));
        yield return new(Create, "Evariops.IO.Rings RingWriter", "8 rings", true, () => CreateRing(8, preallocate: false, validLength: false));
        yield return new(Create, "Evariops.IO.Rings RingWriter", "1 ring · Preallocate", true, () => CreateRing(1, preallocate: true, validLength: false));
        yield return new(Create, "Evariops.IO.Rings RingWriter", FromPool, true, () => PoolSeqWrite(_createUncached, FileMode.CreateNew, _createBytes, stream: false));
        if (_canSetValidLength)
            yield return new(Create, "Evariops.IO.Rings RingWriter", "1 ring · TrySetValidLength", true, () => CreateRing(1, preallocate: false, validLength: true));

        // ---- write-ahead log: every commit durable before the next one
        yield return new(Wal, "FileStream", "Write + Flush(true) · 1 writer", false, () => WalFileStream());
        yield return new(Wal, "RandomAccess.Write", "WriteThrough · 1 writer", false, () => WalSync(1, FileOptions.WriteThrough, flush: false));
        yield return new(Wal, "RandomAccess.Write +NoBuffering", "+ FlushFileBuffers · 1 writer", false, () => WalSync(1, NoBuffering, flush: true));
        yield return new(Wal, "RandomAccess.Write +NoBuffering", "WriteThrough · 1 writer", false, () => WalSync(1, NoBuffering | FileOptions.WriteThrough, flush: false));
        yield return new(Wal, "RandomAccess.Write +NoBuffering", "WriteThrough · 16 writers", false, () => WalSync(16, NoBuffering | FileOptions.WriteThrough, flush: false));
        yield return new(Wal, "Evariops.IO.Rings", "WriteAsync(writeThrough) · 1 writer", true, () => WalRing(1, 1, flush: false));
        yield return new(Wal, "Evariops.IO.Rings", "WriteAsync + FlushAsync · 1 writer", true, () => WalRing(1, 1, flush: true));
        yield return new(Wal, "Evariops.IO.Rings", "WriteAsync(writeThrough) · 16 writers, 1 ring", true, () => WalRing(16, 1, flush: false));
        yield return new(Wal, "Evariops.IO.Rings", "WriteAsync(writeThrough) · 16 writers, 16 rings", true, () => WalRing(16, 16, flush: false));
        yield return new(Wal, "Evariops.IO.Rings", "WriteAsync(writeThrough) · 16 writers, 8 rings", true, () => WalRing(16, 8, flush: false));
        yield return new(Wal, "Evariops.IO.Rings", "WriteAsync(writeThrough) · 16 writers, 16 rings, spin 100 µs", true, () => WalRing(16, 16, flush: false, spinMicroseconds: 100));
        yield return new(Wal, "Evariops.IO.Rings", "WriteAsync(writeThrough) · 1 writer, spin 100 µs", true, () => WalRing(1, 1, flush: false, spinMicroseconds: 100));
        yield return new(Wal, "Evariops.IO.Rings", $"WriteAsync(writeThrough) · 1 writer · {FromPool}", true, () => PoolWal(1));
        yield return new(Wal, "Evariops.IO.Rings", $"WriteAsync(writeThrough) · 16 writers · {FromPool}", true, () => PoolWal(16));
    }

    // =============================================================================================
    // Harness
    // =============================================================================================

    public void Run()
    {
        Dictionary<string, string> environment = Fingerprint.Collect(_dataUncached);
        Console.WriteLine($"Evariops.IO.Rings bench | {environment["cpu"]} | {Environment.ProcessorCount} logical CPUs | Windows {Environment.OSVersion.Version} | .NET {Environment.Version}");
        Console.WriteLine($"IoRing {RingPool.Capabilities} | files in {Path.GetDirectoryName(_dataCached)}: data {_dataSize >> 30} GiB, write target {_writeSize >> 30} GiB (one copy for cached APIs, one for uncached)");
        Console.WriteLine($"random: {_readSeconds}s reads / {_writeSeconds}s writes per run | sequential: {_seqReadBytes >> 30} GiB read / {_seqWriteBytes >> 30} GiB write | median of {_reps}");
        Console.WriteLine("cold cache before every run, every block read is verified, writes include a durable flush\n");

        TestData.Ensure(_dataCached, _dataSize);
        TestData.Ensure(_dataUncached, _dataSize);
        TestData.Ensure(_writeCached, _writeSize);
        TestData.Ensure(_writeUncached, _writeSize);
        TestData.Ensure(_walCached, _walSize);
        TestData.Ensure(_walUncached, _walSize);
        _canSetValidLength = ProbeValidLength();
        int count = (int)Math.Min(_dataSize / Small, 8 << 20);
        _readOffsets = TestData.RandomBlockOffsets(_dataSize, count, seed: 1);
        _writeOffsets = TestData.RandomBlockOffsets(_writeSize, (int)Math.Min(_writeSize / Small, 8 << 20), seed: 2);

        double idle = Cpu.IdleCores(TimeSpan.FromSeconds(1));
        var busy = Cpu.BusyProcesses(TimeSpan.FromSeconds(1));
        Console.WriteLine($"noise gate: idle machine load {idle:F2} cores{(idle > 0.5 ? "  ** NOISY **" : "")} {string.Join(", ", busy.Select(b => $"{b.Name} {b.Cores:F1}"))}\n");

        var rows = new List<Row>();
        foreach (IGrouping<string, Case> group in Cases().Where(Selected).GroupBy(c => c.Group))
        {
            Console.WriteLine($"== {group.Key}");
            foreach (Case c in group)
            {
                Row row = Enumerable.Range(0, _reps).Select(_ => RunOnce(c)).OrderBy(r => r.Sample.Bytes / r.Sample.Seconds).ElementAt(_reps / 2);
                rows.Add(row);
                string latency = row.P50Us > 0 ? $"  p50/p99 {row.P50Us:F0}/{row.P99Us:F0} µs" : "";
                Console.WriteLine($"[{DateTime.Now:HH:mm:ss}]  {c.Api,-38} {c.Shape,-40} {Throughput(row),16} {row.Sample.ProcessUsPerOp,8:F2} +{row.Sample.DpcUsPerOp,6:F2} µs/op{latency}");
            }

            Console.WriteLine();
        }

        string stamp = $"{DateTime.Now:yyyyMMdd-HHmm}-{Fingerprint.RuntimeLabel}";
        string report = Markdown(rows, environment, idle, busy);
        Console.WriteLine(report);
        string dir = Quick.ResultsDir();
        File.WriteAllText(Path.Combine(dir, $"{stamp}.md"), report);
        File.WriteAllText(Path.Combine(dir, $"{stamp}.json"), JsonSerializer.Serialize(new
        {
            Date = DateTime.Now,
            Reps = _reps,
            IdleCores = idle,
            BusyProcesses = busy.Select(b => new { b.Name, b.Cores }),
            Environment = environment,
            Rows = rows.Select(r => new { r.Case.Group, r.Case.Api, r.Case.Shape, r.Case.IsRing, r.Sample, r.P50Us, r.P99Us }),
        }, new JsonSerializerOptions { WriteIndented = true }));
        Console.WriteLine($"saved {Path.Combine(dir, stamp)}.md / .json");
    }

    private bool Selected(Case c) =>
        _filter is null || $"{c.Group} {c.Api} {c.Shape}".Contains(_filter, StringComparison.OrdinalIgnoreCase);

    private Row RunOnce(Case c)
    {
        foreach (string file in Files)
            TestData.PurgeCache(file);
        foreach (string file in new[] { _createCached, _createUncached })
            File.Delete(file);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        double idle = Cpu.IdleCores(TimeSpan.FromMilliseconds(250));
        _latency = new Histogram();
        bool writes = c.Group == RandomWrite || c.Group == Wal;
        Sample sample = Meter.Measure(() =>
        {
            _deadline = Stopwatch.GetTimestamp() + (long)(Stopwatch.Frequency * (writes ? _writeSeconds : _readSeconds));
            Counters counters = c.Run();
            return (counters.Ops, counters.Bytes);
        }, idle);
        return _latency.Count > 0
            ? new Row(c, sample, _latency.PercentileMicroseconds(50), _latency.PercentileMicroseconds(99))
            : new Row(c, sample, 0, 0);
    }

    private static bool CountsOps(string group) => group == RandomRead || group == RandomWrite || group == Wal;

    private static string Throughput(Row r) =>
        CountsOps(r.Case.Group) ? $"{r.Sample.Iops:N0} {(r.Case.Group == Wal ? "commits/s" : "IOPS")}" : $"{r.Sample.GBps:F2} GB/s";

    private static double Score(Row r) => r.Sample.Bytes / r.Sample.Seconds;

    private string Markdown(List<Row> rows, Dictionary<string, string> environment, double idle, List<(string Name, double Cores)> busy)
    {
        var sb = new StringBuilder();
        sb.AppendLine($"# Evariops.IO.Rings vs .NET file APIs — {DateTime.Now:yyyy-MM-dd HH:mm} — {Fingerprint.RuntimeDescription}");
        sb.AppendLine();
        sb.AppendLine($"- {environment["cpu"]}, {environment["physicalCores"]} cores / {environment["logicalCpus"]} threads, Windows {environment["os"]}, .NET {environment["dotnet"]}, power scheme: {environment["powerScheme"]}");
        sb.AppendLine($"- Volume `{Path.GetPathRoot(_dataCached)}` ({environment.GetValueOrDefault("fileSystem")}), BitLocker {environment.GetValueOrDefault("bitlocker")}, HVCI {environment["hvci"]}, BypassIO: {environment.GetValueOrDefault("bypassIo")}, data file extents: {environment.GetValueOrDefault("extents")}");
        sb.AppendLine($"- IoRing {environment["ioring"]}");
        sb.AppendLine($"- Cold cache for every run, every block read verified, writes include a durable flush. Median of {_reps}. Cached and uncached APIs use separate files.");
        sb.AppendLine($"- Idle machine load before the campaign: {idle:F2} cores ({string.Join(", ", busy.Select(b => $"{b.Name} {b.Cores:F1}"))}).");
        sb.AppendLine("- CPU per operation: `proc` = benchmark process (exact cycle count, kernel time on its behalf included), `DPC` = deferred procedure calls and interrupts of all cores (completion work outside any thread).");
        foreach (IGrouping<string, Row> group in rows.GroupBy(r => r.Case.Group))
        {
            bool ops = CountsOps(group.Key);
            bool latency = group.Any(r => r.P50Us > 0);
            double bestNet = group.Where(r => !r.Case.IsRing).Select(Score).DefaultIfEmpty(double.NaN).Max();
            sb.AppendLine();
            sb.AppendLine($"## {group.Key}");
            sb.AppendLine();
            string unit = !ops ? "GB/s" : group.Key == Wal ? "commits/s" : "IOPS";
            sb.AppendLine($"| API | Shape | {unit} | vs best .NET | proc µs/op | DPC µs/op | total µs/op | proc cores |{(latency ? " p50 / p99 µs |" : "")}");
            sb.AppendLine($"|---|---|---:|---:|---:|---:|---:|---:|{(latency ? "---:|" : "")}");
            foreach (Row r in group.OrderByDescending(Score))
            {
                string api = r.Case.IsRing ? $"**{r.Case.Api}**" : r.Case.Api;
                string value = ops ? r.Sample.Iops.ToString("N0", CultureInfo.InvariantCulture) : r.Sample.GBps.ToString("F2", CultureInfo.InvariantCulture);
                string ratio = double.IsNaN(bestNet) ? "" : $"{Score(r) / bestNet:F2}×";
                string lat = latency ? $" {r.P50Us:F0} / {r.P99Us:F0} |" : "";
                sb.AppendLine(FormattableString.Invariant($"| {api} | {r.Case.Shape} | {value} | {ratio} | {r.Sample.ProcessUsPerOp:F2} | {r.Sample.DpcUsPerOp:F2} | {r.Sample.TotalUsPerOp:F2} | {r.Sample.ProcessCores:F2} |{lat}"));
            }
        }

        return sb.ToString();
    }

    private bool ProbeValidLength()
    {
        string probe = _createUncached + ".probe";
        try
        {
            using RingFile file = RingFile.Open(probe, FileMode.Create, FileAccess.ReadWrite, FileShare.None);
            return file.TrySetValidLength(1 << 20);
        }
        catch
        {
            return false;
        }
        finally
        {
            File.Delete(probe);
        }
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
        if (BenchNative.FlushFileBuffers(handle) == 0)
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

    // One ring per core; on each ring, `depth` async readers. Code runs on the ring threads (pool.ForEachRing),
    // so every await resumes inline: the public API at its best.
    private Counters RingRandomRead(int rings, int depth)
    {
        RingPool pool = new(new RingPoolOptions { Rings = rings, Depth = depth, Buffers = depth, BufferSize = Small });
        RingFile file = RingFile.Open(_dataUncached, pool: pool);
        try
        {
            long total = 0;
            Harness.WaitFor(pool.ForEachRing(async ring =>
            {
                var readers = new Task<long>[depth];
                for (int w = 0; w < depth; w++)
                    readers[w] = Reader(ring * depth + w, rings * depth);
                long sum = 0;
                foreach (Task<long> reader in readers)
                    sum += await reader;
                Interlocked.Add(ref total, sum);
            }));
            return new(total, total * Small);
        }
        finally
        {
            file.Dispose();
            Harness.WaitFor(pool.DisposeAsync().AsTask());
        }

        async Task<long> Reader(int worker, int workers)
        {
            ArraySegment<long> segment = Segment(_readOffsets, worker, workers);
            long n = 0;
            for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
            {
                long offset = segment[i];
                using (IoLease lease = await file.ReadAsync(offset, Small))
                    Verify(lease.Span, offset);
                if ((++n & 15) == 0 && Expired)
                    return n;
            }
        }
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
        RingPool pool = new(new RingPoolOptions { Rings = 1, Depth = depth, Buffers = depth, BufferSize = Large });
        RingFile file = RingFile.Open(_dataUncached, pool: pool);
        try
        {
            return Harness.WaitFor(pool.Run(async () =>
            {
                long bytes = 0, ops = 0;
                await foreach (IoBlock chunk in file.ScanAsync(0, _seqReadBytes))
                {
                    VerifyChunk(chunk.Span, chunk.Offset);
                    bytes += chunk.Length;
                    ops++;
                }

                return new Counters(bytes / Large, bytes); // per MiB, whatever the chunk size the scan chose
            }));
        }
        finally
        {
            file.Dispose();
            Harness.WaitFor(pool.DisposeAsync().AsTask());
        }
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

    private Counters RingRandomWrite(int rings, int depth)
    {
        RingPool pool = new(new RingPoolOptions { Rings = rings, Depth = depth, Buffers = 0, BufferSize = Small });
        RingFile file = RingFile.Open(_writeUncached, FileMode.Open, FileAccess.Write, FileShare.ReadWrite, pool: pool);
        try
        {
            long total = 0;
            Harness.WaitFor(pool.ForEachRing(async ring =>
            {
                var writers = new Task<long>[depth];
                for (int w = 0; w < depth; w++)
                    writers[w] = Writer(ring * depth + w, rings * depth);
                long sum = 0;
                foreach (Task<long> writer in writers)
                    sum += await writer;
                Interlocked.Add(ref total, sum);
            }));
            Harness.WaitFor(file.FlushAsync().AsTask());
            return new(total, total * Small);
        }
        finally
        {
            file.Dispose();
            Harness.WaitFor(pool.DisposeAsync().AsTask());
        }

        async Task<long> Writer(int worker, int workers)
        {
            using RingMemory memory = RingMemory.Allocate(Small);
            ArraySegment<long> segment = Segment(_writeOffsets, worker, workers);
            long n = 0;
            for (int i = 0; ; i = i + 1 == segment.Count ? 0 : i + 1)
            {
                long offset = segment[i];
                Produce(memory.GetSpan(), offset);
                await file.WriteAsync(offset, memory.Memory);
                if ((++n & 15) == 0 && Expired)
                    return n;
            }
        }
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

    // One writer; with parallelism 2 its buffers are submitted alternately by two rings, which spreads the
    // kernel cost of a write (BitLocker encrypts on the submitting thread) over two cores.
    private Counters RingSeqWrite(int parallelism) => RingWriterRun(_writeUncached, FileMode.Open, parallelism, _seqWriteBytes, null);

    private Counters RingWriterRun(string path, FileMode mode, int parallelism, long bytes, Action<RingFile>? prepare)
    {
        RingPool pool = new(new RingPoolOptions { Rings = parallelism, Depth = 16, Buffers = 0, BufferSize = Large });
        RingFile file = RingFile.Open(path, mode, FileAccess.ReadWrite, FileShare.ReadWrite, pool: pool);
        try
        {
            prepare?.Invoke(file);
            return Harness.WaitFor(pool.Run(async () =>
            {
                RingWriter writer = file.CreateWriter(0, parallelism, bufferCount: 8 * parallelism, bufferSize: Large);
                for (long position = 0; position < bytes; position += Large)
                {
                    await writer.FlushAsync();
                    Produce(writer.GetSpan(Large)[..Large], position);
                    writer.Advance(Large);
                }

                await writer.CompleteAsync(flushToDisk: true);
                await writer.DisposeAsync();
                return new Counters(bytes / Large, bytes);
            }));
        }
        finally
        {
            file.Dispose();
            Harness.WaitFor(pool.DisposeAsync().AsTask());
        }
    }

    // =============================================================================================
    // New file: every write extends it (valid data length moves), which the file system serializes
    // =============================================================================================

    private Counters CreateFileStream()
    {
        using var stream = new FileStream(_createCached, FileMode.CreateNew, FileAccess.Write, FileShare.None, 4096, FileOptions.None);
        byte[] buffer = GC.AllocateUninitializedArray<byte>(Large, pinned: true);
        for (long position = 0; position < _createBytes; position += Large)
        {
            Produce(buffer, position);
            stream.Write(buffer);
        }

        stream.Flush(flushToDisk: true);
        return new(_createBytes / Large, _createBytes);
    }

    private Counters CreateAsyncNoBuffering(int depth)
    {
        using SafeFileHandle handle = File.OpenHandle(_createUncached, FileMode.CreateNew, FileAccess.Write, FileShare.None, FileOptions.Asynchronous | NoBuffering);
        long chunks = _createBytes / Large;
        long next = -1;
        Task.WaitAll(Enumerable.Range(0, depth).Select(_ => Worker()).ToArray());
        FlushToDisk(handle);
        return new(chunks, _createBytes);

        async Task Worker()
        {
            await Task.Yield();
            using var buffer = new AlignedBuffer(Large);
            for (long c = Interlocked.Increment(ref next); c < chunks; c = Interlocked.Increment(ref next))
            {
                Produce(buffer.GetSpan(), c * Large);
                await RandomAccess.WriteAsync(handle, buffer.Memory, c * Large);
            }
        }
    }

    private Counters CreateRing(int rings, bool preallocate, bool validLength) =>
        RingWriterRun(_createUncached, FileMode.CreateNew, rings, _createBytes, file =>
        {
            if (preallocate)
                file.Preallocate(_createBytes);
            if (validLength && !file.TrySetValidLength(_createBytes))
                throw new InvalidOperationException("SetFileValidData is not permitted");
        });

    // =============================================================================================
    // WAL: 4 KiB records appended in a ring buffer of the file, each one durable before the next
    // =============================================================================================

    private Counters WalFileStream()
    {
        using var stream = new FileStream(_walCached, FileMode.Open, FileAccess.Write, FileShare.ReadWrite, 4096, FileOptions.None);
        byte[] record = GC.AllocateUninitializedArray<byte>(Small, pinned: true);
        long n = 0;
        for (long position = 0; !Expired; position = (position + Small) % _walSize)
        {
            Produce(record, position);
            long t0 = Stopwatch.GetTimestamp();
            stream.Position = position;
            stream.Write(record);
            stream.Flush(flushToDisk: true);
            _latency.Record(Stopwatch.GetTimestamp() - t0);
            n++;
        }

        return new(n, n * Small);
    }

    private Counters WalSync(int writers, FileOptions options, bool flush)
    {
        string path = options.HasFlag(NoBuffering) ? _walUncached : _walCached;
        SafeFileHandle[] handles = OpenMany(path, writers, FileAccess.Write, options);
        Histogram[] histograms = Enumerable.Range(0, writers).Select(_ => new Histogram()).ToArray();
        try
        {
            long region = _walSize / writers / Small * Small;
            long n = OnThreads(writers, t =>
            {
                using var buffer = new AlignedBuffer(Small);
                Span<byte> record = buffer.GetSpan();
                long count = 0;
                for (long position = t * region; !Expired; position = t * region + (position - t * region + Small) % region)
                {
                    Produce(record, position);
                    long t0 = Stopwatch.GetTimestamp();
                    RandomAccess.Write(handles[t], record, position);
                    if (flush)
                        FlushToDisk(handles[t]);
                    histograms[t].Record(Stopwatch.GetTimestamp() - t0);
                    count++;
                }

                return count;
            });
            foreach (Histogram h in histograms)
                _latency.Merge(h);
            return new(n, n * Small);
        }
        finally
        {
            DisposeAll(handles);
        }
    }

    private Counters WalRing(int writers, int rings, bool flush, double spinMicroseconds = 0)
    {
        int perRing = writers / rings;
        RingPool pool = new(new RingPoolOptions { Rings = rings, Depth = Math.Max(4, perRing * 2), Buffers = 0, BufferSize = Small, SpinBeforeSleep = TimeSpan.FromMicroseconds(spinMicroseconds) });
        RingFile file = RingFile.Open(_walUncached, FileMode.Open, FileAccess.Write, FileShare.ReadWrite, pool: pool);
        Histogram[] histograms = Enumerable.Range(0, rings).Select(_ => new Histogram()).ToArray(); // one per ring thread
        try
        {
            long region = _walSize / writers / Small * Small;
            long total = 0;
            Harness.WaitFor(pool.ForEachRing(async ring =>
            {
                var tasks = new Task<long>[perRing];
                for (int w = 0; w < perRing; w++)
                    tasks[w] = Writer(ring * perRing + w, histograms[ring]);
                long sum = 0;
                foreach (Task<long> t in tasks)
                    sum += await t;
                Interlocked.Add(ref total, sum);
            }));
            foreach (Histogram h in histograms)
                _latency.Merge(h);
            return new(total, total * Small);

            async Task<long> Writer(int w, Histogram histogram)
            {
                using RingMemory memory = RingMemory.Allocate(Small);
                long count = 0;
                for (long position = w * region; !Expired; position = w * region + (position - w * region + Small) % region)
                {
                    Produce(memory.GetSpan(), position);
                    long t0 = Stopwatch.GetTimestamp();
                    await file.WriteAsync(position, memory.Memory, writeThrough: !flush);
                    if (flush)
                        await file.FlushAsync();
                    histogram.Record(Stopwatch.GetTimestamp() - t0);
                    count++;
                }

                return count;
            }
        }
        finally
        {
            file.Dispose();
            Harness.WaitFor(pool.DisposeAsync().AsTask());
        }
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
