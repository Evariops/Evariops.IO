using System.Diagnostics;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

// The shapes of the first consumer, Cadastre (an object store's metadata layer), measured in its own application and
// rebuilt here so that the library's side can reproduce them ("w." cases). The application is not reproduced: only how it
// uses the library.
internal static partial class Quick
{
    private static IEnumerable<QuickCase> WitnessCases()
    {
        // The journal: every writer of the process appends to one log; group commit, writes through in flight, the durable
        // prefix acknowledged (Cadastre's RingLogDisk)
        Way[] journal = [Way.Tuned, Way.Ring, Way.ThreadPool];
        // Single 4 KiB reads at random in many files kept open (Cadastre's block reads of its strata), with or without
        // some work after each read (10 µs of CPU and a small allocation), on a number of rings
        foreach (int files in new[] { 256, 2048 })
            foreach (int callers in new[] { 128, 1024 })
                foreach (int work in new[] { 0, 10 })
                {
                    string head = $"w.files.n{files}.c{callers}.w{work}";
                    string what = $"4 KiB reads at random in {files} open files, {callers} callers, {work} µs of work after each";
                    yield return new($"{head}.tuned", $"{what} · .NET tuned, a handle per file", () => ManyFiles(Way.Tuned, files, callers, work, rings: 0));
                    foreach (int rings in new[] { 0, 16, 8, 4 })
                        yield return new($"{head}.r{rings}.ring", $"{what}, {(rings == 0 ? "default rings" : $"{rings} rings")} · {WayName(Way.Ring)}", () => ManyFiles(Way.Ring, files, callers, work, rings));
                }

        // The same with writes: what a ring's own handle of each file is for (writes through one file object serialize)
        foreach (int files in new[] { 256, 2048 })
        {
            string what = $"4 KiB writes at random in {files} open files, 128 callers";
            yield return new($"w.files.n{files}.c128.write.tuned", $"{what} · .NET tuned, a handle per file", () => ManyFiles(Way.Tuned, files, 128, 0, rings: 0, write: true));
            yield return new($"w.files.n{files}.c128.write.r0.ring", $"{what}, default rings · {WayName(Way.Ring)}", () => ManyFiles(Way.Ring, files, 128, 0, rings: 0, write: true));
        }

        // A page of a LIST (30 reads in 30 of 2,048 files) and the misses of a cohort (32 reads in 8 files), issued together by
        // a request that starts on the thread pool (Cadastre's GET and LIST), 128 callers, 16 rings: spread over the rings
        // as today, or all on one ring, as a batch across files would put them (the bound of 14.1)
        foreach ((string shape, int perPage, int filesPerPage) in new[] { ("list", 30, 30), ("cohort", 32, 8) })
            foreach (bool oneRing in new[] { false, true })
                yield return new($"w.{shape}.c128.{(oneRing ? "one" : "spread")}.r16.ring",
                    $"{perPage} reads in {filesPerPage} of 2048 files issued together, 128 callers, 16 rings, {(oneRing ? "all on one ring" : "spread over the rings")} · {WayName(Way.Ring)}",
                    () => Pages(perPage, filesPerPage, oneRing));

        // A merge's inputs: 150 files read in sequence, a window of 256 KiB in flight per file (Cadastre's merges)
        yield return new("w.merge.tuned", "150 inputs read in windows of 256 KiB, one in flight each · .NET tuned, RandomAccess.ReadAsync", () => MergeInputs(0));
        yield return new("w.merge.read", $"the same · {WayName(Way.Ring)}, ReadAsync into the caller's window", () => MergeInputs(1));
        yield return new("w.merge.scan", $"the same, each input a scan · {WayName(Way.Ring)}, ScanAsync", () => MergeInputs(2));

        // Caller memory as an application allocates it: 1,100 RingMemory blocks of 16 KiB used in turn (Cadastre's scratch
        // pools), or slices of one arena of 1 GiB (its block cache), by 128 readers
        yield return new("w.mem.blocks", $"128 readers into 1,100 RingMemory blocks of 16 KiB used in turn · {WayName(Way.Ring)}", () => CallerMemory(arena: false));
        yield return new("w.mem.arena", $"128 readers into slices of one RingMemory of 1 GiB · {WayName(Way.Ring)}", () => CallerMemory(arena: true));

        // Rare long continuations behind a shared I/O port: 256 callers read through one async method; a background flow
        // reads through the same method (or one of its own) and computes 0.6 ms after each read, 30 ms once in a hundred
        foreach (int rings in new[] { 0, 16, 4 })
        {
            string r = rings == 0 ? "default rings" : $"{rings} rings";
            yield return new($"w.port.r{rings}.alone", $"256 callers through one I/O method, {r}, nothing else · {WayName(Way.Ring)}", () => SharedPort(rings, background: 0));
            yield return new($"w.port.r{rings}.shared", $"the same, and a background flow through that method that computes 0.6 ms (30 ms once in 100) · {WayName(Way.Ring)}", () => SharedPort(rings, background: 1));
            yield return new($"w.port.r{rings}.own", $"the same, the background flow through a method of its own · {WayName(Way.Ring)}", () => SharedPort(rings, background: 2));
        }

        foreach (int writers in new[] { 1, 16, 128, 1024 })
        {
            foreach (Way way in journal)
            {
                yield return new($"w.journal.f{writers}.{WayId(way)}",
                    $"group-commit journal, {writers} writer(s) of 200 B records, 4 writes through in flight, prefix acknowledged · {WayName(way)}",
                    () => Journal(way, writers, issueUnderLock: false));
                // The same, with each write issued while the journal's lock is held: an asynchronous call is expected to
                // return at once, and a lock held across its start costs nothing with .NET's own file I/O
                yield return new($"w.journal.locked.f{writers}.{WayId(way)}",
                    $"the same journal, each write issued under its lock · {WayName(way)}",
                    () => Journal(way, writers, issueUnderLock: true));
            }
        }
    }

    // =============================================================================================
    // The overruns, named (EVARIOPS_IO_RINGS_BENCH_OVERRUNS=1): the library's OrdinaryCodeOverran events, counted by
    // method and printed after each case
    // =============================================================================================

    private sealed class OverrunTally : System.Diagnostics.Tracing.EventListener
    {
        private readonly Dictionary<string, (long Count, double Milliseconds, double Longest)> _byCode = [];

        protected override void OnEventSourceCreated(System.Diagnostics.Tracing.EventSource source)
        {
            if (source.Name == "Evariops-IO-Rings")
                EnableEvents(source, System.Diagnostics.Tracing.EventLevel.Informational);
        }

        protected override void OnEventWritten(System.Diagnostics.Tracing.EventWrittenEventArgs e)
        {
            if (e.EventName != "OrdinaryCodeOverran" || e.Payload is not { Count: >= 4 } payload)
                return;
            string code = (string)payload[3]!;
            double ms = (double)payload[2]!;
            lock (_byCode)
            {
                (long count, double total, double longest) = _byCode.GetValueOrDefault(code);
                _byCode[code] = (count + 1, total + ms, Math.Max(longest, ms));
            }
        }

        /// <summary>The methods that overran since the last call, the most frequent first; then forgets them.</summary>
        public string TakeSummary()
        {
            lock (_byCode)
            {
                string summary = string.Join(" | ", _byCode.OrderByDescending(kv => kv.Value.Count).Take(5)
                    .Select(kv => $"{kv.Value.Count} x {kv.Key} ({kv.Value.Milliseconds / kv.Value.Count:F2} ms on average, {kv.Value.Longest:F1} ms at most)"));
                _byCode.Clear();
                return summary;
            }
        }
    }

    private static readonly OverrunTally? s_overrunTally =
        Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_BENCH_OVERRUNS") == "1" ? new OverrunTally() : null;

    // =============================================================================================
    // Many files
    // =============================================================================================

    private const int ManyFileSize = 1 << 20;

    /// <summary>Files of 1 MiB for the "w.files." cases, created once in a folder of their own.</summary>
    private static string[] ManyFilePaths(int count)
    {
        string dir = Path.Combine(Path.GetDirectoryName(s_data)!, "w-files");
        Directory.CreateDirectory(dir);
        var paths = new string[count];
        byte[] content = new byte[ManyFileSize];
        for (int i = 0; i < count; i++)
        {
            paths[i] = Path.Combine(dir, $"f{i:D5}.bin");
            if (!File.Exists(paths[i]) || new FileInfo(paths[i]).Length != ManyFileSize)
            {
                Random.Shared.NextBytes(content);
                File.WriteAllBytes(paths[i], content);
            }
        }

        return paths;
    }

    private static Setup ManyFiles(Way way, int fileCount, int callers, int workMicroseconds, int rings, bool write = false)
    {
        string[] paths = ManyFilePaths(fileCount);
        RingPool? pool = way == Way.Tuned ? null : NewPool(new RingPoolOptions { Rings = rings });
        FileAccess access = write ? FileAccess.ReadWrite : FileAccess.Read;
        RingFile[] files = pool is null ? [] : paths.Select(p => RingFile.Open(p, FileMode.Open, access, pool: pool)).ToArray();
        SafeFileHandle[] handles = pool is not null ? [] : paths.Select(p => Handles.Open(p, FileMode.Open, access, write ? FileShare.ReadWrite : FileShare.Read, FileOptions.Asynchronous | FileOptions.RandomAccess | NoBuffering)).ToArray();
        int passes = workMicroseconds == 0 ? 0 : Math.Max(1, (int)(workMicroseconds * s_passesPerMicrosecond.Value));
        const int Blocks = ManyFileSize / Small;
        var load = new Workload(callers);
        Task all = Task.WhenAll(Enumerable.Range(0, callers).Select(w => Task.Run(() => Caller(w))));
        SteadyState(load, callers);
        RingPoolStatistics before = pool?.GetStatistics() ?? default;
        long submissionsBefore = pool?.AllRings.Sum(r => r.KernelSubmissions) ?? 0, submittedBefore = pool?.AllRings.Sum(r => r.SubmittedOperations) ?? 0;
        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            foreach (RingFile file in files)
                file.Dispose();
            foreach (SafeFileHandle handle in handles)
                handle.Dispose();
            if (pool is not null)
                await pool.DisposeAsync();
        }, note: () =>
        {
            if (pool is null)
                return "";
            RingPoolStatistics now = pool.GetStatistics();
            long submissions = pool.AllRings.Sum(r => r.KernelSubmissions) - submissionsBefore;
            long submitted = pool.AllRings.Sum(r => r.SubmittedOperations) - submittedBefore;
            long ops = Math.Max(1, now.Operations - before.Operations);
            return $" | {pool.RingCount} rings, {pool.FileHandles:N0} handles of the rings, {submitted / (double)Math.Max(1, submissions):F2} operations per submission, "
                + $"{100.0 * (now.HandedOverContinuations - before.HandedOverContinuations) / ops:F0} % handed over, {now.InlineOverruns - before.InlineOverruns} overruns";
        });

        async Task Caller(int w)
        {
            using RingMemory memory = RingMemory.Allocate(Small);
            var random = new Random(w);
            Histogram? latency = load.LatencyFor(w);
            long[] counts = load.Counts;
            long sum = 0;
            while (!load.Stop)
            {
                int f = random.Next(fileCount);
                long offset = (long)random.Next(Blocks) * Small;
                long t0 = Stopwatch.GetTimestamp();
                if (write)
                {
                    if (pool is not null)
                        await files[f].WriteAsync(offset, memory.Memory);
                    else
                        await RandomAccess.WriteAsync(handles[f], (ReadOnlyMemory<byte>)memory.Memory, offset);
                }
                else if (pool is not null)
                    await files[f].ReadAsync(offset, memory.Memory);
                else
                    await RandomAccess.ReadAsync(handles[f], memory.Memory, offset);
                if (passes > 0)
                {
                    sum += Work(memory.GetSpan(), passes);
                    sum += new byte[64].Length; // and an allocation, as an application makes one
                }

                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t0);
                counts[w * 8]++;
            }

            Interlocked.Add(ref load.Checksum, sum);
        }
    }

    // =============================================================================================
    // Pages: reads issued together in several files
    // =============================================================================================

    private static Setup Pages(int perPage, int filesPerPage, bool oneRing)
    {
        const int FileCount = 2048, Callers = 128;
        string[] paths = ManyFilePaths(FileCount);
        RingPool pool = NewPool(new RingPoolOptions { Rings = 16 });
        RingFile[] files = paths.Select(p => RingFile.Open(p, pool: pool)).ToArray();
        const int Blocks = ManyFileSize / Small;
        var load = new Workload(Callers);
        Task all = Task.WhenAll(Enumerable.Range(0, Callers).Select(w => Task.Run(() => Caller(w))));
        SteadyState(load, Callers);
        RingPoolStatistics before = pool.GetStatistics();
        long submissionsBefore = pool.AllRings.Sum(r => r.KernelSubmissions), submittedBefore = pool.AllRings.Sum(r => r.SubmittedOperations);
        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            foreach (RingFile file in files)
                file.Dispose();
            await pool.DisposeAsync();
        }, note: () =>
        {
            RingPoolStatistics now = pool.GetStatistics();
            long submissions = pool.AllRings.Sum(r => r.KernelSubmissions) - submissionsBefore;
            long submitted = pool.AllRings.Sum(r => r.SubmittedOperations) - submittedBefore;
            long ops = Math.Max(1, now.Operations - before.Operations);
            return $" | {pool.RingCount} rings, {submitted / (double)Math.Max(1, submissions):F2} operations per submission, "
                + $"{100.0 * (now.HandedOverContinuations - before.HandedOverContinuations) / ops:F0} % handed over";
        });

        async Task Caller(int w)
        {
            using RingMemory memory = RingMemory.Allocate(perPage * Small);
            var random = new Random(w);
            Histogram? latency = load.LatencyFor(w);
            long[] counts = load.Counts;
            int[] picked = new int[filesPerPage];
            var reads = new ValueTask<int>[perPage];
            while (!load.Stop)
            {
                await Task.Run(async () => // a request: it starts on the thread pool
                {
                    for (int f = 0; f < filesPerPage; f++)
                        picked[f] = random.Next(FileCount);
                    long t0 = Stopwatch.GetTimestamp();
                    using (oneRing ? pool.OneRingForBurst() : default)
                    {
                        for (int k = 0; k < perPage; k++)
                            reads[k] = files[picked[k % filesPerPage]].ReadAsync((long)random.Next(Blocks) * Small, memory.Memory.Slice(k * Small, Small));
                    }

                    for (int k = 0; k < perPage; k++)
                        await reads[k];
                    if (latency is not null && load.Measuring)
                        latency.Record(Stopwatch.GetTimestamp() - t0);
                });
                counts[w * 8] += perPage;
            }
        }
    }

    // =============================================================================================
    // A merge's inputs
    // =============================================================================================

    /// <param name="mode">0: .NET tuned; 1: ReadAsync into the input's own window; 2: ScanAsync over the file.</param>
    private static Setup MergeInputs(int mode)
    {
        const int Inputs = 150, WindowBytes = 256 << 10;
        string[] paths = ManyFilePaths(Inputs);
        RingPool? pool = mode == 0 ? null : NewPool(new RingPoolOptions());
        RingFile[] files = pool is null ? [] : paths.Select(p => RingFile.Open(p, pool: pool)).ToArray();
        SafeFileHandle[] handles = pool is not null ? [] : paths.Select(p => Handles.Open(p, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.Asynchronous | FileOptions.SequentialScan | NoBuffering)).ToArray();
        var load = new Workload(Inputs);
        Task all = Task.WhenAll(Enumerable.Range(0, Inputs).Select(w => Task.Run(() => Input(w))));
        SteadyState(load, Inputs);
        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            foreach (RingFile file in files)
                file.Dispose();
            foreach (SafeFileHandle handle in handles)
                handle.Dispose();
            if (pool is not null)
                await pool.DisposeAsync();
        }, unit: WindowBytes); // counts bytes: the throughput is in GB/s

        async Task Input(int w)
        {
            using RingMemory window = RingMemory.Allocate(WindowBytes);
            long[] counts = load.Counts;
            long sum = 0;
            while (!load.Stop)
            {
                if (mode == 2)
                {
                    await foreach (IoBlock block in files[w].ScanAsync())
                    {
                        sum += block.Span[0];
                        counts[w * 8] += block.Length;
                        if (load.Stop)
                            break;
                    }

                    continue;
                }

                for (long offset = 0; offset < ManyFileSize && !load.Stop; offset += WindowBytes)
                {
                    int n = mode == 0 ? await RandomAccess.ReadAsync(handles[w], window.Memory, offset) : await files[w].ReadAsync(offset, window.Memory);
                    sum += window.GetSpan()[0];
                    counts[w * 8] += n;
                }
            }

            Interlocked.Add(ref load.Checksum, sum);
        }
    }

    // =============================================================================================
    // Caller memory
    // =============================================================================================

    private static Setup CallerMemory(bool arena)
    {
        const int Readers = 128, Blocks = 1100, BlockSize = 16 << 10;
        RingPool pool = NewPool(new RingPoolOptions());
        RingFile file = RingFile.Open(s_data, pool: pool);
        RingMemory[] memory = arena ? [RingMemory.Allocate(1 << 30)] : Enumerable.Range(0, Blocks).Select(_ => RingMemory.Allocate(BlockSize)).ToArray();
        int slices = arena ? (1 << 30) / BlockSize : Blocks;
        Memory<byte> Slice(int i) => arena ? memory[0].Memory.Slice(i % slices * BlockSize, BlockSize) : memory[i % Blocks].Memory;
        long[] offsets = s_offsets;
        var load = new Workload(Readers);
        long t0 = Stopwatch.GetTimestamp();
        Task all = Task.WhenAll(Enumerable.Range(0, Readers).Select(w => Task.Run(() => Reader(w))));
        SteadyState(load, Readers);
        double toSteady = Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            file.Dispose();
            await pool.DisposeAsync();
            foreach (RingMemory m in memory)
                ((IDisposable)m).Dispose();
        }, note: () =>
        {
            long registered = pool.AllRings.Sum(r => r.RegisteredBytes), slabs = pool.AllRings.Sum(r => r.RegisteredSlabBytes);
            return $" | {pool.RingCount} rings, {pool.Backend.Split('(')[0].Trim()}, registered {registered >> 20} MiB ({(registered - slabs) >> 20} MiB of caller memory), "
                + $"{pool.AllRings.Sum(r => r.RegistrationsRefused):N0} registrations refused, first operation of every reader within {toSteady:F0} ms";
        });

        async Task Reader(int w)
        {
            Histogram? latency = load.LatencyFor(w);
            long[] counts = load.Counts;
            for (int i = w * 7; !load.Stop; i += Readers)
            {
                long t = Stopwatch.GetTimestamp();
                await file.ReadAsync(offsets[i % offsets.Length], Slice(i)[..Small]);
                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t);
                counts[w * 8]++;
            }
        }
    }

    // =============================================================================================
    // A shared I/O port
    // =============================================================================================

    /// <summary>An application's I/O port: every read of the application goes through it (Cadastre's blob store).</summary>
    private static async ValueTask<int> ReadThroughPort(RingFile file, long offset, Memory<byte> destination) =>
        await file.ReadAsync(offset, destination);

    /// <summary>The same port, another method: another key for the library's table of methods handed over.</summary>
    private static async ValueTask<int> ReadThroughOwnPort(RingFile file, long offset, Memory<byte> destination) =>
        await file.ReadAsync(offset, destination);

    /// <param name="background">0: none; 1: through the callers' method; 2: through a method of its own.</param>
    private static Setup SharedPort(int rings, int background)
    {
        const int Callers = 256;
        RingPool pool = NewPool(new RingPoolOptions { Rings = rings });
        RingFile file = RingFile.Open(s_data, pool: pool);
        var load = new Workload(Callers);
        long[] offsets = s_offsets;
        Task all = Task.WhenAll(Enumerable.Range(0, Callers).Select(w => Task.Run(() => Caller(w))));
        Task back = background == 0 ? Task.CompletedTask : Task.Run(Background);
        SteadyState(load, Callers);
        RingPoolStatistics before = pool.GetStatistics();
        long faultyBefore = pool.AllRings.Sum(r => r.FaultyHandOffs);
        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            await back;
            file.Dispose();
            await pool.DisposeAsync();
        }, note: () =>
        {
            RingPoolStatistics now = pool.GetStatistics();
            double continuations = Math.Max(1, now.InlineContinuations + now.HandedOverContinuations - before.InlineContinuations - before.HandedOverContinuations);
            return $" | {pool.RingCount} rings, {100.0 * (now.HandedOverContinuations - before.HandedOverContinuations) / continuations:F0} % handed over, "
                + $"{pool.AllRings.Sum(r => r.FaultyHandOffs) - faultyBefore:N0} handed over as a faulty method, {now.InlineOverruns - before.InlineOverruns} overruns";
        });

        async Task Caller(int w)
        {
            using RingMemory memory = RingMemory.Allocate(Small);
            Histogram? latency = load.LatencyFor(w);
            long[] counts = load.Counts;
            int i = w * 997;
            while (!load.Stop)
            {
                long t0 = Stopwatch.GetTimestamp();
                await ReadThroughPort(file, offsets[i++ % offsets.Length], memory.Memory);
                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t0);
                counts[w * 8]++;
            }
        }

        async Task Background()
        {
            using RingMemory memory = RingMemory.Allocate(Small);
            for (int i = 0; !load.Stop; i++)
            {
                long offset = offsets[(i * 7919) % offsets.Length];
                if (background == 1)
                    await ReadThroughPort(file, offset, memory.Memory);
                else
                    await ReadThroughOwnPort(file, offset, memory.Memory);
                Burn(TimeSpan.FromMicroseconds(i % 100 == 99 ? 30_000 : 600)); // where the ring resumed it: a merge's work
            }
        }
    }

    // =============================================================================================
    // The journal
    // =============================================================================================

    private const int JournalRecord = 200;
    private const int JournalBuffer = 1 << 20;   // a flush group: at most 1 MiB, padded to the sector
    private const int JournalBuffers = 16;       // a ring of buffers: free once their group is acknowledged
    private const int JournalInFlight = 4;       // writes through in flight at most (Cadastre's MaxInFlight)

    /// <summary>
    /// A group-commit journal as Cadastre writes it on the library: a writer copies its record into the open buffer and
    /// awaits the acknowledgment of its group. When fewer than 4 writes are in flight, the open buffer is sealed and
    /// written through (FUA) at the next offset, from the thread that sealed it (a writer, or the completion of an earlier
    /// write). Writes complete in any order; a group is acknowledged once every group before it is durable, and its
    /// writers resume on the thread pool. No timer: a group forms from what waits.
    /// </summary>
    private sealed class JournalShape
    {
        private readonly object _gate = new();
        private readonly Memory<byte>[] _memory = new Memory<byte>[JournalBuffers];
        private readonly int[] _fill = new int[JournalBuffers];
        private readonly bool[] _durable = new bool[JournalBuffers];
        private readonly TaskCompletionSource?[] _acked = new TaskCompletionSource?[JournalBuffers];
        private readonly Func<int, long, int, Task> _write;
        private readonly bool _issueUnderLock;
        private long _sealed;     // groups sealed so far: the open group is _sealed % JournalBuffers
        private long _acknowledged; // groups acknowledged so far (the durable prefix)
        private int _inFlight;
        private long _position;

        public JournalShape(Func<int, Memory<byte>> allocate, Func<int, long, int, Task> write, bool issueUnderLock)
        {
            _write = write;
            _issueUnderLock = issueUnderLock;
            for (int i = 0; i < JournalBuffers; i++)
            {
                _memory[i] = allocate(JournalBuffer);
                _acked[i] = NewSignal();
            }
        }

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Appends one record; completes when its group is acknowledged.</summary>
        public Task AppendAsync()
        {
            int toWrite = -1;
            long offset = 0;
            int length = 0;
            Task acked;
            Task? started = null;
            lock (_gate)
            {
                int open = (int)(_sealed % JournalBuffers);
                int fill = _fill[open];
                if (fill + JournalRecord > JournalBuffer)
                    throw new InvalidOperationException("a flush group is full: more records waiting than the shape allows");
                _memory[open].Span.Slice(fill, JournalRecord).Fill((byte)open);
                _fill[open] = fill + JournalRecord;
                acked = _acked[open]!.Task;
                if (_inFlight < JournalInFlight)
                    toWrite = SealLocked(out offset, out length);
                if (toWrite >= 0 && _issueUnderLock)
                    started = _write(toWrite, offset, length);
            }

            if (toWrite >= 0)
                _ = TrackAsync(toWrite, started ?? _write(toWrite, offset, length));
            return acked;
        }

        /// <summary>Under the gate: seals the open group if it has records and the next buffer is free; its buffer, or -1.</summary>
        private int SealLocked(out long offset, out int length)
        {
            offset = 0;
            length = 0;
            int open = (int)(_sealed % JournalBuffers);
            if (_fill[open] == 0 || _sealed + 1 - _acknowledged >= JournalBuffers)
                return -1; // nothing to write, or every buffer is still in a group not acknowledged
            length = (_fill[open] + Small - 1) / Small * Small;
            if (_position + length > WalBytes)
                _position = 0;
            offset = _position;
            _position += length;
            _sealed++;
            _inFlight++;
            int next = (int)(_sealed % JournalBuffers);
            _fill[next] = 0;
            _durable[next] = false;
            return open;
        }

        private async Task TrackAsync(int buffer, Task write)
        {
            await write;
            int toWrite;
            long nextOffset;
            int nextLength;
            Task? started = null;
            var ready = new List<TaskCompletionSource>();
            lock (_gate)
            {
                _durable[buffer] = true;
                _inFlight--;
                while (_acknowledged < _sealed && _durable[(int)(_acknowledged % JournalBuffers)])
                {
                    int b = (int)(_acknowledged % JournalBuffers);
                    ready.Add(_acked[b]!);
                    _acked[b] = NewSignal();
                    _acknowledged++;
                }

                toWrite = SealLocked(out nextOffset, out nextLength);
                if (toWrite >= 0 && _issueUnderLock)
                    started = _write(toWrite, nextOffset, nextLength);
            }

            foreach (TaskCompletionSource signal in ready)
                signal.SetResult(); // the writers resume on the thread pool
            if (toWrite >= 0)
                _ = TrackAsync(toWrite, started ?? _write(toWrite, nextOffset, nextLength));
        }

        public Memory<byte> Buffer(int index, int length) => _memory[index][..length];
    }

    private static Setup Journal(Way way, int writers, bool issueUnderLock)
    {
        string path = s_walUncached; // written once: writes through into written extents
        var owned = new List<IDisposable>();
        RingPool? pool = null;
        RingFile? file = null;
        SafeFileHandle? handle = null;
        JournalShape? journal = null;
        Func<int, Memory<byte>> allocate;
        if (way == Way.Tuned)
        {
            handle = Handles.Open(path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, FileOptions.Asynchronous | NoBuffering | FileOptions.WriteThrough);
            allocate = length =>
            {
                var aligned = new AlignedBuffer(length);
                owned.Add(aligned);
                return aligned.Memory;
            };
        }
        else
        {
            pool = NewPool(new RingPoolOptions { Resume = way == Way.ThreadPool ? ResumeMode.ThreadPool : ResumeMode.Ring });
            file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: pool);
            allocate = length =>
            {
                RingMemory memory = RingMemory.Allocate(length);
                owned.Add(memory);
                return memory.Memory;
            };
        }

        journal = new JournalShape(allocate, (buffer, offset, length) => way == Way.Tuned
            ? RandomAccess.WriteAsync(handle!, journal!.Buffer(buffer, length), offset).AsTask()
            : file!.WriteAsync(offset, journal!.Buffer(buffer, length), writeThrough: true).AsTask(), issueUnderLock);

        var load = new Workload(writers);
        Task all = Task.WhenAll(Enumerable.Range(0, writers).Select(w => Task.Run(() => Writer(w))));
        SteadyState(load, writers);
        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            handle?.Dispose();
            file?.Dispose();
            if (pool is not null)
                await pool.DisposeAsync();
            owned.ForEach(o => o.Dispose());
        });

        async Task Writer(int w)
        {
            Histogram? latency = load.LatencyFor(w);
            long[] counts = load.Counts;
            while (!load.Stop)
            {
                long t0 = Stopwatch.GetTimestamp();
                await journal.AppendAsync();
                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t0);
                counts[w * 8]++;
            }
        }
    }
}
