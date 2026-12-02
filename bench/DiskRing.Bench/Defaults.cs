namespace DiskRing.Bench;

// Defaults review ("x.def." cases): every default value of the library against the integration scenarios it
// could matter for, one option at a time, everything else at its default. The decisions are recorded in
// docs/experiments.md ("Defaults").
internal static partial class Quick
{
    private static IEnumerable<QuickCase> DefaultsCases()
    {
        // Caller submits: an operation issued from outside the rings while its ring sleeps is built and
        // submitted by the caller (on) or posted to the inbox for the ring thread (off)
        foreach (bool on in new[] { false, true })
        {
            string s = on ? "on" : "off";
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { CallerSubmits = on };
            Func<RingPoolOptions, RingPoolOptions> pool = o => o with { CallerSubmits = on, ExternalContinuations = ExternalContinuations.ThreadPool };
            yield return new($"x.def.caller.{s}.tp.c1", $"Caller submits {s} · pool continuations, 1 caller", () => Callers(Api.Ring, 1, tweak: pool));
            yield return new($"x.def.caller.{s}.tp.c16", $"Caller submits {s} · pool continuations, 16 callers", () => Callers(Api.Ring, 16, tweak: pool));
            yield return new($"x.def.caller.{s}.tp.c256", $"Caller submits {s} · pool continuations, 256 callers", () => Callers(Api.Ring, 256, tweak: pool));
            yield return new($"x.def.caller.{s}.c16", $"Caller submits {s} · 16 callers", () => Callers(Api.Ring, 16, tweak: tweak));
            yield return new($"x.def.caller.{s}.c256", $"Caller submits {s} · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"x.def.caller.{s}.w50", $"Caller submits {s} · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: tweak));
            yield return new($"x.def.caller.{s}.w500", $"Caller submits {s} · 256 callers, 500 µs of CPU per block", () => Callers(Api.Ring, 256, 500, tweak: tweak));
            yield return new($"x.def.caller.{s}.busy", $"Caller submits {s} · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
            yield return new($"x.def.caller.{s}.wr16", $"Caller submits {s} · 16 writers", () => Callers(Api.RingMem, 16, tweak: tweak, write: true));
            yield return new($"x.def.caller.{s}.wr256", $"Caller submits {s} · 256 writers", () => Callers(Api.RingMem, 256, tweak: tweak, write: true));
        }

        // Depth: operations a ring keeps in the kernel (caller memory: leases are bounded by Buffers first)
        foreach (int depth in new[] { 16, 32, 64, 128, 256 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { Depth = depth };
            yield return new($"x.def.depth.d{depth}.c256", $"Depth {depth} · 256 callers, caller memory", () => Callers(Api.RingMem, 256, tweak: tweak));
            yield return new($"x.def.depth.d{depth}.c4096", $"Depth {depth} · 4096 callers, caller memory", () => Callers(Api.RingMem, 4096, tweak: tweak));
            yield return new($"x.def.depth.d{depth}.c16k", $"Depth {depth} · 16,384 callers, caller memory", () => Callers(Api.RingMem, 16_384, tweak: tweak));
            yield return new($"x.def.depth.d{depth}.w256", $"Depth {depth} · 256 writers", () => Callers(Api.RingMem, 256, tweak: tweak, write: true));
            yield return new($"x.def.depth.d{depth}.w4096", $"Depth {depth} · 4096 writers", () => Callers(Api.RingMem, 4096, tweak: tweak, write: true));
        }

        // Depth on a pool of one ring (an embedded use): the ring is the only queue
        foreach (int depth in new[] { 16, 32, 64, 128 })
            yield return new($"x.def.one.d{depth}", $"1 ring, depth {depth} · 128 readers on the ring", () => AsyncRandomTasks(external: false, One(depth, depth, Small)));

        // Buffers: leases a ring can have out at once
        foreach (int buffers in new[] { 8, 16, 32, 64, 128 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { Buffers = buffers };
            yield return new($"x.def.buffers.b{buffers}.c256", $"Buffers {buffers} · 256 callers, leases", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"x.def.buffers.b{buffers}.c4096", $"Buffers {buffers} · 4096 callers, leases", () => Callers(Api.Ring, 4096, tweak: tweak));
            yield return new($"x.def.buffers.b{buffers}.w5", $"Buffers {buffers} · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: tweak));
            yield return new($"x.def.buffers.b{buffers}.w50", $"Buffers {buffers} · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: tweak));
        }

        // Priority of the ring threads, where they compete with the application for processors
        foreach (ThreadPriority priority in new[] { ThreadPriority.Normal, ThreadPriority.AboveNormal })
        {
            string p = priority == ThreadPriority.Normal ? "normal" : "above";
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { Priority = priority };
            yield return new($"x.def.prio.{p}.c1", $"Priority {p} · 1 caller", () => Callers(Api.Ring, 1, tweak: tweak));
            yield return new($"x.def.prio.{p}.c16", $"Priority {p} · 16 callers", () => Callers(Api.Ring, 16, tweak: tweak));
            yield return new($"x.def.prio.{p}.c256", $"Priority {p} · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"x.def.prio.{p}.on.w500", $"Priority {p} · 256 callers on the rings, 500 µs of CPU per block", () => Callers(Api.RingOnRing, 256, 500, tweak: tweak));
            yield return new($"x.def.prio.{p}.w256", $"Priority {p} · 256 writers", () => Callers(Api.RingMem, 256, tweak: tweak, write: true));
            yield return new($"x.def.prio.{p}.w50", $"Priority {p} · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: tweak));
            yield return new($"x.def.prio.{p}.w500", $"Priority {p} · 256 callers, 500 µs of CPU per block", () => Callers(Api.Ring, 256, 500, tweak: tweak));
            yield return new($"x.def.prio.{p}.busy", $"Priority {p} · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
            yield return new($"x.def.scan.prio.{p}.busy", $"Priority {p} · ScanAsync, thread pool busy", () => Scans(ScanApi.RingScan, Pressure.Busy, tweak: tweak));
        }

        // Which ring serves an operation issued from outside the rings
        foreach (ExternalRouting routing in new[] { ExternalRouting.RoundRobin, ExternalRouting.Thread, ExternalRouting.Processor })
        {
            string r = routing switch { ExternalRouting.RoundRobin => "rr", ExternalRouting.Thread => "thread", _ => "cpu" };
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { ExternalRouting = routing };
            yield return new($"x.def.route.{r}.c16", $"Routing {r} · 16 callers", () => Callers(Api.Ring, 16, tweak: tweak));
            yield return new($"x.def.route.{r}.c256", $"Routing {r} · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"x.def.route.{r}.w50", $"Routing {r} · 256 callers, 50 µs of CPU per block", () => Callers(Api.Ring, 256, 50, tweak: tweak));
            yield return new($"x.def.route.{r}.w500", $"Routing {r} · 256 callers, 500 µs of CPU per block", () => Callers(Api.Ring, 256, 500, tweak: tweak));
        }

        // Operations built in a turn before an early submission (default: a quarter of the depth)
        foreach (int batch in new[] { 4, 32, 128 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { SubmitBatch = batch };
            yield return new($"x.def.submit.s{batch}.c256", $"SubmitBatch {batch} · 256 callers", () => Callers(Api.Ring, 256, tweak: tweak));
            yield return new($"x.def.submit.s{batch}.c4096", $"SubmitBatch {batch} · 4096 callers, caller memory", () => Callers(Api.RingMem, 4096, tweak: tweak));
        }

        // Share mode of a file opened for writing: with FileShare.Read the rings cannot have their own file objects
        yield return new("x.def.share.read.w256", "Share Read · 256 writers", () => Callers(Api.RingMem, 256, write: true, share: FileShare.Read));
        yield return new("x.def.share.readwrite.w256", "Share ReadWrite · 256 writers", () => Callers(Api.RingMem, 256, write: true, share: FileShare.ReadWrite));
        yield return new("x.def.share.read.w16", "Share Read · 16 writers", () => Callers(Api.RingMem, 16, write: true, share: FileShare.Read));
        yield return new("x.def.share.readwrite.w16", "Share ReadWrite · 16 writers", () => Callers(Api.RingMem, 16, write: true, share: FileShare.ReadWrite));

        // Scans: chunk size and bytes in flight
        foreach (int chunk in new[] { 256 << 10, 1 << 20, 4 << 20 })
        {
            foreach (int ahead in new[] { 4, 8, 16, 32 })
            {
                Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { ScanReadAhead = ahead << 20 };
                string id = $"c{chunk >> 10}k.a{ahead}m";
                yield return new($"x.def.scan.{id}.scan", $"Scan chunk {chunk >> 10} KiB, {ahead} MiB ahead · ScanAsync", () => Scans(ScanApi.RingScan, Pressure.None, tweak: tweak, chunkSize: chunk));
                yield return new($"x.def.scan.{id}.stream", $"Scan chunk {chunk >> 10} KiB, {ahead} MiB ahead · RingStream.ReadAsync 1 MiB", () => Scans(ScanApi.RingStream, Pressure.None, tweak: tweak, chunkSize: chunk));
            }
        }

        // Writer: rings that share the writes, buffer size
        foreach (int parallelism in new[] { 1, 2, 4, 8 })
        {
            yield return new($"x.def.writer.p{parallelism}.b1m", $"RingWriter parallelism {parallelism}, 1 MiB buffers · rewrite 4 GiB", () => Writes(parallelism, 1 << 20, create: false));
            yield return new($"x.def.create.p{parallelism}.b1m", $"RingWriter parallelism {parallelism}, 1 MiB buffers · new file 2 GiB", () => Writes(parallelism, 1 << 20, create: true));
        }

        foreach (int size in new[] { 256 << 10, 4 << 20 })
            yield return new($"x.def.writer.p4.b{size >> 10}k", $"RingWriter parallelism 4, {size >> 10} KiB buffers · rewrite 4 GiB", () => Writes(4, size, create: false));
        foreach (int count in new[] { 2, 4, 16 })
            yield return new($"x.def.writer.p4.n{count}", $"RingWriter parallelism 4, {count} buffers per ring · rewrite 4 GiB", () => Writes(4, 1 << 20, create: false, buffersPerRing: count));
    }

    private static readonly Lazy<byte[]> s_writeTemplate = new(() =>
    {
        byte[] template = new byte[8 << 20];
        TestData.Stamp(template, 0);
        return template;
    });

    /// <summary>A sequential writer driven from thread-pool code on the default pool, durable flush included.</summary>
    private static Setup Writes(int parallelism, int bufferSize, bool create, int buffersPerRing = 8)
    {
        string path = create ? Path.Combine(Path.GetDirectoryName(s_data)!, "create-quick.bin") : s_write;
        long bytes = create ? 2L << 30 : 4L << 30;
        if (create)
            File.Delete(path);
        RingPool pool = NewPool(new RingPoolOptions());
        RingFile file = RingFile.Open(path, create ? FileMode.CreateNew : FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, pool: pool);
        return new Setup(() => Task.Run(async () =>
        {
            RingWriter writer = file.CreateWriter(0, parallelism, bufferCount: buffersPerRing * parallelism, bufferSize: bufferSize);
            for (long position = 0; position < bytes; position += bufferSize)
            {
                await writer.FlushAsync();
                s_writeTemplate.Value.AsSpan(0, bufferSize).CopyTo(writer.GetSpan(bufferSize)); // producing must not be the bottleneck
                writer.Advance(bufferSize);
            }

            await writer.CompleteAsync(flushToDisk: true);
            await writer.DisposeAsync();
            return (bytes / Large, bytes);
        }).GetAwaiter().GetResult(), async () =>
        {
            file.Dispose();
            await pool.DisposeAsync();
            if (create)
                File.Delete(path);
        });
    }
}
