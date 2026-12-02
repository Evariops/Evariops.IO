namespace DiskRing;

/// <summary>How a ring thread waits when it has nothing to do.</summary>
internal enum RingWaitMode
{
    /// <summary>Sleeps on "completion OR inbox": wakes on the first completion, and immediately for work posted from other threads.</summary>
    Events,

    /// <summary>
    /// Sleeps in the ring itself until a quarter of the operations in flight have completed: fewer wake-ups,
    /// but work posted from other threads can wait up to 1 ms. For pools only used from their own rings.
    /// </summary>
    Batched,
}

/// <summary>Which ring serves an operation started outside the pool.</summary>
internal enum ExternalRouting
{
    /// <summary>Each calling thread is bound to one ring (round-robin on first use).</summary>
    Thread,

    /// <summary>The ring of the processor the caller runs on.</summary>
    Processor,

    /// <summary>Every operation goes to the next ring.</summary>
    RoundRobin,
}

/// <summary>Where the awaiter of an operation started outside the pool resumes.</summary>
internal enum ExternalContinuations
{
    /// <summary>Always on the thread pool (its high-priority queue, like the I/O completions of .NET).</summary>
    ThreadPool,

    /// <summary>
    /// Always inline on the ring thread, under the ring's context: the async flow moves onto the ring and
    /// stays there. Fastest, but that code must never block.
    /// </summary>
    Inline,

    /// <summary>
    /// Inline on the ring thread while the ring has time for it, on the thread pool otherwise (default).
    /// A turn of the ring runs continuations inline for at most <see cref="RingPoolOptions.InlineBudget"/>
    /// (100 µs; the rest of the turn goes to the thread pool); a continuation that runs longer than 4 budgets
    /// suspends inlining on that ring for 100 times its duration. Short continuations (a lookup, a parse of
    /// one block) cost no thread hop, long or blocking ones cannot hold a ring for more than about 1 % of its
    /// time, and CPU-heavy consumers keep the whole thread pool. When the thread pool stops starting what a
    /// ring hands to it (starvation), the ring keeps its continuations instead. The continuation runs without
    /// the ring's context: unlike <see cref="Inline"/>, awaits of other things inside it do not come back
    /// to the ring.
    /// </summary>
    Adaptive,
}

public sealed record RingPoolOptions
{
    /// <summary>
    /// Number of rings, one dedicated thread each. Default: one per logical processor, up to 32. The kernel
    /// path of an I/O costs several µs, so throughput scales with rings, not with queue depth (measured from
    /// thread-pool callers on 16 cores / 32 threads: 881K reads/s with 16 rings, 1.10M with 32, at the same
    /// CPU per read). An idle ring costs a sleeping thread.
    /// </summary>
    public int Rings { get; init; }

    /// <summary>
    /// Maximum operations a ring keeps in the kernel; the rest wait their turn in the ring, first in first out.
    /// Default 64. Deeper queues did not add throughput on a fast NVMe (a ring is bound by its thread: 142K
    /// reads/s from depth 32 to 128) and made overload worse (4096 callers: p99 of 29 ms at 32, 48 ms at 128,
    /// 123 ms at 256). Raise it for devices with a latency of a millisecond or more.
    /// </summary>
    public int Depth { get; init; } = 64;

    /// <summary>Size of each ring-owned buffer, the unit of <see cref="RingFile.ReadAsync(long, int, CancellationToken)"/> and scans. Default 64 KiB.</summary>
    public int BufferSize { get; init; } = 64 * 1024;

    /// <summary>
    /// Ring-owned buffers per ring, the memory behind leases: how many leases a ring can have out at once.
    /// Default 32 (16 to 128 measured the same; with 8, callers wait for buffers). Their pages are only
    /// committed when first used.
    /// </summary>
    public int Buffers { get; init; } = 32;

    /// <summary>
    /// Admission control: operations that may wait for one ring, beyond the <see cref="Depth"/> it keeps in
    /// the kernel. An operation issued while that many already wait is refused with
    /// <see cref="RingOverloadedException"/> instead of queued. Default 0: no limit, every operation waits its
    /// turn (100,000 waiting callers cost about 20 MB and no throughput, but each waits 100 ms). With a limit,
    /// the latency of what is accepted stays near (Depth + QueueLimit) / throughput of a ring. Scans and
    /// writers are not subject to it: their windows bound them.
    /// </summary>
    public int QueueLimit { get; init; }

    /// <summary>
    /// How long an idle ring keeps polling its completion queue before sleeping (default: never).
    /// Trades CPU for latency: measured on one NVMe, 2 ms of spin took QD1 reads from p50/p99 63/97 µs to
    /// 54/73 µs, at three times the CPU per read.
    /// </summary>
    public TimeSpan SpinBeforeSleep { get; init; }

    /// <summary>
    /// When code outside the pool (thread pool, ASP.NET...) awaits an operation, resume it on the ring thread
    /// instead of the thread pool: from then on that code runs on the ring and its next operations skip the
    /// inbox. About 30 % less CPU per operation, and the fastest way to call DiskRing from ordinary async code
    /// (measured: 880K random reads/s on 16 rings vs 856K for RandomAccess.ReadAsync). The price: that code
    /// must never block, or it freezes the ring. Default: false.
    /// </summary>
    public bool ResumeCallersOnRing { get; init; }

    // ---- Internal knobs: measured without a gain worth an API (see docs/experiments.md), kept for experiments ----

    /// <summary>Pin each ring thread to its own physical core (C-1: -4.5 % on 16 rings).</summary>
    internal bool PinThreads { get; init; }

    /// <summary>
    /// Ring threads run above normal priority: they sleep most of the time and must run promptly when an
    /// application saturates the processors (64 callers next to a busy thread pool: 716K vs 601K reads/s;
    /// 50 µs of CPU per block: p99 of 3.3 vs 8.5 ms; no difference on an idle machine).
    /// </summary>
    internal ThreadPriority Priority { get; init; } = ThreadPriority.AboveNormal;

    private readonly ExternalContinuations _externalContinuations = ExternalContinuations.Adaptive;

    /// <summary>Where awaiters without a ring context resume. <see cref="ResumeCallersOnRing"/> forces Inline.</summary>
    internal ExternalContinuations ExternalContinuations
    {
        get => ResumeCallersOnRing ? ExternalContinuations.Inline : _externalContinuations;
        init
        {
            ResumeCallersOnRing = value == ExternalContinuations.Inline;
            _externalContinuations = value == ExternalContinuations.Inline ? ExternalContinuations.Adaptive : value;
        }
    }

    /// <summary>
    /// K-16: a ring that has nothing in flight and receives single operations one after the other (a commit
    /// loop, dependent lookups) runs them with a synchronous call instead of a round trip through the I/O ring:
    /// the thread is woken by the kernel inside the call, like a thread blocked in WriteFile.
    /// </summary>
    internal bool DirectIo { get; init; } = true;

    /// <summary>
    /// A caller outside the rings that finds its ring asleep builds and submits its operation itself, on its
    /// own thread, instead of posting it to the inbox and waking the ring thread to do it.
    /// </summary>
    internal bool CallerSubmits { get; init; } = true;

    /// <summary>Bytes a scan keeps in flight ahead of its consumer (between 4 and 32 requests, whatever the chunk size).</summary>
    internal int ScanReadAhead { get; init; } = 8 << 20;

    /// <summary>Time a ring spends per turn in inline continuations of callers that are not bound to it (Adaptive).</summary>
    internal TimeSpan InlineBudget { get; init; } = TimeSpan.FromMicroseconds(100);

    /// <summary>
    /// A-8: which ring serves callers outside the pool. Round-robin measured 1.7-3.7x the throughput of a
    /// ring bound per thread (thread-pool continuations land unevenly on threads, so rings get unequal load).
    /// </summary>
    internal ExternalRouting ExternalRouting { get; init; } = ExternalRouting.RoundRobin;

    /// <summary>X-4: batched waits made no measurable difference.</summary>
    internal RingWaitMode WaitMode { get; init; } = RingWaitMode.Events;

    /// <summary>Operations built in a turn that trigger an early submission. 0 = Depth / 2 (32 and 128 measured the same, 4 costs 4 %).</summary>
    internal int SubmitBatch { get; init; }

    /// <summary>
    /// K-3: registering the buffers with the kernel made no measurable difference, and it pins every page up
    /// front (2 MiB per ring with the defaults): off, so a buffer only costs memory once it has been used.
    /// </summary>
    internal bool RegisterBuffers { get; init; }

    /// <summary>K-6: IORING_CREATE_SKIP_BUILDER_PARAM_CHECKS made no measurable difference.</summary>
    internal bool SkipBuilderChecks { get; init; }

    /// <summary>
    /// K-15: a manual-reset completion event stays signaled while the ring is busy, so completions skip its
    /// dispatcher lock (busy ring: -9 % CPU per read; shallow rings that sleep after each batch: no change).
    /// </summary>
    internal bool ManualResetCompletionEvent { get; init; } = true;

    /// <summary>Linux: how io_uring delivers completions (DEFER_TASKRUN by default, with fallbacks for older kernels).</summary>
    internal UringSetup LinuxSetup { get; init; } = UringSetup.Deferred;

    internal RingPoolOptions Validated()
    {
        if (Depth < 1 || Depth > 32768)
            throw new ArgumentOutOfRangeException(nameof(Depth));
        if (BufferSize < 4096 || (BufferSize & 4095) != 0)
            throw new ArgumentOutOfRangeException(nameof(BufferSize), "BufferSize must be a positive multiple of 4096.");
        if (Buffers < 0 || (long)Buffers * BufferSize > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(Buffers));
        if (SpinBeforeSleep < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(SpinBeforeSleep));
        if (QueueLimit < 0)
            throw new ArgumentOutOfRangeException(nameof(QueueLimit));
        int rings = Rings > 0 ? Rings : Math.Clamp(Environment.ProcessorCount, 1, 32);
        return this with { Rings = rings };
    }
}

/// <summary>A snapshot of <see cref="RingPool.GetStatistics"/>.</summary>
public readonly struct RingPoolStatistics
{
    internal RingPoolStatistics(long operations, long direct, long inline, long handedOver, long overruns, long stalls, long submissions, long sleeps,
        long byCallers, long refused, int inFlight, int waiting)
    {
        CallerSubmissions = byCallers;
        RefusedOperations = refused;
        InFlight = inFlight;
        Waiting = waiting;
        Operations = operations;
        DirectOperations = direct;
        InlineContinuations = inline;
        HandedOverContinuations = handedOver;
        InlineOverruns = overruns;
        ThreadPoolStalls = stalls;
        Submissions = submissions;
        Sleeps = sleeps;
    }

    /// <summary>Operations completed by the rings.</summary>
    public long Operations { get; }

    /// <summary>Operations among them that a ring ran through a synchronous call, because it had nothing else in flight and they came one after the other (a commit loop, dependent lookups).</summary>
    public long DirectOperations { get; }

    /// <summary>Continuations of callers without a ring context that a ring ran inline (no thread hop).</summary>
    public long InlineContinuations { get; }

    /// <summary>Continuations of such callers that a ring handed to the thread pool instead (its turn budget was spent, or it was paying for an overrun).</summary>
    public long HandedOverContinuations { get; }

    /// <summary>Inline continuations that held a ring for more than 400 µs: CPU-heavy or blocking code. Each one suspends inlining on its ring for 100 times its duration.</summary>
    public long InlineOverruns { get; }

    /// <summary>Times a ring found that the thread pool was not starting the continuations handed to it (starvation), and kept its continuations.</summary>
    public long ThreadPoolStalls { get; }

    /// <summary>Kernel submissions (one syscall each, for any number of operations).</summary>
    public long Submissions { get; }

    /// <summary>Times a ring thread went to sleep because it had nothing to do.</summary>
    public long Sleeps { get; }

    /// <summary>Operations that a caller outside the rings built and submitted itself because its ring was asleep.</summary>
    public long CallerSubmissions { get; }

    /// <summary>Operations refused by <see cref="RingPoolOptions.QueueLimit"/>.</summary>
    public long RefusedOperations { get; }

    /// <summary>Operations in the kernel right now (a gauge, not a counter).</summary>
    public int InFlight { get; }

    /// <summary>Operations waiting for a ring right now: the load beyond what the rings keep in the kernel (a gauge).</summary>
    public int Waiting { get; }
}

/// <summary>
/// The executor behind every <see cref="RingFile"/>: a few dedicated threads, each owning one kernel
/// I/O ring (the Windows I/O ring, or io_uring on Linux). Code that runs on a ring thread (<see cref="Run{T}(Func{ValueTask{T}})"/>) issues its I/O
/// straight into the ring and resumes inline when it completes: no thread hop, no allocation.
/// </summary>
public sealed class RingPool : IAsyncDisposable
{
    private static RingPool? s_shared;

    private readonly RingThread[] _rings;
    private int _nextRing = -1;
    private int _disposed;

    [ThreadStatic]
    private static RingPool? t_lastPool;

    [ThreadStatic]
    private static RingThread? t_lastRing;

    public RingPool(RingPoolOptions? options = null)
    {
        IoRingPlatform.ThrowIfUnsupported();
        Options = (options ?? new RingPoolOptions()).Validated();
        _rings = new RingThread[Options.Rings];
        try
        {
            for (int i = 0; i < _rings.Length; i++)
            {
                nint mask = Options.PinThreads ? CpuTopology.FirstLogicalOfCore(i) : 0;
                _rings[i] = new RingThread(this, i, Options, mask);
            }
        }
        catch
        {
            foreach (RingThread? ring in _rings)
                ring?.Stop();
            throw;
        }

        foreach (RingThread ring in _rings)
            ring.Start();
    }

    /// <summary>A process-wide pool with default options, created on first use.</summary>
    public static RingPool Shared
    {
        get
        {
            RingPool? pool = Volatile.Read(ref s_shared);
            if (pool is not null)
                return pool;
            pool = new RingPool();
            RingPool? existing = Interlocked.CompareExchange(ref s_shared, pool, null);
            if (existing is not null)
            {
                _ = pool.DisposeAsync();
                return existing;
            }

            return pool;
        }
    }

    public RingPoolOptions Options { get; }

    public int RingCount => _rings.Length;

    public static bool IsSupported => IoRingPlatform.IsSupported;

    public static IoRingCapabilities Capabilities => IoRingPlatform.Capabilities;

    /// <summary>True when the calling code runs on a ring thread (of any pool).</summary>
    public static bool IsOnRingThread => RingThread.Current is not null;

    internal RingThread[] Rings => _rings;

    internal string DebugState => string.Join(Environment.NewLine, _rings.Select(r => r.DebugState));

    /// <summary>Runs <paramref name="body"/> on a ring thread: its I/O is issued directly and resumes inline.</summary>
    public Task<T> Run<T>(Func<ValueTask<T>> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        var item = new RunItem<T>(body);
        NextRing().Post(item);
        return item.Task;
    }

    /// <inheritdoc cref="Run{T}(Func{ValueTask{T}})"/>
    public Task Run(Func<ValueTask> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        return Run<bool>(async () =>
        {
            await body();
            return true;
        });
    }

    /// <summary>Runs one body per ring, concurrently, each on its own ring thread (index = ring number).</summary>
    public Task ForEachRing(Func<int, ValueTask> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        var tasks = new Task[_rings.Length];
        for (int i = 0; i < _rings.Length; i++)
        {
            int index = i;
            var item = new RunItem<bool>(async () =>
            {
                await body(index);
                return true;
            });
            _rings[i].Post(item);
            tasks[i] = item.Task;
        }

        return Task.WhenAll(tasks);
    }

    /// <summary>The ring an operation goes to: the current ring when called from one, otherwise a ring bound to the calling thread.</summary>
    internal RingThread RingForCaller()
    {
        RingThread? current = RingThread.Current;
        if (current is not null && current.Pool == this)
            return current;
        switch (Options.ExternalRouting)
        {
            case ExternalRouting.Processor:
                return _rings[(uint)Thread.GetCurrentProcessorId() % (uint)_rings.Length];
            case ExternalRouting.RoundRobin:
                return NextRing();
        }

        if (t_lastPool == this)
            return t_lastRing!;
        RingThread ring = NextRing();
        t_lastPool = this;
        t_lastRing = ring;
        return ring;
    }

    // Windows of the default shape are kept for the next scan: their pages are already faulted in.
    private readonly System.Collections.Concurrent.ConcurrentQueue<ScanWindow> _scanWindows = new();
    private int _scanWindowCount;
    private const int CachedScanWindows = 2; // their chunks stay allocated: up to 20 MiB each after a fast scan

    internal ScanWindow RentScanWindow(int chunks)
    {
        if (_scanWindows.TryDequeue(out ScanWindow? cached))
        {
            Interlocked.Decrement(ref _scanWindowCount);
            if (cached.Count >= chunks)
                return cached;
            cached.Free();
        }

        return new ScanWindow(chunks);
    }

    internal void ReturnScanWindow(ScanWindow window)
    {
        bool cacheable = Volatile.Read(ref _disposed) == 0;
        if (cacheable)
        {
            if (Interlocked.Increment(ref _scanWindowCount) <= CachedScanWindows)
            {
                _scanWindows.Enqueue(window);
                return;
            }

            Interlocked.Decrement(ref _scanWindowCount);
        }

        window.Free();
    }

    internal RingThread NextRing() => _rings[(int)((uint)Interlocked.Increment(ref _nextRing) % (uint)_rings.Length)];

    /// <summary>
    /// Operations waiting for a ring right now, beyond what the rings keep in the kernel: 0 when the pool keeps
    /// up. Cheap enough to read before every request: an application that sheds load when this grows never
    /// pays for a <see cref="RingOverloadedException"/>.
    /// </summary>
    public int Waiting
    {
        get
        {
            int waiting = 0;
            foreach (RingThread ring in _rings)
                waiting += ring.Waiting;
            return waiting;
        }
    }

    /// <summary>
    /// Counters since the pool started, summed over its rings. Reading them costs nothing to the rings: use
    /// them to see how an application's code meets the rings (how many continuations ran on ring threads,
    /// how many went to the thread pool, whether some held a ring too long).
    /// </summary>
    public RingPoolStatistics GetStatistics()
    {
        long operations = 0, direct = 0, inline = 0, handedOver = 0, overruns = 0, stalls = 0, submissions = 0, sleeps = 0, byCallers = 0, refused = 0;
        int inFlight = 0, waiting = 0;
        foreach (RingThread ring in _rings)
        {
            operations += Volatile.Read(ref ring.Completions);
            direct += Volatile.Read(ref ring.DirectOps);
            inline += Volatile.Read(ref ring.Inlined);
            handedOver += Volatile.Read(ref ring.Shed);
            overruns += Volatile.Read(ref ring.InlineOverruns);
            stalls += Volatile.Read(ref ring.PoolStalls);
            submissions += Volatile.Read(ref ring.Submits);
            sleeps += Volatile.Read(ref ring.Sleeps);
            byCallers += Volatile.Read(ref ring.CallerSubmits);
            refused += Volatile.Read(ref ring.Refused);
            inFlight += ring.InFlight;
            waiting += ring.Waiting;
        }

        return new RingPoolStatistics(operations, direct, inline, handedOver, overruns, stalls, submissions, sleeps, byCallers, refused, inFlight, waiting);
    }

    /// <summary>Total cycles consumed by the ring threads (kernel time on their behalf included). Linux: nanoseconds of CPU time.</summary>
    public ulong RingCycles
    {
        get
        {
            ulong total = 0;
            foreach (RingThread ring in _rings)
                total += ring.CycleTime;
            return total;
        }
    }

    /// <summary>Stops the rings once their pending work has completed. Leases must be disposed before.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        foreach (RingThread ring in _rings)
            ring.Stop();
        foreach (RingThread ring in _rings)
            await ring.Exited.ConfigureAwait(false);
        while (_scanWindows.TryDequeue(out ScanWindow? window))
            window.Free();
        if (s_shared == this)
            Interlocked.CompareExchange(ref s_shared, null, this);
    }
}
