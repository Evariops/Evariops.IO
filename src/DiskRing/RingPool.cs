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
    /// <summary>On the thread pool (safe default: user code never runs on a ring thread unless asked).</summary>
    ThreadPool,

    /// <summary>
    /// Inline on the ring thread: the async flow moves onto the ring and its next operations are issued
    /// directly. Faster, but that code must never block.
    /// </summary>
    Inline,
}

public sealed record RingPoolOptions
{
    /// <summary>Number of rings, one dedicated thread each. Default: 4 (capped by the number of physical cores).</summary>
    public int Rings { get; init; }

    /// <summary>Maximum operations in flight per ring. Default 128.</summary>
    public int Depth { get; init; } = 128;

    /// <summary>Size of each ring-owned buffer, the unit of <see cref="RingFile.ReadAsync(long, int, CancellationToken)"/> and scans. Default 128 KiB.</summary>
    public int BufferSize { get; init; } = 128 * 1024;

    /// <summary>Ring-owned buffers per ring (pinned and registered with the kernel). Default 32.</summary>
    public int Buffers { get; init; } = 32;

    /// <summary>
    /// How long an idle ring keeps polling its completion queue before sleeping (default: never).
    /// Trades CPU for latency: measured on one NVMe, 2 ms of spin took QD1 reads from p50/p99 63/97 µs to
    /// 54/73 µs, at three times the CPU per read.
    /// </summary>
    public TimeSpan SpinBeforeSleep { get; init; }

    // ---- Internal knobs: measured without a gain worth an API (see docs/experiments.md), kept for experiments ----

    /// <summary>Pin each ring thread to its own physical core (C-1: -4.5 % on 16 rings).</summary>
    internal bool PinThreads { get; init; }

    internal ThreadPriority Priority { get; init; } = ThreadPriority.Normal;

    /// <summary>A-5: resuming external awaiters inline saved only 14 %.</summary>
    internal ExternalContinuations ExternalContinuations { get; init; } = ExternalContinuations.ThreadPool;

    /// <summary>A-8: which ring serves callers outside the pool.</summary>
    internal ExternalRouting ExternalRouting { get; init; } = ExternalRouting.Thread;

    /// <summary>X-4: batched waits made no measurable difference.</summary>
    internal RingWaitMode WaitMode { get; init; } = RingWaitMode.Events;

    /// <summary>Operations built in a turn that trigger an early submission. 0 = Depth / 4.</summary>
    internal int SubmitBatch { get; init; }

    /// <summary>K-3: registered buffers vs raw pointers made no measurable difference.</summary>
    internal bool RegisterBuffers { get; init; } = true;

    /// <summary>K-6: IORING_CREATE_SKIP_BUILDER_PARAM_CHECKS made no measurable difference.</summary>
    internal bool SkipBuilderChecks { get; init; }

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
        int rings = Rings > 0 ? Rings : Math.Max(1, Math.Min(4, CpuTopology.PhysicalCores.Length));
        return this with { Rings = rings };
    }
}

/// <summary>
/// The executor behind every <see cref="RingFile"/>: a few dedicated threads, each owning one Windows
/// I/O ring. Code that runs on a ring thread (<see cref="Run{T}(Func{ValueTask{T}})"/>) issues its I/O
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

    internal RingThread NextRing() => _rings[(int)((uint)Interlocked.Increment(ref _nextRing) % (uint)_rings.Length)];

    /// <summary>Total cycles consumed by the ring threads (kernel time on their behalf included).</summary>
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
        if (s_shared == this)
            Interlocked.CompareExchange(ref s_shared, null, this);
    }
}
