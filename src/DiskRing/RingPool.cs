using System.Diagnostics;
using System.Runtime.InteropServices;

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

/// <summary>What drives the rings on Linux.</summary>
internal enum LinuxBackend
{
    /// <summary>io_uring, or worker threads when this process cannot use it (default).</summary>
    IoUring,

    /// <summary>Blocking system calls on worker threads, whatever the kernel offers (tests, comparisons).</summary>
    Threads,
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
    /// <summary>
    /// Always on the thread pool (its high-priority queue, like the I/O completions of .NET); on a thread of the
    /// library while the pool is starved and starts nothing (<see cref="PoolContinuations"/>), never on a ring.
    /// </summary>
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
    /// How long an idle ring keeps polling its completion queue before sleeping, whatever it has in flight
    /// (default: zero, the ring decides by itself). Trades CPU for latency: measured on one NVMe, 2 ms of spin took
    /// QD1 reads from p50/p99 63/97 µs to 54/73 µs, at three times the CPU per read. A ring asked to spin no longer
    /// runs solo operations as blocking calls (that would block it where it is meant to poll).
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

    /// <summary>Linux: how io_uring delivers completions (DEFER_TASKRUN; the other setups are for experiments).</summary>
    internal UringSetup LinuxSetup { get; init; } = UringSetup.Deferred;

    /// <summary>Linux: io_uring (default, worker threads when unavailable), or worker threads whatever the kernel offers.</summary>
    internal LinuxBackend LinuxBackend { get; init; }

    /// <summary>
    /// P1: external callers are routed to as many rings as the load needs, not to all of them, so that each active
    /// ring has several operations to batch instead of one ring per caller sleeping after each operation. Measured
    /// on Linux: 16 callers on 2 rings, same throughput as on 16 at a fifth of the CPU per operation.
    /// </summary>
    internal bool AdaptiveRings { get; init; } = OperatingSystem.IsLinux();

    /// <summary>P1: operations in flight or waiting per active ring (measured: 8 per ring kept the throughput of 16 rings at a half to a fifth of the CPU).</summary>
    internal int RingFlows { get; init; } = 8;

    /// <summary>P1: active rings busier than this on average (working, not waiting): twice as many.</summary>
    internal double RingGrowBusy { get; init; } = 0.75;

    /// <summary>
    /// P2: a ring with several operations in flight polls for about as long as its next event usually takes, when
    /// that is at most this long (a fast device); a slower one sleeps. Only while the pool keeps rings in reserve
    /// (<see cref="AdaptiveRings"/>): under full load the processors are better spent on continuations. Zero: never.
    /// </summary>
    internal TimeSpan AdaptiveSpinLimit { get; init; } = OperatingSystem.IsLinux() ? TimeSpan.FromMicroseconds(200) : TimeSpan.Zero;

    /// <summary>
    /// P9 (Linux 6.12+): under load, with nothing posted, a ring asks the kernel to wake it once a quarter of what is
    /// in flight has completed, or after this long with whatever has. Zero: wake on the first completion.
    /// </summary>
    internal TimeSpan MinWait { get; init; }

    /// <summary>
    /// B4: each ring opens its own descriptor of a file (no reference count shared between rings). Off: measured on
    /// Linux, one descriptor shared by every ring did as well (256 readers 991K vs 862K reads/s, 256 writers 933K vs
    /// 908K) without an open per ring and file.
    /// </summary>
    internal bool LinuxDescriptorPerRing { get; init; }

    /// <summary>P10: io-wq workers a ring may have for requests the kernel cannot issue without blocking (fsync...). 0: kernel default.</summary>
    internal int IoWorkersPerRing { get; init; } = 16;

    /// <summary>P4 (Linux): writers extend the file ahead of their writes (see <see cref="RingWriter"/>).</summary>
    internal bool WriterExtendAhead { get; init; } = true;

    /// <summary>P5 (Linux): a ring submits in the same system call as it sleeps, instead of submitting first.</summary>
    internal bool LinuxSleepSubmits { get; init; } = true;

    /// <summary>P10 (Linux): a ring's wait ends after a second at most (a lost wake-up cannot hang it).</summary>
    internal bool LinuxWaitTimeout { get; init; } = true;

    /// <summary>P6 (Linux): other threads wake a ring through a multishot poll on its eventfd (otherwise a read re-armed after each wake-up).</summary>
    internal bool LinuxMultishotWake { get; init; } = true;

    /// <summary>P7 (Linux): the ring's descriptor is registered with its thread (IORING_ENTER_REGISTERED_RING).</summary>
    internal bool LinuxRegisterRing { get; init; } = true;

    /// <summary>
    /// Flushes of a file issued while one is in flight share the next one (one flush for all of them,
    /// started when the running one ends). Flushes after preceding operations or with a cancellable token are not shared.
    /// Windows only by default: NTFS serializes concurrent flushes (64 committers, write + flush: 79K -> 279K/s);
    /// XFS already merges concurrent fsyncs into one log write, and sharing serialized them (64 committers: 294K -> 164K/s).
    /// </summary>
    internal bool ShareFlushes { get; init; } = !OperatingSystem.IsLinux();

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
        if (AdaptiveSpinLimit < TimeSpan.Zero || MinWait < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(AdaptiveSpinLimit));
        if (RingFlows < 1 || RingGrowBusy is <= 0 or > 1)
            throw new ArgumentOutOfRangeException(nameof(RingFlows));
        int rings = Rings > 0 ? Rings : Math.Clamp(Environment.ProcessorCount, 1, 32);
        return this with { Rings = rings };
    }
}

/// <summary>A snapshot of <see cref="RingPool.GetStatistics"/>.</summary>
public readonly struct RingPoolStatistics
{
    internal RingPoolStatistics(long operations, long direct, long inline, long handedOver, long overruns, long stalls, long submissions, long sleeps,
        long refused, int inFlight, int waiting, long kernelCalls, long wakeups, long waitTimeouts, int activeRings)
    {
        KernelCalls = kernelCalls;
        Wakeups = wakeups;
        WaitTimeouts = waitTimeouts;
        ActiveRings = activeRings;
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

    /// <summary>Operations refused by <see cref="RingPoolOptions.QueueLimit"/>.</summary>
    public long RefusedOperations { get; }

    /// <summary>Operations in the kernel right now (a gauge, not a counter).</summary>
    public int InFlight { get; }

    /// <summary>Operations waiting for a ring right now: the load beyond what the rings keep in the kernel (a gauge).</summary>
    public int Waiting { get; }

    /// <summary>System calls the rings made to submit operations or wait for them (fewer per operation: more batching).</summary>
    public long KernelCalls { get; }

    /// <summary>Wake-ups sent to sleeping rings by other threads (one system call each).</summary>
    public long Wakeups { get; }

    /// <summary>
    /// Waits with operations in flight that ended on their one-second safety timeout: should stay at zero. A count
    /// here means an operation slower than a second, or a lost wake-up (Linux 7.2 and 7.3 before their fixes).
    /// </summary>
    public long WaitTimeouts { get; }

    /// <summary>Rings that callers outside the pool are routed to right now: fewer than the pool's rings under light load (a gauge).</summary>
    public int ActiveRings { get; }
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
    private int _disposed;

    // P1: callers outside the pool are routed to the first _active rings; the rings themselves adjust it every 20 ms,
    // from the operations in flight and waiting (RingFlows per ring), and from whether the active rings are saturated
    // or hand their callers' continuations over to the thread pool.
    private int _active;
    private readonly bool _adaptiveRings;
    private readonly long _regulationPeriod;
    private long _nextRegulation;
    private int _contended;
    internal long ActiveRingChanges;

    // The state of the regulation, without a lock and without allocating. The published state is never written. A
    // ring that regulates computes the next state into a snapshot of its own, publishes it by CAS, and takes the one
    // it replaced as its own snapshot for next time. Before writing into its snapshot a ring marks it (Seq = -1): a
    // ring still computing from that state (it read it before the swap, then was preempted) sees the mark and drops
    // its work. No ring ever waits for another one.
    private Regulation _regulation;
    private readonly Regulation[] _regulationSnapshots; // one per ring, owned by that ring

    private sealed class Regulation(int rings)
    {
        public long Seq;
        public long Time;
        public readonly long[] Idle = new long[rings];
        public readonly long[] Shed = new long[rings];
        public readonly long[] Completions = new long[rings];
        public readonly long[] Preemptions = new long[rings];
        public long ContendedUntil;
        public double PreemptionRate;
        public double Load;
    }

    [ThreadStatic]
    private static RingPool? t_lastPool;

    [ThreadStatic]
    private static RingThread? t_lastRing;

    // The round-robin cursor: every operation from outside the rings changes it. Alone on its line: next to it, the
    // count of active rings and the time of the next regulation, read by the rings, moved between processors with it.
    private Cursor _nextRing;

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct Cursor
    {
        [FieldOffset(64)] public int Value;
    }

    public RingPool(RingPoolOptions? options = null)
    {
        IoRingPlatform.ThrowIfUnsupported();
        Options = (options ?? new RingPoolOptions()).Validated();
        _nextRing.Value = -1;
        _rings = new RingThread[Options.Rings];
        _scanWindows = new ScanWindow?[Math.Max(2, Options.Rings)];
        _active = _rings.Length;
        _adaptiveRings = Options.AdaptiveRings && _rings.Length > 1;
        _regulationPeriod = Stopwatch.Frequency / 50;
        _regulation = new Regulation(_rings.Length) { Time = Stopwatch.GetTimestamp() };
        _regulationSnapshots = new Regulation[_rings.Length];
        for (int i = 0; i < _rings.Length; i++)
            _regulationSnapshots[i] = new Regulation(_rings.Length);
        _nextRegulation = _regulation.Time + _regulationPeriod;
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

    /// <summary>
    /// What drives the rings: <c>IoRing</c> on Windows; on Linux <c>io_uring (...)</c> with its setup, or
    /// <c>threads (io_uring unavailable: why)</c> when this process cannot use io_uring (see <see cref="IoRingCapabilities.IsEmulated"/>).
    /// </summary>
    public string Backend => string.Join("; ", _rings.GroupBy(r => r.Backend).Select(g => g.Count() == _rings.Length ? g.Key : $"{g.Count()} rings: {g.Key}"));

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

    /// <summary>
    /// The ring an operation goes to: the current ring when called from one, otherwise one of the active rings.
    /// A flow that resumed inline on a ring the pool no longer routes to (no ring context: an external flow, not
    /// code that lives on that ring) moves to an active ring with its next operation.
    /// </summary>
    internal RingThread RingForCaller()
    {
        RingThread? current = RingThread.Current;
        if (current is not null && current.Pool == this
            && (current.Index < Volatile.Read(ref _active) || SynchronizationContext.Current is RingSynchronizationContext))
            return current;
        switch (Options.ExternalRouting)
        {
            case ExternalRouting.Processor:
                return _rings[(uint)Thread.GetCurrentProcessorId() % (uint)Volatile.Read(ref _active)];
            case ExternalRouting.RoundRobin:
                return NextRing();
        }

        if (t_lastPool == this && t_lastRing!.Index < Volatile.Read(ref _active))
            return t_lastRing!;
        RingThread ring = NextRing();
        t_lastPool = this;
        t_lastRing = ring;
        return ring;
    }

    /// <summary>
    /// Whether callers are routed to fewer rings than the pool has and the ring threads are not preempted: the load
    /// leaves processors to spare, a ring may spin (P2).
    /// </summary>
    internal bool HasSpareRings => Volatile.Read(ref _active) < _rings.Length && Volatile.Read(ref _contended) == 0;

    /// <summary>Diagnostics: whether the last regulation found the processors contended.</summary>
    internal bool Contended => Volatile.Read(ref _contended) != 0;

    /// <summary>Ring thread <paramref name="ring"/>, often: adjusts the number of active rings once per period (P1).</summary>
    internal void MaybeRegulate(long now, int ring)
    {
        if (!_adaptiveRings || now < Volatile.Read(ref _nextRegulation))
            return;
        Regulation previous = Volatile.Read(ref _regulation);
        long seq = Volatile.Read(ref previous.Seq);
        if (seq < 0 || now - previous.Time < _regulationPeriod)
            return;
        Regulate(previous, seq, now, ring);
    }

    /// <summary>
    /// The active rings follow the load: one per <see cref="RingPoolOptions.RingFlows"/> operations in flight or
    /// waiting (a moving average), so that a ring batches several of them instead of sleeping after each one.
    /// Twice as many when the active rings are saturated (they work more than <see cref="RingPoolOptions.RingGrowBusy"/>
    /// of the time: waiting for the device, sleeping and spinning are not work) or hand more than an eighth of
    /// their callers' continuations over to the thread pool (their inline budget is too small for them). Never
    /// more than one ring fewer per period.
    /// </summary>
    private void Regulate(Regulation previous, long seq, long now, int ring)
    {
        long window = now - previous.Time;
        if (window <= 0)
            return;
        Regulation state = _regulationSnapshots[ring];
        Interlocked.Exchange(ref state.Seq, -1); // a ring still computing from it (it was published) drops its work
        state.Time = now;
        int active = Volatile.Read(ref _active);
        double busy = 0;
        long load = 0, shed = 0, completions = 0, preempted = 0;
        for (int i = 0; i < _rings.Length; i++)
        {
            RingThread r = _rings[i];
            long idle = r.IdleTicksAt(now);
            long preemptions = r.Preemptions;
            if (i < active)
            {
                busy += Math.Clamp(1 - (double)(idle - previous.Idle[i]) / window, 0, 1);
                preempted += preemptions - previous.Preemptions[i];
            }

            state.Idle[i] = idle;
            state.Preemptions[i] = preemptions;
            load += r.InFlight + r.Waiting;
            long s = Volatile.Read(ref r.Shed), c = Volatile.Read(ref r.Completions);
            shed += s - previous.Shed[i];
            completions += c - previous.Completions[i];
            state.Shed[i] = s;
            state.Completions[i] = c;
        }

        busy /= active;
        state.Load = (previous.Load * 3 + load) / 4;
        int next = Math.Clamp((int)Math.Ceiling(state.Load / Options.RingFlows), 1, _rings.Length);
        if (busy > Options.RingGrowBusy || (completions >= 64 && shed * 8 > completions))
            next = Math.Max(next, Math.Min(_rings.Length, active * 2));

        // The active ring threads are preempted (a busy application, threads blocked on each read): the processors
        // are contended, each ring thread is a share of them. Every ring, and no spin, for at least a second.
        // Measured per ring and 20 ms: 4.6 next to a busy thread pool, 31 with 64 blocking threads; 0.4 to 1.1 with
        // 16 writers or 64 to 256 callers, which do not want more rings. A moving average: a burst of kernel
        // workers (write completions) on a few rings is not contention.
        state.PreemptionRate = (previous.PreemptionRate * 3 + (double)preempted / active) / 4;
        state.ContendedUntil = state.PreemptionRate >= 2 ? now + Stopwatch.Frequency : previous.ContendedUntil;
        bool contended = now < state.ContendedUntil;
        if (contended)
            next = _rings.Length;
        if (next < active)
        {
            // One ring fewer, and only if the others would stay well below saturation: under CPU contention
            // (a busy application) each ring thread is a share of the processors, and taking one away costs throughput.
            next = busy * active / (active - 1) < Options.RingGrowBusy * 0.8 ? active - 1 : active;
        }

        // Dropped if the previous state was rewritten while we read it (its new owner marked it), or if another ring
        // published first. Otherwise published, and the previous state is this ring's snapshot from now on.
        Interlocked.MemoryBarrier();
        if (Volatile.Read(ref previous.Seq) != seq)
            return;
        Volatile.Write(ref state.Seq, seq + 1);
        if (Interlocked.CompareExchange(ref _regulation, state, previous) != previous)
            return;
        _regulationSnapshots[ring] = previous;
        Volatile.Write(ref _contended, contended ? 1 : 0);
        Volatile.Write(ref _nextRegulation, now + _regulationPeriod);
        if (next != active)
        {
            Volatile.Write(ref _active, next);
            Interlocked.Increment(ref ActiveRingChanges);
        }
    }

    // Windows are kept for the next scans: their pages are already faulted in, and allocating and faulting in a window
    // costs a short scan more than its reads. One slot per ring (a scan rents and returns its window on its ring: each
    // ring looks at its own slot first), each taken and filled by an atomic exchange. Their chunks stay allocated, so
    // what is kept is bounded in bytes: two windows of a fast scan (20 MiB each), as when there were two slots, or about
    // thirty of short scans. With two slots, sixteen scans at once allocated a window each, and a file of 1 MiB cost
    // twice the CPU of .NET.
    private const long ScanCacheBytes = 40L << 20;
    private readonly ScanWindow?[] _scanWindows;
    private long _scanCacheBytes;

    private int ScanSlotHint => RingThread.Current is { } ring && ring.Pool == this ? ring.Index : 0;

    internal ScanWindow RentScanWindow(int chunks)
    {
        ScanWindow?[] slots = _scanWindows;
        int start = ScanSlotHint;
        for (int k = 0; k < slots.Length; k++)
        {
            int i = (start + k) % slots.Length;
            if (Volatile.Read(ref slots[i]) is null)
                continue;
            ScanWindow? cached = Interlocked.Exchange(ref slots[i], null);
            if (cached is null)
                continue;
            Interlocked.Add(ref _scanCacheBytes, -cached.Bytes);
            if (cached.Count >= chunks)
                return cached;
            cached.Free();
        }

        return new ScanWindow(chunks);
    }

    internal void ReturnScanWindow(ScanWindow window)
    {
        if (Volatile.Read(ref _disposed) == 0)
        {
            long bytes = window.Bytes;
            if (Interlocked.Add(ref _scanCacheBytes, bytes) <= ScanCacheBytes)
            {
                ScanWindow?[] slots = _scanWindows;
                int start = ScanSlotHint;
                for (int k = 0; k < slots.Length; k++)
                {
                    int i = (start + k) % slots.Length;
                    if (Interlocked.CompareExchange(ref slots[i], window, null) is not null)
                        continue;
                    // Against DisposeAsync emptying the slots meanwhile: the slot is set (a full fence) before _disposed
                    // is read again; DisposeAsync sets _disposed before it empties them.
                    if (Volatile.Read(ref _disposed) != 0 && Interlocked.CompareExchange(ref slots[i], null, window) == window)
                        window.Free();
                    return;
                }
            }

            Interlocked.Add(ref _scanCacheBytes, -bytes); // over the budget, or every slot taken
        }

        window.Free();
    }

    /// <summary>
    /// The next active ring, round robin over every caller. A cursor per calling thread (P6, no shared counter) was
    /// measured and dropped: each thread spreads its own operations evenly, but flows started by a few threads land
    /// unevenly on the rings, and the busiest ring sets the pace.
    /// </summary>
    internal RingThread NextRing() => _rings[(int)((uint)Interlocked.Increment(ref _nextRing.Value) % (uint)Volatile.Read(ref _active))];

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
        long operations = 0, direct = 0, inline = 0, handedOver = 0, overruns = 0, stalls = 0, submissions = 0, sleeps = 0, refused = 0;
        long kernelCalls = 0, wakeups = 0, timeouts = 0;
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
            refused += ring.Refused;
            kernelCalls += ring.KernelCalls;
            wakeups += ring.WakesSent;
            timeouts += ring.WaitTimeouts;
            inFlight += ring.InFlight;
            waiting += ring.Waiting;
        }

        return new RingPoolStatistics(operations, direct, inline, handedOver, overruns, stalls, submissions, sleeps, refused, inFlight, waiting,
            kernelCalls, wakeups, timeouts, Volatile.Read(ref _active));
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
        for (int i = 0; i < _scanWindows.Length; i++)
            Interlocked.Exchange(ref _scanWindows[i], null)?.Free();
        if (s_shared == this)
            Interlocked.CompareExchange(ref s_shared, null, this);
    }
}
