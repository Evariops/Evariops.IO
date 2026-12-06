using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings;

/// <summary>What drives the rings on Linux.</summary>
internal enum LinuxBackend
{
    /// <summary>io_uring, or worker threads when this process cannot use it (default).</summary>
    IoUring,

    /// <summary>Blocking system calls on worker threads, whatever the kernel offers (tests, comparisons).</summary>
    Threads,
}

/// <summary>Where the awaiter of an operation started outside the pool resumes.</summary>
internal enum ExternalContinuations
{
    /// <summary>
    /// Always on the thread pool (its high-priority queue, like the I/O completions of .NET); on a thread of the
    /// library while the pool is starved and starts nothing (<see cref="PoolContinuations"/>), never on a ring: the
    /// strict isolation, public as <see cref="RingPoolOptions.ResumeOnThreadPool"/>.
    /// </summary>
    ThreadPool,

    /// <summary>
    /// Always inline on the ring thread, under the ring's context: the async flow moves onto the ring and
    /// stays there. Fastest, but that code must never block. For measurements only.
    /// </summary>
    Inline,

    /// <summary>
    /// Inline on the ring thread while the ring has time for it, on the thread pool otherwise (the default; the backoff
    /// by method for code that blocks, the debt on busy rings and the containment of a held ring protect the others).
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

/// <summary>Options of a <see cref="RingPool"/>. The defaults were chosen by measurement: change them for a reason you measured.</summary>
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
    /// Where ordinary code resumes after it awaits an operation. Default false: on the ring that completed the operation,
    /// without a thread hop, while it is short; code that blocks or computes for long is moved to the thread pool and
    /// reported, after it held that ring once (docs/guide.md, "Where your code runs"). True: always on the thread pool,
    /// as .NET's own file I/O does. No caller can then delay another, and code that waits synchronously for an operation
    /// of this pool cannot deadlock a ring; each completion costs a thread hop: measured, 29 % fewer reads at 256 callers
    /// on Windows (NVMe), 14 % to 18 % on Linux, about 40 % at 16 callers on a device that answers at once. For code
    /// after its awaits that the application does not control, or a latency that must not depend on the neighbours.
    /// Code started with <see cref="RingPool.Run{T}(Func{ValueTask{T}})"/> always resumes on its ring.
    /// </summary>
    public bool ResumeOnThreadPool { get; init; }

    // ---- Internal options: the measured defaults, kept adjustable for the tests and the benchmark (docs/design.md) ---

    /// <summary>
    /// Ring threads run above normal priority: they sleep most of the time and must run promptly when an
    /// application saturates the processors (64 callers next to a busy thread pool: 716K vs 601K reads/s;
    /// 50 µs of CPU per block: p99 of 3.3 vs 8.5 ms; no difference on an idle machine).
    /// </summary>
    internal ThreadPriority Priority { get; init; } = ThreadPriority.AboveNormal;

    /// <summary>
    /// Where awaiters without a ring context resume. Default <see cref="ExternalContinuations.Adaptive"/>: on the service
    /// ring that completed the operation while the continuation is short (100 µs of the ring's time per turn), on the
    /// thread pool after one held the ring longer. Measured against <see cref="ExternalContinuations.ThreadPool"/> (the
    /// hand-off, a ring that runs no code it did not admit): the same with 1 to 16 callers on a real disk, 1.01M against
    /// 725K reads/s with 256 callers (Windows), 12.7M against 4M on a device that answers at once (Linux). The hand-off
    /// stays as the strict isolation: no caller can delay another, and ordinary code that waits synchronously for its own
    /// pool cannot deadlock a ring (docs/spec-ring-code.md).
    /// </summary>
    internal ExternalContinuations ExternalContinuations { get; init; } = ExternalContinuations.Adaptive;

    /// <summary>
    /// Direct I/O: a ring that has nothing in flight and receives single operations one after the other (a commit
    /// loop, dependent lookups) runs them with a synchronous call instead of a round trip through the I/O ring:
    /// the thread is woken by the kernel inside the call, like a thread blocked in WriteFile.
    /// </summary>
    internal bool DirectIo { get; init; } = true;

    /// <summary>
    /// Direct calls of ordinary code (<see cref="DirectIo"/>): a caller that is not on a ring makes the synchronous call
    /// on its own thread; service rings make none. The ring is never held by a device, and the result needs no thread
    /// hop: with 1 and 16 callers, 10.8-11.0K and 171-174K reads/s at 26-30 and 18-20 µs per read, against 9.1-9.4K
    /// and 137-141K at 68-72 and 40-44 µs when the ring makes the call and hands the continuation over. Code that lives
    /// on a ring makes the call on its ring's thread.
    /// </summary>
    internal bool CallerDirect { get; init; } = true;

    /// <summary>
    /// Each ring registers its buffers with the kernel when it starts (pinned once, instead of for every operation that
    /// reads into them), and on Linux the RingMemory blocks its operations use. A ring whose registration is refused
    /// (locked memory) does without. Internal: on by default, off for A/B measurements.
    /// </summary>
    internal bool RegisteredBuffers { get; init; } = true;

    /// <summary>
    /// Ordinary code resumed inline on a service ring issues its next operation on that ring, unless the ring already has
    /// this many operations in flight, built or waiting and the next ring of its own round robin has less than a quarter of
    /// that (RingPool.Spill): then there. Windows only by default (4): one flow with 32 reads in flight on the NVMe drive,
    /// 136K -> 218K reads/s (writes 122K -> 182K), 16 such flows 0.25M-0.35M -> 0.78M; 256 callers 2 % to 3 % fewer.
    /// Linux: a post costs more than the kernel's work on an operation (one flow at QD32 fell from 1.3M to 0.5M): 0.
    /// 0: never. Internal: for A/B measurements.
    /// </summary>
    internal int SpillOps { get; init; } = OperatingSystem.IsWindows() ? 4 : 0;

    /// <summary>
    /// Windows: a direct call of a ring is issued overlapped and polled this long before it waits on an event (RingThread.
    /// DirectPolled), instead of a synchronous call that sleeps in the kernel. Zero: synchronous. Internal: for A/B.
    /// </summary>
    internal TimeSpan DirectPoll { get; init; } = OperatingSystem.IsWindows() ? TimeSpan.FromMicroseconds(200) : TimeSpan.Zero;

    /// <summary>Bytes a scan keeps in flight ahead of its consumer (between 4 and 32 requests, whatever the chunk size).</summary>
    internal int ScanReadAhead { get; init; } = 8 << 20;

    /// <summary>Time a ring spends per turn in inline continuations of callers that are not bound to it (Adaptive).</summary>
    internal TimeSpan InlineBudget { get; init; } = TimeSpan.FromMicroseconds(100);

    /// <summary>
    /// Adaptive: on a dense ring (<see cref="InlineDenseOps"/>), a continuation longer than the budget but short of an
    /// overrun suspends inlining on that ring for this many times its excess over the budget. Code that computes 150 to
    /// 400 µs after each await was neither suspended nor counted: on 4 rings of 17 flows each, 4 such flows held their
    /// rings at every turn, and the 64 others read 193K to 218K blocks per second at 300 µs (thread-pool resumption 543K
    /// to 553K); now 440K to 490K, and 440K to 456K at 150 µs (286K before). 0: never. Internal: for A/B measurements.
    /// </summary>
    internal int InlineDebtFactor { get; init; } = 100;

    /// <summary>
    /// Adaptive: the debt applies on a ring with more operations than this in flight or to submit, which wait behind a long
    /// continuation. With a threshold of 12, the same load on 16 rings lost 9 % of its reads (backoffs handed over flows
    /// that waited for nobody); with 16, nothing changed there, nor under a healthy load.
    /// </summary>
    internal int InlineDenseOps { get; init; } = 16;

    /// <summary>
    /// Adaptive: the backoff after an overrun is the faulty async method's, on every ring (<see cref="FaultyCode"/>), rather
    /// than the ring's for everyone's code. Internal: on by default, off for A/B measurements.
    /// </summary>
    internal bool HandOffFaultyCode { get; init; } = true;

    /// <summary>Operations built in a turn that trigger an early submission. 0 = Depth / 2 (32 and 128 measured the same, 4 costs 4 %).</summary>
    internal int SubmitBatch { get; init; }

    /// <summary>Linux: io_uring (default, worker threads when unavailable), or worker threads whatever the kernel offers.</summary>
    internal LinuxBackend LinuxBackend { get; init; }

    /// <summary>
    /// Adaptive rings: external callers are routed to as many rings as the load needs, not to all of them, so that
    /// each active ring has several operations to batch instead of one ring per caller sleeping after each
    /// operation. Measured on Linux: 16 callers on 2 rings, same throughput as on 16 at a fifth of the CPU per
    /// operation. On Windows light load is already served by direct calls, and it brought nothing.
    /// </summary>
    internal bool AdaptiveRings { get; init; } = OperatingSystem.IsLinux();

    /// <summary>Adaptive rings: operations in flight or waiting per active ring (8 per ring kept the throughput of 16 rings at a half to a fifth of the CPU).</summary>
    internal int RingFlows { get; init; } = 8;

    /// <summary>Adaptive rings: active rings busier than this on average (working, not waiting): twice as many.</summary>
    internal double RingGrowBusy { get; init; } = 0.75;

    /// <summary>
    /// Adaptive rings, Linux: how busy a ring is comes from its thread's CPU time too (less the time it polled for work),
    /// not only from the time it did not wait for work. With io_uring the ring submits and completes in the call it sleeps
    /// in, and the kernel's share is most of an operation's cost on a fast device; a direct call counted as a wait for the
    /// device. By the time alone, two rings at their ceiling seemed half idle: 16 callers on a device without latency
    /// read 2.5M blocks per second on 2 rings; with the CPU time, 7.0M to 7.4M on 16 rings (thread-pool resumption: 3.3M
    /// to 4.0M, for 1.7 times the CPU per operation). Nothing changed at 50 µs. The time is read by the ring that
    /// regulates, one system call per ring and period. Internal: on by default, off for A/B measurements.
    /// </summary>
    internal bool RingBusyFromCpu { get; init; } = true;

    /// <summary>
    /// Adaptive spin: a ring with several operations in flight polls for about as long as its next event usually
    /// takes, when that is at most this long (a fast device); a slower one sleeps. Only while the pool keeps rings
    /// in reserve (<see cref="AdaptiveRings"/>): under full load the processors are better spent on continuations.
    /// Zero: never. Linux only: the Windows I/O ring offers no way to look at its completion queue without popping.
    /// </summary>
    internal TimeSpan AdaptiveSpinLimit { get; init; } = OperatingSystem.IsLinux() ? TimeSpan.FromMicroseconds(200) : TimeSpan.Zero;

    /// <summary>Linux: io-wq workers a ring may have for requests the kernel cannot issue without blocking (fsync...). 0: kernel default.</summary>
    internal int IoWorkersPerRing { get; init; } = 16;

    /// <summary>Linux: writers extend the file ahead of their writes (see <see cref="RingWriter"/>).</summary>
    internal bool WriterExtendAhead { get; init; } = true;

    /// <summary>
    /// Flushes of a file issued while one is in flight share the next one (one flush for all of them,
    /// started when the running one ends). Flushes with a cancellable token are not shared.
    /// Windows only by default: NTFS serializes concurrent flushes (write + FlushAsync commits: 16 committers 7.0K -> 9.7K/s,
    /// 64: 11.7K -> 37K/s, 256: 10.4K -> 126K/s);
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
        if (QueueLimit < 0)
            throw new ArgumentOutOfRangeException(nameof(QueueLimit));
        if (AdaptiveSpinLimit < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(AdaptiveSpinLimit));
        if (RingFlows < 1 || RingGrowBusy is <= 0 or > 1)
            throw new ArgumentOutOfRangeException(nameof(RingFlows));
        int rings = Rings > 0 ? Rings : Math.Clamp(Environment.ProcessorCount, 1, 32);
        return ResumeOnThreadPool
            ? this with { Rings = rings, ExternalContinuations = ExternalContinuations.ThreadPool }
            : this with { Rings = rings };
    }
}

/// <summary>A snapshot of <see cref="RingPool.GetStatistics"/>: what the meter publishes (<see cref="RingMetrics"/>), and more.</summary>
internal readonly struct RingPoolStatistics
{
    internal RingPoolStatistics(long operations, long direct, long inline, long handedOver, long overruns, long stalls, long submissions, long sleeps,
        long refused, int inFlight, int waiting, long kernelCalls, long wakeups, long waitTimeouts, int activeRings,
        long holds = 0, double heldMilliseconds = 0, long holdReports = 0, int heldRings = 0)
    {
        RingCodeHolds = holds;
        RingCodeHeldMilliseconds = heldMilliseconds;
        RingCodeHoldReports = holdReports;
        HeldCodeRings = heldRings;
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

    /// <summary>Continuations that a ring handed to the thread pool instead of running them (by default every continuation of code that does not live on a ring).</summary>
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

    /// <summary>Pieces of code that lives on a ring that held their ring for more than 400 µs (they blocked or computed): the ring's other code waited.</summary>
    public long RingCodeHolds { get; }

    /// <summary>The time those pieces held their rings.</summary>
    public double RingCodeHeldMilliseconds { get; }

    /// <summary>Holds of more than 25 ms reported (the event RingCodeHeld of the event source Evariops-IO-Rings), while they lasted or when they ended.</summary>
    public long RingCodeHoldReports { get; }

    /// <summary>Code rings that their code holds right now, for more than 400 µs (a gauge).</summary>
    public int HeldCodeRings { get; }
}

/// <summary>
/// The executor behind every <see cref="RingFile"/>: a few dedicated threads, each owning one kernel
/// I/O ring (the Windows I/O ring, or io_uring on Linux). Service rings carry the operations of ordinary code and hand
/// each completion to the thread pool: nothing a caller does after an await can delay another caller. Code started
/// with <see cref="Run{T}(Func{ValueTask{T}})"/> lives on a ring of its own, issues its I/O straight into it and
/// resumes inline when it completes: no thread hop, no allocation, and the duty never to block.
/// </summary>
public sealed class RingPool : IAsyncDisposable
{
    private static RingPool? s_shared;

    // A ring serves callers or hosts code, never both (docs/spec-ring-code.md). Service rings carry the operations of
    // ordinary code and resume it inline while it is short. Code rings host the code started with Run, and carry only
    // its operations; one is created the first time Run needs it, up to as many as there are service rings.
    private readonly RingThread[] _rings;
    private readonly RingThread?[] _codeRings;
    private readonly string? _threadsReason; // Linux: why every ring runs on worker threads, or null
    private Cursor _nextCodeRing;
    private int _disposed;

    // Callers outside the pool are routed to the first _active rings; the rings themselves adjust it every 20 ms,
    // from the operations in flight and waiting (RingFlows per ring), and from whether the active rings are saturated
    // or hand their callers' continuations over to the thread pool.
    private int _active;
    private readonly int _spillOps; // a ring this loaded sends the next operation of the code it resumed elsewhere (RingForCaller)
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
        public readonly long[] Cpu = new long[rings];  // Linux: nanoseconds of CPU time of each ring thread
        public readonly long[] Spin = new long[rings]; // ticks each ring spent polling for work
        public long ContendedUntil;
        public double PreemptionRate;
        public double Load;
    }

    // The round-robin cursor: every operation from outside the rings changes it. Alone on its line: next to it, the
    // count of active rings and the time of the next regulation, read by the rings, moved between processors with it.
    private Cursor _nextRing;

    // Windows: rings polling a direct call now (RingThread.DirectPolled). Alone on its line, as the cursor.
    private Cursor _polling;
    private const int MaxPolling = 2;

    /// <summary>
    /// Ring thread, Windows, before a direct call: whether it may poll its completion. Two rings at most: one flow that
    /// waits for each read gets its device's latency (52 µs instead of 59 for a 4 KiB read on the NVMe drive), but 16
    /// such flows polling on 16 rings read no more than sleeping ones, for five times the CPU per read.
    /// </summary>
    internal bool TryBeginPoll()
    {
        if (Volatile.Read(ref _polling.Value) >= MaxPolling)
            return false; // a read: under load the others only read the line
        if (Interlocked.Increment(ref _polling.Value) <= MaxPolling)
            return true;
        Interlocked.Decrement(ref _polling.Value);
        return false;
    }

    internal void EndPoll() => Interlocked.Decrement(ref _polling.Value);

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct Cursor
    {
        [FieldOffset(64)] public int Value;
    }

    /// <summary>Starts a pool: one thread and one I/O ring per <see cref="RingPoolOptions.Rings"/>. Dispose it with <see cref="DisposeAsync"/>.</summary>
    public RingPool(RingPoolOptions? options = null)
    {
        RingEngine.ThrowIfUnsupported();
        Options = (options ?? new RingPoolOptions()).Validated();
        _nextRing.Value = -1;
        _nextCodeRing.Value = -1;
        _rings = new RingThread[Options.Rings];
        _codeRings = new RingThread?[Options.Rings];
        _scanWindows = new ScanWindow?[Math.Max(2, Options.Rings)];
        _watchTurns = new long[_rings.Length];
        _watchSince = new long[_rings.Length];
        _watchReported = new bool[_rings.Length];
        _active = _rings.Length;
        _spillOps = Options.SpillOps > 0 ? Options.SpillOps : int.MaxValue;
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
                _rings[i] = new RingThread(this, i, Options);
                RaceWindow.At(RaceWindow.PoolRingCreated);
            }

            // Linux: io_uring for some rings and not for others (the locked-memory limit reached on the way): the round
            // robin would load them alike, and the slowest would set the pace. Every ring goes to worker threads.
            if (_rings.Any(r => r.OnThreads) && !_rings.All(r => r.OnThreads))
            {
                RingThread fallen = _rings.First(r => r.OnThreads);
                string reason = $"not every ring could have it (ring {fallen.Index}: {fallen.Backend})";
                for (int i = 0; i < _rings.Length; i++)
                {
                    _rings[i].DisposeUnstarted();
                    _rings[i] = null!;
                    _rings[i] = new RingThread(this, i, Options, reason);
                }

                _threadsReason = reason;
            }
            else if (_rings[0].OnThreads)
            {
                _threadsReason = "the service rings of the pool run on worker threads"; // code rings run where they run
            }
        }
        catch
        {
            // Their threads never started: nobody else would release their engines (kernel rings, events, slabs)
            foreach (RingThread? ring in _rings)
                ring?.DisposeUnstarted();
            throw;
        }

        Start();
        Id = RingMetrics.Register(this);
    }

    /// <summary>
    /// Starts the rings' threads. One that cannot start (the process at its limit of threads or of memory) fails the
    /// constructor: the rings started stop, and release their engines as they end; the others release theirs now.
    /// </summary>
    private void Start()
    {
        int started = 0;
        try
        {
            for (; started < _rings.Length; started++)
                _rings[started].Start();
        }
        catch
        {
            for (int i = 0; i < _rings.Length; i++)
            {
                if (i < started)
                    _rings[i].Stop();
                else
                    _rings[i].DisposeUnstarted();
            }

            throw;
        }
    }

    /// <summary>The number of this pool in the process (the <c>evariops.io.rings.pool</c> tag of its metrics).</summary>
    internal int Id { get; }

    /// <summary>
    /// What drives the rings: <c>IoRing</c> on Windows; on Linux <c>io_uring (...)</c> with its setup, or
    /// <c>threads (io_uring unavailable: why)</c> when this process cannot use io_uring.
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

    /// <summary>The options, defaults resolved.</summary>
    internal RingPoolOptions Options { get; }

    /// <summary>Number of rings that serve ordinary callers (and of their threads). Code started with <see cref="Run{T}(Func{ValueTask{T}})"/> gets rings of its own, up to as many.</summary>
    public int RingCount => _rings.Length;

    /// <summary>Indexes a ring can have: service rings from 0, code rings from <see cref="RingCount"/> (tables per ring).</summary>
    internal int RingSlots => _rings.Length * 2;

    /// <summary>The ring of index <paramref name="slot"/> (<see cref="RingThread.Index"/>), or null for a code ring not created.</summary>
    internal RingThread? RingAtSlot(int slot) =>
        slot < _rings.Length ? _rings[slot] : Volatile.Read(ref _codeRings[slot - _rings.Length]);

    /// <summary>Whether this machine can run a pool: Windows 11 24H2 or Windows Server 2025 (I/O ring version 4) and later, or Linux; 64-bit.</summary>
    public static bool IsSupported => RingEngine.IsSupported;

    /// <summary>What this machine offers the rings: the I/O ring's version and limits on Windows, io_uring or why not on Linux.</summary>
    internal static string Platform => RingEngine.PlatformDescription;

    /// <summary>True when the calling code runs on a ring thread (of any pool).</summary>
    internal static bool IsOnRingThread => RingThread.Current is not null;

    /// <summary>The service rings.</summary>
    internal RingThread[] Rings => _rings;

    /// <summary>Every ring: the service rings, then the code rings created so far (allocates: diagnostics and tests).</summary>
    internal IEnumerable<RingThread> AllRings
    {
        get
        {
            foreach (RingThread ring in _rings)
                yield return ring;
            for (int i = 0; i < _codeRings.Length; i++)
            {
                if (Volatile.Read(ref _codeRings[i]) is { } created)
                    yield return created;
            }
        }
    }

    /// <summary>The code rings created so far (diagnostics and tests).</summary>
    internal IEnumerable<RingThread> CodeRings => AllRings.Where(r => r.IsCodeRing);

    internal string DebugState => string.Join(Environment.NewLine, AllRings.Select(r => r.DebugState));

    /// <summary>
    /// Runs <paramref name="body"/> on a ring of its own: a code ring, which hosts code started this way and carries
    /// only its operations. The body's I/O is issued straight into that ring, and its awaits resume there inline.
    /// </summary>
    public Task<T> Run<T>(Func<ValueTask<T>> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        var item = new RunItem<T>(body);
        NextCodeRing().Post(item);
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

    /// <summary>Runs one body per code ring, concurrently, each on its own ring (index = the code ring's number).</summary>
    internal Task ForEachRing(Func<int, ValueTask> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        var tasks = new Task[_codeRings.Length];
        for (int i = 0; i < _codeRings.Length; i++)
        {
            int index = i;
            var item = new RunItem<bool>(async () =>
            {
                await body(index);
                return true;
            });
            CodeRing(i).Post(item);
            tasks[i] = item.Task;
        }

        return Task.WhenAll(tasks);
    }

    /// <summary>
    /// The next code ring, round robin (created the first time it is needed), passing over the rings that their code holds
    /// now: new code does not wait behind it. If every one is held, the next one all the same.
    /// </summary>
    internal RingThread NextCodeRing()
    {
        int count = _codeRings.Length;
        int first = (int)((uint)Interlocked.Increment(ref _nextCodeRing.Value) % (uint)count);
        RingThread ring = CodeRing(first);
        for (int k = 1; k < count && ring.IsHeld; k++)
        {
            RingThread other = CodeRing((first + k) % count);
            if (!other.IsHeld)
                return other;
        }

        return ring;
    }

    // The watch of the code rings (RingThread.Held): one ring at a time looks at them, once per period
    private static readonly long s_watchPeriod = Stopwatch.Frequency / 100;
    private long _nextWatch;
    private int _watchCollections;

    /// <summary>
    /// Any ring, at its regulation (every 64 turns, and after each sleep: at least once a second): every 10 ms one of them
    /// reports the code rings that their code holds for long. Not right after a collection, which stopped them all.
    /// True when this ring watched.
    /// </summary>
    internal bool WatchCodeRings(long now)
    {
        long next = Volatile.Read(ref _nextWatch);
        if (now < next || Interlocked.CompareExchange(ref _nextWatch, now + s_watchPeriod, next) != next)
            return false;
        int collections = GC.CollectionCount(0);
        if (collections != Volatile.Read(ref _watchCollections))
        {
            Volatile.Write(ref _watchCollections, collections);
            return true;
        }

        for (int i = 0; i < _codeRings.Length; i++)
            Volatile.Read(ref _codeRings[i])?.ReportIfHeld();
        for (int i = 0; i < _rings.Length; i++)
            WatchServiceRing(i, now);
        return true;
    }

    // ---- Service rings held by the ordinary code they resumed inline (the default mode) ----
    // Nothing is written on the hot path for this: a ring that is not waiting for work and whose turns stopped advancing
    // is held by what it runs. Its direct calls count as progress: a flow alone on its ring chains them inside one turn
    // (RingThread.TryDirect), which is the ring serving it, not code holding it (seen before they counted: a healthy load
    // of 16 callers had a ring reported held for its whole run). The watcher (one ring per period) keeps what it saw last;
    // the pool routes new operations around a held ring (NextRing) until it progresses again, so a ring that a deadlock
    // holds for good loses its new callers instead of collecting them (measured before: one caller in N stuck for good,
    // then most of them).
    // The watchers are the rings that work (a ring regulates every 64 turns and after each sleep): while one is busy, a held
    // ring is seen within the report threshold; when every other ring sleeps, within a second or two (a sleep lasts a second
    // at most). No thread of its own watches.
    private readonly long[] _watchTurns;     // the turns and direct calls of each service ring at the watch that first saw that count
    private readonly long[] _watchSince;     // when that watch was
    private readonly bool[] _watchReported;
    private long _heldServiceRings;  // bit i: service ring i is held (rings beyond 64 are not marked)
    internal long ServiceRingHoldReports;

    private void WatchServiceRing(int i, long now)
    {
        RingThread ring = _rings[i];
        long turns = Volatile.Read(ref ring.Turns) + Volatile.Read(ref ring.DirectOps);
        if (ring.IsWaitingForWork || turns != _watchTurns[i] || ring.IsStopping)
        {
            _watchTurns[i] = turns;
            _watchSince[i] = now;
            _watchReported[i] = false;
            MarkHeld(i, held: false);
            return;
        }

        long held = now - _watchSince[i]; // no turn since that watch, and not waiting for work: held at least that long
        if (held < RingThread.ReportTicks)
            return;
        MarkHeld(i, held: true);
        if (!_watchReported[i])
        {
            _watchReported[i] = true;
            Interlocked.Increment(ref ServiceRingHoldReports);
            RingEvents.Log.ServiceRingHeld(Id, i, Stopwatch.GetElapsedTime(_watchSince[i], now).TotalMilliseconds, ongoing: true, null, ring.NotSubmitted);
        }
    }

    private void MarkHeld(int i, bool held)
    {
        if (i >= 64)
            return;
        long bit = 1L << i;
        if (((Volatile.Read(ref _heldServiceRings) & bit) != 0) != held)
        {
            if (held)
                Interlocked.Or(ref _heldServiceRings, bit);
            else
                Interlocked.And(ref _heldServiceRings, ~bit);
        }
    }

    /// <summary>Ring thread: ordinary code that held service ring <paramref name="index"/> for long returned (RingThread.RunInline).</summary>
    internal void ServiceRingReturned(int index, long heldTicks, object? what)
    {
        MarkHeld(index, held: false);
        Interlocked.Increment(ref ServiceRingHoldReports);
        RingEvents.Log.ServiceRingHeld(Id, index, Stopwatch.GetElapsedTime(0, heldTicks).TotalMilliseconds, ongoing: false, what, 0);
    }

    /// <summary>Service rings held right now by the code they resumed (any thread: approximate).</summary>
    internal int HeldServiceRings => System.Numerics.BitOperations.PopCount((ulong)Volatile.Read(ref _heldServiceRings));

    /// <summary>
    /// Code ring <paramref name="index"/>, created and started if it does not exist yet. Lock-free: whoever installs its
    /// ring first wins; a ring that lost, or that was installed after the pool was disposed, is stopped (it ends on
    /// its own). <see cref="ObjectDisposedException"/> once the pool is disposed.
    /// </summary>
    internal RingThread CodeRing(int index)
    {
        RingThread? ring = Volatile.Read(ref _codeRings[index]);
        return ring ?? CreateCodeRing(index);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private RingThread CreateCodeRing(int index)
    {
        if (Volatile.Read(ref _disposed) != 0)
            ThrowDisposed();
        var ring = new RingThread(this, _rings.Length + index, Options, _threadsReason, codeRing: true);
        try
        {
            ring.Start();
        }
        catch
        {
            ring.DisposeUnstarted();
            throw;
        }

        RingThread? installed = Interlocked.CompareExchange(ref _codeRings[index], ring, null);
        if (installed is not null)
        {
            ring.Stop(); // another thread created this one first
            return installed;
        }

        // Against DisposeAsync taking the rings out meanwhile: it marks the pool disposed (a full fence) before it takes
        // them, and the ring was installed (a full fence) before this reads the mark. One of the two sees the other.
        if (Volatile.Read(ref _disposed) != 0 && Interlocked.CompareExchange(ref _codeRings[index], null, ring) == ring)
        {
            ring.Stop();
            ThrowDisposed();
        }

        return ring;
    }

    [System.Diagnostics.CodeAnalysis.DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowDisposed() => throw new ObjectDisposedException(nameof(RingPool), "The pool was disposed.");

    /// <summary>
    /// The ring an operation goes to: the current ring when called from one (code that lives on a code ring, or the
    /// library's own work on a service ring), otherwise the next active service ring, round robin. Thread-pool
    /// continuations land unevenly on threads, so binding each calling thread to a ring (or to the ring of its processor)
    /// loaded the rings unequally: round robin had 1.7 to 3.7 times their throughput. A flow that resumed inline on a
    /// service ring the pool no longer routes to (the internal inline modes: no ring context) moves to an active ring
    /// with its next operation.
    /// </summary>
    internal RingThread RingForCaller(bool spillable = false)
    {
        RingThread? current = RingThread.Current;
        if (current is not null && current.Pool == this)
        {
            if (current.IsCodeRing || SynchronizationContext.Current is RingSynchronizationContext)
                return current;
            int active = Volatile.Read(ref _active);
            if (current.Index < active)
                return !spillable || current.Load < _spillOps || active < 2 ? current : Spill(current, active);
        }

        return NextRing();
    }

    /// <summary>
    /// Service ring <paramref name="current"/>, loaded, in a continuation it resumed: the operation goes to the next ring
    /// of its own round robin if that one has less than a quarter of its load (a deep flow next to idle rings), and stays
    /// otherwise (the load is already spread: moving it would only add posts; with half instead of a quarter, 256 callers
    /// read the same). Windows: the kernel's work on an operation
    /// (6 to 16 µs behind BitLocker and a file-system filter) dwarfs a post to another ring, and a deep flow confined to
    /// the ring it resumes on used one processor: one flow with 32 reads in flight read 136K blocks per second, against
    /// 210K when its operations spread. On Linux the post costs more than the kernel's work: off.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private RingThread Spill(RingThread current, int active)
    {
        RingThread next = _rings[(current.Index + 1 + current.NextSpill(active - 1)) % active];
        return next.InFlight + next.Waiting < current.Load / 4 ? next : current;
    }

    /// <summary>
    /// Whether callers are routed to fewer rings than the pool has and the ring threads are not preempted: the load
    /// leaves processors to spare, a ring may spin.
    /// </summary>
    internal bool HasSpareRings => Volatile.Read(ref _active) < _rings.Length && Volatile.Read(ref _contended) == 0;

    /// <summary>Whether callers are routed to fewer rings than the pool has: the others are idle (direct calls of callers).</summary>
    internal bool HasIdleRings => Volatile.Read(ref _active) < _rings.Length;

    /// <summary>Diagnostics: whether the last regulation found the processors contended.</summary>
    internal bool Contended => Volatile.Read(ref _contended) != 0;

    /// <summary>Ring thread <paramref name="ring"/>, often: adjusts the number of active rings once per period.</summary>
    internal bool MaybeRegulate(long now, int ring)
    {
        if (!_adaptiveRings || now < Volatile.Read(ref _nextRegulation))
            return false;
        Regulation previous = Volatile.Read(ref _regulation);
        long seq = Volatile.Read(ref previous.Seq);
        if (seq < 0 || now - previous.Time < _regulationPeriod)
            return false;
        Regulate(previous, seq, now, ring);
        return true;
    }

    /// <summary>
    /// The active rings follow the load: one per <see cref="RingPoolOptions.RingFlows"/> operations in flight or
    /// waiting (a moving average), so that a ring batches several of them instead of sleeping after each one.
    /// Twice as many when the active rings are saturated (they work more than <see cref="RingPoolOptions.RingGrowBusy"/>
    /// of the time: sleeping and spinning are not work; on Linux, the CPU time of a ring thread is, even in the call
    /// that sleeps or in a direct call, see <see cref="RingPoolOptions.RingBusyFromCpu"/>) or hand more than an eighth of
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
        bool fromCpu = OperatingSystem.IsLinux() && Options.RingBusyFromCpu;
        double nanosecondsPerTick = 1e9 / Stopwatch.Frequency;
        for (int i = 0; i < _rings.Length; i++)
        {
            RingThread r = _rings[i];
            long idle = r.IdleTicksAt(now);
            long preemptions = r.Preemptions;
            long cpu = fromCpu && !r.OnThreads ? (long)r.CycleTime : 0; // read from here: one system call per ring and period
            long spin = r.PolledTicks;
            if (i < active)
            {
                // Working: not waiting for work, or using the processor without polling for work (io_uring submits and
                // completes in the call that sleeps; a direct call waits for the device, in the kernel)
                double share = Math.Clamp(1 - (double)(idle - previous.Idle[i]) / window, 0, 1);
                if (cpu != 0 && previous.Cpu[i] != 0)
                    share = Math.Max(share, Math.Clamp((cpu - previous.Cpu[i] - (spin - previous.Spin[i]) * nanosecondsPerTick) / (window * nanosecondsPerTick), 0, 1));
                busy += share;
                preempted += preemptions - previous.Preemptions[i];
            }

            state.Idle[i] = idle;
            state.Preemptions[i] = preemptions;
            state.Cpu[i] = cpu;
            state.Spin[i] = spin;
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
    /// The next active ring, round robin over every caller. A cursor per calling thread (no shared counter) was
    /// measured and dropped: each thread spreads its own operations evenly, but flows started by a few threads land
    /// unevenly on the rings, and the busiest ring sets the pace.
    /// </summary>
    internal RingThread NextRing()
    {
        int active = Volatile.Read(ref _active);
        int k = (int)((uint)Interlocked.Increment(ref _nextRing.Value) % (uint)active);
        long held = Volatile.Read(ref _heldServiceRings); // a line nobody writes while every ring serves
        if (held != 0 && k < 64 && (held & (1L << k)) != 0)
            k = NextUnheld(k, active, _rings.Length, held);
        return _rings[k];
    }

    /// <summary>
    /// The next active ring that its resumed code does not hold; if every active ring is held, a ring the adaptive rings
    /// left aside (idle, it serves at once); the one given if every ring is held.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int NextUnheld(int k, int active, int rings, long held)
    {
        for (int step = 1; step < active; step++)
        {
            int j = (k + step) % active;
            if (j >= 64 || (held & (1L << j)) == 0)
                return j;
        }

        for (int j = active; j < rings; j++)
        {
            if (j >= 64 || (held & (1L << j)) == 0)
                return j;
        }

        return k;
    }

    /// <summary>
    /// Operations waiting for a ring right now, beyond what the rings keep in the kernel: 0 when the pool keeps
    /// up. Cheap enough to read before every request: an application that sheds load when this grows never
    /// pays for a <see cref="RingOverloadedException"/>. It also grows when code holds a ring (the operations posted to
    /// that ring before the pool stopped sending it new ones wait there): the events of the library tell which.
    /// </summary>
    public int Waiting
    {
        get
        {
            int waiting = 0;
            foreach (RingThread ring in _rings)
                waiting += ring.Waiting;
            for (int i = 0; i < _codeRings.Length; i++)
                waiting += Volatile.Read(ref _codeRings[i])?.Waiting ?? 0;
            return waiting;
        }
    }

    /// <summary>
    /// Counters since the pool started, summed over its rings. Reading them costs nothing to the rings. Applications
    /// read them through the meter (<see cref="RingMetrics"/>); the tests and the benchmark read them all here.
    /// </summary>
    internal RingPoolStatistics GetStatistics()
    {
        long operations = 0, direct = 0, inline = 0, handedOver = 0, overruns = 0, stalls = 0, submissions = 0, sleeps = 0, refused = 0;
        long kernelCalls = 0, wakeups = 0, timeouts = 0, holds = 0, heldTicks = 0, reports = 0;
        int inFlight = 0, waiting = 0, held = 0;
        foreach (RingThread ring in AllRings)
        {
            holds += Volatile.Read(ref ring.Holds);
            heldTicks += Volatile.Read(ref ring.HeldTicks);
            reports += ring.HoldReports;
            held += ring.IsHeld ? 1 : 0;
            long callers = ring.CallerDirectOps; // completed on the callers' threads, not by the ring
            operations += Volatile.Read(ref ring.Completions) + callers;
            direct += Volatile.Read(ref ring.DirectOps) + callers;
            inline += Volatile.Read(ref ring.Inlined);
            handedOver += ring.HandedOver;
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
            kernelCalls, wakeups, timeouts, Volatile.Read(ref _active), holds, heldTicks * 1000.0 / Stopwatch.Frequency, reports, held);
    }

    /// <summary>Total cycles consumed by the ring threads (kernel time on their behalf included). Linux: nanoseconds of CPU time.</summary>
    internal ulong RingCycles
    {
        get
        {
            ulong total = 0;
            foreach (RingThread ring in AllRings)
                total += ring.CycleTime;
            return total;
        }
    }

    /// <summary>Stops the rings once their pending work has completed. Leases must be disposed before.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        RingMetrics.Unregister(this);
        var rings = new List<RingThread>(_rings);
        for (int i = 0; i < _codeRings.Length; i++)
        {
            if (Interlocked.Exchange(ref _codeRings[i], null) is { } code) // one being created now sees the mark (CreateCodeRing)
                rings.Add(code);
        }

        foreach (RingThread ring in rings)
            ring.Stop();
        foreach (RingThread ring in rings)
        {
            if (ring.IsCodeRing)
                ring.ReportIfHeld(); // the disposal waits for code that holds its ring: said, not hidden
            await ring.Exited.ConfigureAwait(false);
        }
        for (int i = 0; i < _scanWindows.Length; i++)
            Interlocked.Exchange(ref _scanWindows[i], null)?.Free();
        if (s_shared == this)
            Interlocked.CompareExchange(ref s_shared, null, this);
    }
}
