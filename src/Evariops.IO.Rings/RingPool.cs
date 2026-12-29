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

/// <summary>
/// Where ordinary code resumes after it awaits an operation of the library (<see cref="RingPoolOptions.Resume"/>). Code
/// started with <see cref="RingPool.Run{T}(Func{ValueTask{T}})"/>, the third mode, always resumes on its own ring,
/// whatever this says (docs/rings/guide.md, "Where your code runs").
/// </summary>
public enum ResumeMode
{
    /// <summary>
    /// The default: on the ring that completed the operation, without a thread hop, while the code is short. Code that
    /// blocks or computes for long holds that ring once, then is moved to the thread pool and reported, with its name.
    /// </summary>
    Ring,

    /// <summary>
    /// Always on the thread pool, as .NET's own file I/O does: a thread hop per completion, and no caller can delay
    /// another. For code after its awaits that the application does not control, or a latency that must not depend on
    /// the neighbours.
    /// </summary>
    ThreadPool,
}

/// <summary>The engine's view of where the awaiter of an operation started outside the pool resumes.</summary>
internal enum ExternalContinuations
{
    /// <summary>
    /// Always on the thread pool (its high-priority queue, like the I/O completions of .NET); on a thread of the
    /// library while the pool is starved and starts nothing (<see cref="PoolContinuations"/>), never on a ring:
    /// <see cref="ResumeMode.ThreadPool"/>.
    /// </summary>
    ThreadPool,

    /// <summary>
    /// Always inline on the ring thread, under the ring's context: the async flow moves onto the ring and stays there.
    /// No protection: that code must never block. For measurements only (<see cref="RingPoolOptions.ResumeInlineAlways"/>).
    /// </summary>
    Inline,

    /// <summary>
    /// <see cref="ResumeMode.Ring"/>: inline on the ring thread while the ring has time for it, on the thread pool
    /// otherwise (the backoff by method for code that blocks, the debt on busy rings and the containment of a held ring
    /// protect the others). A turn of the ring runs continuations inline for at most
    /// <see cref="RingPoolOptions.InlineBudget"/> (100 µs; the rest of the turn goes to the thread pool); a continuation
    /// that runs longer than 4 budgets suspends inlining on that ring for 100 times its duration. When the thread pool
    /// stops starting what a ring hands to it (starvation), the ring keeps its continuations instead. The continuation
    /// runs without the ring's context: unlike <see cref="Inline"/>, awaits of other things inside it do not come back
    /// to the ring.
    /// </summary>
    Adaptive,
}

/// <summary>Options of a <see cref="RingPool"/>. The defaults were chosen by measurement: change them for a reason you measured.</summary>
public sealed record RingPoolOptions
{
    /// <summary>
    /// Number of rings, one dedicated thread each. Default: one per logical processor, up to 32: the kernel path of an
    /// I/O costs several microseconds, so throughput scales with rings rather than with queue depth. An idle ring costs a
    /// sleeping thread. Use fewer when the application computes beside its I/O (docs/rings/guide.md). At most 64.
    /// </summary>
    public int Rings { get; init; }

    /// <summary>
    /// The pool marks the rings that ordinary code holds with one bit each, in a 64-bit word, to route new callers
    /// around them: beyond 64 rings, a held ring would be neither marked nor avoided.
    /// </summary>
    internal const int MaxRings = 64;

    /// <summary>
    /// Maximum operations a ring keeps in the kernel; the rest wait their turn in the ring, first in first out.
    /// Default 64: deeper queues add no throughput on a fast drive and lengthen the tail under overload
    /// (docs/rings/design.md, Defaults). Raise it for devices with a latency of a millisecond or more.
    /// </summary>
    public int Depth { get; init; } = 64;

    /// <summary>Size of each ring-owned buffer, the unit of <see cref="RingFile.ReadAsync(long, int, CancellationToken)"/> and scans. Default 64 KiB.</summary>
    public int BufferSize { get; init; } = 64 * 1024;

    /// <summary>
    /// Ring-owned buffers per ring, the memory behind leases: how many leases a ring can have out at once.
    /// Default 32 (docs/rings/design.md, Defaults). Their pages are only committed when first used. Set 0 if you never
    /// lease a buffer.
    /// </summary>
    public int Buffers { get; init; } = 32;

    /// <summary>
    /// Admission control: operations that may wait for one ring, beyond the <see cref="Depth"/> it keeps in
    /// the kernel. An operation issued while that many already wait is refused with
    /// <see cref="RingOverloadedException"/> instead of queued. Default 0: no limit, every operation waits its
    /// turn, and the wait grows with the backlog (docs/rings/design.md, Defaults). With a limit,
    /// the latency of what is accepted stays near (Depth + QueueLimit) / throughput of a ring. Scans and
    /// writers are not subject to it: their windows bound them.
    /// </summary>
    public int QueueLimit { get; init; }

    /// <summary>
    /// Where ordinary code resumes after it awaits an operation of this pool. Default <see cref="ResumeMode.Ring"/>: on
    /// the ring that completed the operation, without a thread hop, while it is short; code that blocks or computes for
    /// long is moved to the thread pool and reported, after it held that ring once (docs/rings/guide.md, "Where your code
    /// runs"). <see cref="ResumeMode.ThreadPool"/>: always on the thread pool, as .NET's own file I/O does; no caller can
    /// then delay another, and code that waits synchronously for an operation of this pool cannot deadlock a ring; each
    /// completion costs a thread hop (what it costs: docs/rings/design.md, Defaults). <see cref="RingPool.Shared"/> uses the default: to
    /// choose, create a pool and pass it to <see cref="RingFile.Open"/>. Code started with
    /// <see cref="RingPool.Run{T}(Func{ValueTask{T}})"/> always resumes on its own ring, in both modes.
    /// </summary>
    public ResumeMode Resume { get; init; }

    // ---- Internal options: the measured defaults, kept adjustable for the tests and the benchmark (docs/rings/design.md) ---

    /// <summary>
    /// Ring threads run above normal priority: they sleep most of the time and must run promptly when an
    /// application saturates the processors (64 callers next to a busy thread pool: 716K vs 601K reads/s;
    /// 50 µs of CPU per block: p99 of 3.3 vs 8.5 ms; no difference on an idle machine).
    /// </summary>
    internal ThreadPriority Priority { get; init; } = ThreadPriority.AboveNormal;

    /// <summary>
    /// Linux 6.12 and later: the scheduler slice a ring thread asks for (zero: the system's, 2.8 ms here). No privilege is
    /// needed, unlike a higher priority (nice below 0, refused to an ordinary user): a thread with a shorter slice than the
    /// running one preempts it when it wakes, and a ring wakes at each completion. Bare metal, ordinary user: 64 callers next
    /// to a busy thread pool 754K → 1.03M reads/s at 30 instead of 42 µs of CPU per read; 256 flows next to two busy loops per
    /// processor 1.02M → 1.57M (a thread per flow: 1.50M); 0.1 ms read 2 % more there and cost 30 % more CPU per read with
    /// 20 µs of work after each; nothing changed on an idle machine nor under a CPU quota. One loss: 256 writers resumed
    /// on the thread pool (ResumeMode.ThreadPool), which keep 26 processors busy, write 1.48M instead of 1.92M blocks per
    /// second (0.5 ms: 1.78M, 1 ms: 1.84M); in that mode a busy thread pool reads 218K instead of 67K (0.5 ms: 123K, 1 ms:
    /// 72K), and the default mode loses nothing at 200 µs.
    /// </summary>
    internal TimeSpan RingSlice { get; init; } = TimeSpan.FromMicroseconds(200);

    /// <summary>
    /// Measurements only: ordinary code resumes inline on the ring, always, without budget nor protection (the code moves
    /// onto the ring and stays there). Measured against <see cref="ResumeMode.Ring"/>: little more throughput (Windows
    /// 1.05M against 1.01M reads/s at 256 callers), and none of its protections.
    /// </summary>
    internal bool ResumeInlineAlways { get; init; }

    /// <summary>
    /// The engine's mode, from <see cref="Resume"/> and <see cref="ResumeInlineAlways"/>. <see cref="ResumeMode.Ring"/>
    /// measured against <see cref="ResumeMode.ThreadPool"/>: the same with 1 to 16 callers on a real disk, 1.01M against
    /// 725K reads/s with 256 callers (Windows), 12.7M against 4M on a device that answers at once (Linux).
    /// </summary>
    internal ExternalContinuations ExternalContinuations =>
        ResumeInlineAlways ? ExternalContinuations.Inline : Resume == ResumeMode.ThreadPool ? ExternalContinuations.ThreadPool : ExternalContinuations.Adaptive;

    /// <summary>Tests and benchmark: these options with the engine's mode set (through <see cref="Resume"/>, or the measurement mode).</summary>
    internal RingPoolOptions With(ExternalContinuations mode) => mode switch
    {
        ExternalContinuations.Inline => this with { Resume = ResumeMode.Ring, ResumeInlineAlways = true },
        ExternalContinuations.ThreadPool => this with { Resume = ResumeMode.ThreadPool, ResumeInlineAlways = false },
        _ => this with { Resume = ResumeMode.Ring, ResumeInlineAlways = false },
    };

    /// <summary>
    /// Direct I/O: a ring that has nothing in flight and receives single operations one after the other (a commit
    /// loop, dependent lookups) runs them with a synchronous call instead of a round trip through the I/O ring:
    /// the thread is woken by the kernel inside the call, like a thread blocked in WriteFile.
    /// </summary>
    internal bool DirectIo { get; init; } = true;

    /// <summary>
    /// A direct call, or a single operation of a flow alone on its ring through the I/O ring, slower than this sends the
    /// ring's flows through the I/O ring for a second: a slow device must not hold the ring. Internal: tests (1 µs makes
    /// every device slow).
    /// </summary>
    internal int DirectSlowMicroseconds { get; init; } = 1000;

    /// <summary>
    /// Each ring registers its buffers with the kernel when it starts (pinned once, instead of for every operation that
    /// reads into them), and on Linux the RingMemory blocks its operations use. A ring whose registration is refused
    /// (locked memory) does without. Internal: on by default, off for A/B measurements.
    /// </summary>
    internal bool RegisteredBuffers { get; init; } = true;

    /// <summary>
    /// Linux: a ring registers its slab when it lends its first buffer (a lease, a read of many blocks) rather than when it
    /// starts, so that an application that reads only into its own memory pins no slab (2 MiB of locked memory per ring by
    /// default) and keeps the locked-memory limit for its own blocks. Internal: on by default, off for A/B measurements.
    /// </summary>
    internal bool LazySlab { get; init; } = true;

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
    /// An overrun of d suspends inlining for this many times d (the ring's, or the async method's on every ring after a
    /// hold of 25 ms or more). Internal: for A/B measurements.
    /// </summary>
    internal int InlineBackoffFactor { get; init; } = 100;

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

    /// <summary>
    /// Each ring opens its own handle of a file (Windows) or registers it (Linux) once the file has seen 256 operations at
    /// this rate or more, in operations per second (0: after its first 256 operations, whatever their pace). Windows,
    /// 32 rings, 128 callers: after 256 operations, 2,048 files read at random cost 80,000 handles and read 776K blocks/s
    /// at 31.5 µs of CPU each; at 25,600/s none of them earns its handles, 978K at 23.5 µs; written at random, 431K at
    /// 51 µs against 551K at 36.5 µs. A single file read or written by 256 flows still gets them at once. Internal: for
    /// A/B measurements.
    /// </summary>
    internal int OwnHandlesRate { get; init; } = 25_600;

    /// <summary>Operations built in a turn that trigger an early submission. 0 = Depth / 2 (32 and 128 measured the same, 4 costs 4 %).</summary>
    internal int SubmitBatch { get; init; }

    /// <summary>
    /// Linux, code rings: the call that fetches the completions the kernel holds back for the ring (DEFER_TASKRUN) also
    /// submits what their continuations issued, once that is a batch of 16 or more and the device holds no more of the
    /// ring's operations than wait. Before, while the completions of a deep flow kept coming, its new operations waited
    /// for the turn to end and the device ran dry: one flow with 32 writes in flight on a Samsung 9100 PRO, 519K to 631K
    /// writes/s at the same CPU per write (fio with batches: 750K); reads +1 %; 256 flows unchanged (without the batch of
    /// 16, writes from 256 flows cost 5 to 17 % more CPU). Service rings do not: a submission between their
    /// continuations eats the turn's inline budget. Internal: on by default, off for A/B measurements.
    /// </summary>
    internal bool SubmitWhileReaping { get; init; } = true;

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

    /// <summary>
    /// Adaptive rings: active rings busier than this on average (working, not waiting): twice as many. Ordinary code
    /// resumed inline is work: with 0.75, 16 flows computing 50 µs after each read stayed on 11 rings, two flows sharing
    /// a ring took turns on its thread, and they read 95K blocks per second (.NET 108K to 112K); with 0.6, 110K to 115K,
    /// p50 182 -> 141 µs, for 7 % more CPU per read. Nothing else moved beyond the noise (load from 1 to 256 callers,
    /// commits, small files, bad consumers, a busy or starved thread pool; XFS at 50 µs and the device without latency);
    /// 0.5 cost 15 to 70 % more CPU per read to 16 callers without work.
    /// </summary>
    internal double RingGrowBusy { get; init; } = 0.6;

    /// <summary>
    /// Adaptive rings: a service ring busier than this whose inline continuations belong to several flows moves one of
    /// them to the idlest active ring, if one is less than half busy, at each regulation (20 ms) while that lasts (0:
    /// never). Flows resumed on a ring stay there, and deep flows gather on the rings whose completions come last: 16
    /// flows of 32 reads each ended on two or three saturated rings of 32.
    /// </summary>
    internal double RingSpreadBusy { get; init; } = 0.9;

    /// <summary>
    /// Adaptive rings, Linux: the share of their busy time the active ring threads waited for a processor (a moving
    /// average over the regulation periods) from which the processors count as contended, with
    /// <see cref="RingContendedSliceWait"/> (see RingPool.Regulate). Internal: tests that need the regulation of an idle
    /// machine set it out of reach (above 1).
    /// </summary>
    internal double RingContendedWait { get; init; } = 0.1;

    /// <summary>
    /// Adaptive rings, Linux: how long, on average, the active ring threads waited each time they got a processor (a
    /// moving average) from which the processors count as contended, with <see cref="RingContendedWait"/>.
    /// </summary>
    internal TimeSpan RingContendedSliceWait { get; init; } = TimeSpan.FromMicroseconds(2);

    /// <summary>
    /// Adaptive rings, Linux: how busy a ring is comes from its thread's CPU time too,
    /// not only from the time it did not wait for work. With io_uring the ring submits and completes in the call it sleeps
    /// in, and the kernel's share is most of an operation's cost on a fast device; a direct call counted as a wait for the
    /// device. By the time alone, two rings at their ceiling seemed half idle: 16 callers on a device without latency
    /// read 2.5M blocks per second on 2 rings; with the CPU time, 7.0M to 7.4M on 16 rings (thread-pool resumption: 3.3M
    /// to 4.0M, for 1.7 times the CPU per operation). Nothing changed at 50 µs. The time is read by the ring that
    /// regulates, one system call per ring and period. Internal: on by default, off for A/B measurements.
    /// </summary>
    internal bool RingBusyFromCpu { get; init; } = true;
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
        if (RingFlows < 1 || RingGrowBusy is <= 0 or > 1 || RingSpreadBusy is < 0 or > 1)
            throw new ArgumentOutOfRangeException(nameof(RingFlows));
        if (!Enum.IsDefined(Resume))
            throw new ArgumentOutOfRangeException(nameof(Resume));
        if (Rings > MaxRings)
            throw new ArgumentOutOfRangeException(nameof(Rings), Rings, $"A pool has at most {MaxRings} rings.");
        int rings = Rings > 0 ? Rings : Math.Clamp(Environment.ProcessorCount, 1, 32);
        return this with { Rings = rings };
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

    /// <summary>Continuations of ordinary code that a ring handed to the thread pool instead of running them: every one with <see cref="ResumeMode.ThreadPool"/>, the long or blocking ones with <see cref="ResumeMode.Ring"/>.</summary>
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
/// The executor behind every <see cref="RingFile"/>: a few dedicated threads, each owning one kernel I/O ring (the
/// Windows I/O ring, or io_uring on Linux). Code meets it in one of three modes. Ordinary code resumes after an await on
/// the ring that completed its operation while it is short (<see cref="ResumeMode.Ring"/>, the default), or always on
/// the thread pool (<see cref="ResumeMode.ThreadPool"/>, <see cref="RingPoolOptions.Resume"/>). Ring code, started with
/// <see cref="Run{T}(Func{ValueTask{T}})"/>, lives on a ring of its own, issues its I/O straight into it and resumes
/// there: no thread hop, no allocation, and the duty never to block.
/// </summary>
public sealed class RingPool : IAsyncDisposable
{
    private static RingPool? s_shared;

    // A ring serves callers or hosts code, never both (docs/rings/spec-ring-code.md). Service rings carry the operations of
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
    private readonly bool _adaptiveRings;
    private readonly RegulationSettings _regulationSettings;
    private readonly long _regulationPeriod;
    private long _nextRegulation;
    private int _contended;
    internal long ActiveRingChanges;
    internal long Regulations;          // regulations published
    internal long ContendedRegulations; // ... that found the processors contended
    internal long FlowMoves;            // flows of saturated rings sent to another ring (Regulation.Spread)
    internal long CpuBusyRegulations;   // regulations in which a ring's CPU time raised its busy share (RingPoolOptions.RingBusyFromCpu)

    /// <summary>Benchmark: told of each regulation published (the trace of the regulation), or null.</summary>
    internal IRegulationTrace? RegulationTrace;

    /// <summary>The thresholds of this pool's regulation (benchmark).</summary>
    internal RegulationSettings RegulationSettings => _regulationSettings;

    // The state of the regulation, without a lock and without allocating. The published state is never written. A
    // ring that regulates computes the next state into a snapshot of its own, publishes it by CAS, and takes the one
    // it replaced as its own snapshot for next time. Before writing into its snapshot a ring marks it (Seq = -1): a
    // ring still computing from that state (it read it before the swap, then was preempted) sees the mark and drops
    // its work. No ring ever waits for another one.
    private RegulationState _regulation;
    private readonly RegulationState[] _regulationSnapshots; // one per ring, owned by that ring

    private sealed class RegulationState(int rings)
    {
        public long Seq;
        public long Time;
        public readonly long[] Idle = new long[rings];
        public readonly long[] Shed = new long[rings];
        public readonly long[] Completions = new long[rings];
        public readonly long[] Cpu = new long[rings];  // Linux: nanoseconds of CPU time of each ring thread
        public readonly long[] Switches = new long[rings];
        public readonly long[] Waited = Unknown(rings); // Linux: nanoseconds each ring thread has waited for a processor (-1: unknown)
        public readonly long[] Slices = Unknown(rings); // Linux: the times each ring thread got a processor (-1: unknown)
        public RegulationMemory Memory;                 // the moving averages, and how long contention lasts (Regulation.Decide)

        private static long[] Unknown(int rings)
        {
            long[] values = new long[rings];
            Array.Fill(values, -1);
            return values;
        }
    }

    // The round-robin cursor: every operation from outside the rings changes it. Alone on its line: next to it, the
    // count of active rings and the time of the next regulation, read by the rings, moved between processors with it.
    private Cursor _nextRing;

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct Cursor
    {
        [FieldOffset(64)] public int Value;
    }

    /// <summary>Starts a pool: one I/O ring per <see cref="RingPoolOptions.Rings"/>, each with its thread once the load needs it. Dispose it with <see cref="DisposeAsync"/>.</summary>
    public RingPool(RingPoolOptions? options = null)
    {
        RingEngine.ThrowIfUnsupported();
        Options = (options ?? new RingPoolOptions()).Validated();
        Faulty = new FaultyCode();
        _nextRing.Value = -1;
        _nextCodeRing.Value = -1;
        _rings = new RingThread[Options.Rings];
        _codeRings = new RingThread?[Options.Rings + 1];
        _scanWindows = new ScanWindow?[Math.Max(32, Options.Rings)];
        _watchTurns = new long[_rings.Length];
        _watchSince = new long[_rings.Length];
        _watchPaused = new long[_rings.Length];
        _watchReported = new bool[_rings.Length];
        _adaptiveRings = Options.AdaptiveRings && _rings.Length > 1;
        _active = _adaptiveRings ? 1 : _rings.Length;
        _regulationSettings = RegulationSettings.From(Options);
        _regulationPeriod = Tuning.Ticks(Tuning.RegulationPeriodMilliseconds);
        _regulation = new RegulationState(_rings.Length) { Time = Stopwatch.GetTimestamp() };
        _regulationSnapshots = new RegulationState[_rings.Length];
        for (int i = 0; i < _rings.Length; i++)
            _regulationSnapshots[i] = new RegulationState(_rings.Length);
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
    /// Starts the threads of the active rings, and of the one after them, which takes no callers: asleep, it sees the others
    /// held by what they run (<see cref="WatchServiceRing"/>), even all at once, and takes their callers then. The others get
    /// theirs when the regulation routes callers to them (<see cref="WithThreads"/>), or when a writer asks for them
    /// (<see cref="ServiceRing"/>): on 32 processors, a server whose connections all live on code rings kept 32 threads that
    /// never served, each waking once per second. One that cannot start (the process at its limit of threads or of memory)
    /// fails the constructor: every ring stops, those without a thread release their engines at once.
    /// </summary>
    private void Start()
    {
        try
        {
            for (int i = 0; i < Math.Min(_active + 1, _rings.Length); i++)
                _rings[i].Start();
        }
        catch
        {
            foreach (RingThread ring in _rings)
                ring.Stop();
            throw;
        }
    }

    /// <summary>
    /// Starts the threads missing for <paramref name="wanted"/> rings to take callers, <paramref name="active"/> of them having
    /// theirs, and for one more that watches. How many can take callers: fewer when the process cannot have more threads.
    /// </summary>
    private int WithThreads(int active, int wanted)
    {
        int started = active;
        while (started < _rings.Length && started <= wanted && _rings[started].TryStart())
            started++;
        return started == _rings.Length ? wanted : Math.Max(active, started - 1);
    }

    /// <summary>Service ring <paramref name="index"/>, its thread started if need be; the first one if it cannot have one.</summary>
    internal RingThread ServiceRing(int index)
    {
        RingThread ring = _rings[index];
        return ring.TryStart() ? ring : _rings[0];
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
    internal int RingSlots => _rings.Length + _codeRings.Length;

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
    /// Runs <paramref name="body"/> as ring code, the third mode (with <see cref="ResumeMode.Ring"/> and
    /// <see cref="ResumeMode.ThreadPool"/> for ordinary code): on a ring of its own, a code ring, which hosts code started
    /// this way and carries only its operations. The body's I/O is issued straight into that ring, and its awaits resume
    /// there inline, whatever the pool's <see cref="RingPoolOptions.Resume"/>. The body must not block nor compute for
    /// long between two awaits: it would hold its ring (counted and reported, never moved).
    /// </summary>
    public Task<T> Run<T>(Func<ValueTask<T>> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        var item = new RunItem<T>(body, anywhere: true);
        // Not on the ring of the request that calls: it may be about to wait synchronously for the body, whose awaits would then
        // resume on the very thread that it blocks
        RingThread? caller = RingThread.Current;
        NextCodeRing(besides: caller is { HostsRequests: true } ? caller : null).Post(item);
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
        var tasks = new Task[CodeRingCount];
        for (int i = 0; i < tasks.Length; i++)
        {
            int index = i;
            var item = new RunItem<bool>(async () =>
            {
                await body(index);
                return true;
            }, anywhere: false);
            CodeRing(i).Post(item);
            tasks[i] = item.Task;
        }

        return Task.WhenAll(tasks);
    }

    /// <summary>
    /// The next code ring, round robin (created the first time it is needed), passing over the rings that their code holds
    /// or blocks now, and over <paramref name="besides"/>: new code does not wait behind it. If there is no other, the next one all the same.
    /// </summary>
    internal RingThread NextCodeRing(RingThread? besides = null)
    {
        int count = CodeRingCount;
        int first = (int)((uint)Interlocked.Increment(ref _nextCodeRing.Value) % (uint)count);
        RingThread ring = CodeRing(first);
        for (int k = 1; k < count && !StartsCode(ring); k++)
        {
            RingThread other = CodeRing((first + k) % count);
            if (StartsCode(other))
                return other;
        }

        return ring;

        bool StartsCode(RingThread one) => one != besides && !one.IsHeld && !one.IsBlocked;
    }

    /// <summary>
    /// Thread of a code ring that a request blocks: a body that has not started runs on the spare ring, for the request may be waiting for that
    /// very body. That ring carries no connection, and <see cref="Run{T}(Func{ValueTask{T}})"/> never chooses it: no request ever blocks it, however
    /// many rings are blocked. Created the first time. False when it cannot be: the pool stops, or the process has no thread left.
    /// </summary>
    internal bool TryRunOnSpare(RingWorkItem body)
    {
        try
        {
            return CodeRing(CodeRingCount).TryPost(body);
        }
        catch (Exception)
        {
            return false;
        }
    }

    // The watch of the code rings (RingThread.Held): one ring at a time looks at them, once per period
    private static readonly long s_watchPeriod = Stopwatch.Frequency / 100;
    private long _nextWatch;

    /// <summary>
    /// Any ring, at its regulation (every 64 turns, and after each sleep: at least once a second): every 10 ms one of them
    /// reports the rings that their code holds for long. True when this ring watched.
    /// </summary>
    /// <remarks>
    /// A collection stops every thread: a ring that made no progress during its pause is not held. The collector's pause
    /// time since a ring was first seen without progress is taken off how long it looks held. Before, the watch skipped
    /// its turn after any collection: under frequent collections (other code allocating) it never ran, and a service ring
    /// held for 5 s went unreported.
    /// </remarks>
    internal bool WatchCodeRings(long now)
    {
        long next = Volatile.Read(ref _nextWatch);
        if (now < next || Interlocked.CompareExchange(ref _nextWatch, now + s_watchPeriod, next) != next)
            return false;
        long paused = PausedTicks();
        for (int i = 0; i < _codeRings.Length; i++)
            Volatile.Read(ref _codeRings[i])?.ReportIfHeld();
        for (int i = 0; i < _rings.Length; i++)
            WatchServiceRing(i, now, paused);
        foreach (IWatched watched in Volatile.Read(ref _watched))
            watched.Watch(now);
        TrimScanWindows(now);
        return true;
    }

    private IWatched[] _watched = [];

    /// <summary>Any thread: <paramref name="watched"/> is told of each watch, by the ring that watches, until it is removed.</summary>
    internal void AddWatched(IWatched watched)
    {
        IWatched[] seen = Volatile.Read(ref _watched);
        while (Interlocked.CompareExchange(ref _watched, [.. seen, watched], seen) is var now && now != seen)
            seen = now;
    }

    internal void RemoveWatched(IWatched watched)
    {
        IWatched[] seen = Volatile.Read(ref _watched);
        while (Interlocked.CompareExchange(ref _watched, Array.FindAll(seen, w => w != watched), seen) is var now && now != seen)
            seen = now;
    }

    /// <summary>The collector's total pause time so far, in <see cref="Stopwatch"/> ticks.</summary>
    internal static long PausedTicks() => (long)(GC.GetTotalPauseDuration().Ticks * ((double)Stopwatch.Frequency / TimeSpan.TicksPerSecond));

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
    private readonly long[] _watchPaused;    // the collector's total pause time then (PausedTicks)
    private readonly bool[] _watchReported;
    private long _heldServiceRings;  // bit i: service ring i is held (rings beyond 64 are not marked)
    internal long ServiceRingHoldReports;

    private void WatchServiceRing(int i, long now, long paused)
    {
        RingThread ring = _rings[i];
        long turns = Volatile.Read(ref ring.Turns) + Volatile.Read(ref ring.DirectOps);
        // _watchSince[i] == 0: the first look at this ring only notes it. Before, a ring whose thread had not made its first
        // turn yet (a pool just started, on a loaded machine) matched the arrays' zeros and was reported held since the
        // clock's origin (seen: 4,581,897 ms)
        if (_watchSince[i] == 0 || ring.IsWaitingForWork || turns != _watchTurns[i] || ring.IsStopping)
        {
            _watchTurns[i] = turns;
            _watchSince[i] = now;
            _watchPaused[i] = paused;
            _watchReported[i] = false;
            MarkHeld(i, held: false);
            return;
        }

        // No turn since that watch, and not waiting for work: held at least that long, less the collector's pauses. Routed
        // around from one threshold, reported from another (equal by default).
        long held = now - _watchSince[i] - (paused - _watchPaused[i]);
        long threshold = Math.Min(RingThread.BypassTicks, RingThread.ReportTicks);
        if (held < threshold)
            return;
        if (!_watchReported[i])
        {
            // Nor while its thread waited for a processor (Linux: a CPU quota, an overloaded host): under a quota of two
            // processors, 16 rings stopped for 40 to 80 ms by the quota looked held by the code they ran
            held -= ring.WaitedSinceSample();
            // Its turns again, after its wait: this thread may have been stopped by the same quota since it read them. The
            // ring that went on meanwhile counts its waits from a new sample, and looked held for the time both were stopped.
            if (held < threshold || Volatile.Read(ref ring.Turns) + Volatile.Read(ref ring.DirectOps) != turns)
                return;
        }
        if (held >= RingThread.BypassTicks)
            MarkHeld(i, held: true);
        if (!_watchReported[i] && held >= RingThread.ReportTicks)
        {
            _watchReported[i] = true;
            Interlocked.Increment(ref ServiceRingHoldReports);
            RingEvents.Log.OrdinaryCodeHeld(Id, i, held * 1000.0 / Stopwatch.Frequency, ongoing: true, ring.RunningNow, ring.NotSubmitted, ring.InDirectCall);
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
        RingEvents.Log.OrdinaryCodeHeld(Id, index, Stopwatch.GetElapsedTime(0, heldTicks).TotalMilliseconds, ongoing: false, what, 0);
    }

    /// <summary>Service rings held right now by the code they resumed (any thread: approximate).</summary>
    internal int HeldServiceRings => System.Numerics.BitOperations.PopCount((ulong)Volatile.Read(ref _heldServiceRings));

    /// <summary>Whether service ring <paramref name="index"/> is held right now (tests: which ring, not how many).</summary>
    internal bool IsServiceRingHeld(int index) => index < 64 && (Volatile.Read(ref _heldServiceRings) & (1L << index)) != 0;

    /// <summary>Code rings that their code holds right now, for more than 400 µs (any thread: approximate).</summary>
    internal int HeldCodeRings
    {
        get
        {
            int held = 0;
            for (int i = 0; i < _codeRings.Length; i++)
            {
                if (Volatile.Read(ref _codeRings[i]) is { IsHeld: true })
                    held++;
            }

            return held;
        }
    }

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
        var ring = new RingThread(this, _rings.Length + index, Options, _threadsReason, codeRing: true, streams: Volatile.Read(ref _carriesStreams));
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

    /// <summary>The code rings the pool can have (<see cref="CodeRing"/>), besides the spare one (<see cref="TryRunOnSpare"/>).</summary>
    internal int CodeRingCount => _rings.Length;

    private bool _carriesStreams;

    /// <summary>
    /// Any thread: sockets are about to live on the pool's code rings, which are made for them from now on (a ring made
    /// before carries them too, its queues are only shorter). False when the pool does not run on io_uring.
    /// </summary>
    internal bool TryCarryStreams()
    {
        if (!OperatingSystem.IsLinux() || _threadsReason is not null)
            return false;
        Volatile.Write(ref _carriesStreams, true);
        return true;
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
    /// <para>A flow whose continuation a penalty of its ring handed over (a debt, an overrun, a faulty method) stays on
    /// that ring, unless it is held or no longer active. Through the round robin, a ring's penalty sent its flows away for
    /// good, since a ring that keeps up hands nothing over: under a quota of two processors, 256 flows that one debt at
    /// the start had sent over to the other ring read 0.82M to 0.93M blocks/s instead of 1.52M. A continuation handed
    /// over beyond the turn's budget still goes to the round robin: kept on its ring as well, 128 callers on 16 rings
    /// read 3 % less, and 16 flows on adaptive rings spread over idle rings for a third more CPU per read.</para>
    /// </summary>
    internal RingThread RingForCaller()
    {
        RingThread? current = RingThread.Current;
        if (current is not null && current.Pool == this
            && (current.IsCodeRing || current.Index < Volatile.Read(ref _active) || SynchronizationContext.Current is RingSynchronizationContext))
            return current.SpreadTo < 0 ? current : current.RingForFlow();
        if (RingThread.HandedBy is { } handedBy && handedBy.Pool == this && Serves(handedBy.Index))
            return handedBy;
        return NextRing();
    }

    /// <summary>Whether service ring <paramref name="index"/> takes callers: active and not held.</summary>
    private bool Serves(int index) =>
        index < Volatile.Read(ref _active) && (index >= 64 || (Volatile.Read(ref _heldServiceRings) & (1L << index)) == 0);

    /// <summary>Whether the last regulation found the processors contended (the meter, the benchmark).</summary>
    internal bool Contended => Volatile.Read(ref _contended) != 0;

    /// <summary>The service rings outside callers are routed to now (any thread).</summary>
    internal int ActiveRings => Volatile.Read(ref _active);

    /// <summary>Ring thread <paramref name="ring"/>, often: adjusts the number of active rings once per period.</summary>
    internal bool MaybeRegulate(long now, int ring)
    {
        if (!_adaptiveRings || now < Volatile.Read(ref _nextRegulation))
            return false;
        RegulationState previous = Volatile.Read(ref _regulation);
        long seq = Volatile.Read(ref previous.Seq);
        if (seq < 0 || now - previous.Time < _regulationPeriod)
            return false;
        Regulate(previous, seq, now, ring);
        return true;
    }

    /// <summary>
    /// The active rings follow the load, and a saturated ring hands a flow to an idle one (<see cref="Regulation"/>,
    /// where the decisions are). This reads what the rings did since the last regulation (each ring's busy share, on
    /// Linux from its thread's CPU time too, see <see cref="RingPoolOptions.RingBusyFromCpu"/>; the operations in flight
    /// and waiting; the continuations handed over; the time the ring threads waited for a processor), and publishes the
    /// result.
    /// </summary>
    private void Regulate(RegulationState previous, long seq, long now, int ring)
    {
        long window = now - previous.Time;
        if (window <= 0)
            return;
        RegulationState state = _regulationSnapshots[ring];
        Interlocked.Exchange(ref state.Seq, -1); // a ring still computing from it (it was published) drops its work
        state.Time = now;
        int active = Volatile.Read(ref _active);
        double busy = 0;
        bool cpuRaised = false;
        long load = 0, shed = 0, completions = 0, waited = 0, slices = 0;
        bool fromCpu = OperatingSystem.IsLinux() && Options.RingBusyFromCpu;
        double nanosecondsPerTick = 1e9 / Stopwatch.Frequency;
        Span<double> shares = stackalloc double[RingPoolOptions.MaxRings];
        Span<long> switches = stackalloc long[RingPoolOptions.MaxRings];
        for (int i = 0; i < _rings.Length; i++)
        {
            RingThread r = _rings[i];
            long idle = r.IdleTicksAt(now);
            long waitedNow = r.SampledWait(out long slicesNow);
            long cpu = fromCpu && !r.OnThreads ? (long)r.CycleTime : 0; // read from here: one system call per ring and period
            long inlineSwitches = Volatile.Read(ref r.InlineSwitches);
            if (i < active)
            {
                double share = Regulation.BusyShare(idle - previous.Idle[i],
                    cpu != 0 && previous.Cpu[i] != 0 ? cpu - previous.Cpu[i] : -1, window, nanosecondsPerTick);
                cpuRaised |= share > Regulation.BusyShare(idle - previous.Idle[i], -1, window, nanosecondsPerTick);
                busy += share;
                if (waitedNow >= 0 && previous.Waited[i] >= 0 && slicesNow >= 0 && previous.Slices[i] >= 0)
                {
                    waited += Math.Max(0, waitedNow - previous.Waited[i]);
                    slices += Math.Max(0, slicesNow - previous.Slices[i]);
                }

                shares[i] = share;
                switches[i] = inlineSwitches - previous.Switches[i];
            }

            state.Switches[i] = inlineSwitches;
            state.Idle[i] = idle;
            state.Waited[i] = waitedNow;
            state.Slices[i] = slicesNow;
            state.Cpu[i] = cpu;
            load += r.InFlight + r.Waiting;
            long s = Volatile.Read(ref r.Shed), c = Volatile.Read(ref r.Completions);
            shed += s - previous.Shed[i];
            completions += c - previous.Completions[i];
            state.Shed[i] = s;
            state.Completions[i] = c;
        }

        var sample = new RegulationSample
        {
            Now = now,
            Active = active,
            Shares = shares[..active],
            BusyNanoseconds = busy * window * nanosecondsPerTick,
            Load = load,
            Completions = completions,
            Shed = shed,
            Waited = waited,
            Slices = slices,
            Switches = switches[..active],
            Held = Volatile.Read(ref _heldServiceRings),
        };
        RegulationSettings settings = _regulationSettings;
        int next = Regulation.Decide(settings, sample, previous.Memory, out state.Memory, out bool contended);
        RegulationMemory memory = state.Memory;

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
        if (next > active)
            next = WithThreads(active, next);
        if (next != active)
        {
            Volatile.Write(ref _active, next);
            Interlocked.Increment(ref ActiveRingChanges);
        }

        Interlocked.Increment(ref Regulations);
        if (contended)
            Interlocked.Increment(ref ContendedRegulations);
        if (cpuRaised)
            Interlocked.Increment(ref CpuBusyRegulations);
        Span<int> spreadTo = stackalloc int[RingPoolOptions.MaxRings];
        int moves = Regulation.Spread(settings, sample, contended, spreadTo);
        if (moves > 0)
            Interlocked.Add(ref FlowMoves, moves);
        for (int i = 0; i < _rings.Length; i++)
        {
            RingThread r = _rings[i];
            int to = i < active ? spreadTo[i] : -1;
            if (to >= 0)
            {
                r.SpreadTo = to;
                r.SpreadEpoch++;
            }
            else if (r.SpreadTo >= 0)
            {
                r.SpreadTo = -1;
            }
        }

        RegulationTrace?.Regulated(sample, memory, next, contended, spreadTo[..active]);
    }

    // Windows are kept for the next scans: their pages are already faulted in, and allocating and faulting in a window
    // costs a short scan more than its reads. Each slot is taken and filled by an atomic exchange; a scan rents and returns
    // its window on its ring, and each ring looks at its own slot first. All those that have just served are kept, never
    // more than were in use at once: sixteen fast scans at a time paid 8 % more CPU when the windows beyond the first two
    // (20 MiB each) went back to the system after each scan. What stays for good is bounded in bytes: a window that has
    // not served for a second is freed as long as the cache holds more (TrimScanWindows).
    private const long ScanCacheBytes = 40L << 20;
    private static readonly long s_keptTicks = Stopwatch.Frequency;
    private readonly ScanWindow?[] _scanWindows;
    private long _scanCacheBytes;

    /// <summary>The async methods this pool's rings hand over after they held a ring for long (RingThread.NoteOverrun).</summary>
    internal readonly FaultyCode Faulty;

    // Native memory of this pool besides its rings' slabs: scan windows, writers' and logs' buffers (RingMetrics)
    private long _nativeBytes;
    private int _refusalReported; // the first refused registration of the pool was said (RingEvents)
    private long _fileHandles;    // handles the rings opened for the pool's files, beyond each file's own (Windows)

    /// <summary>Any thread: <paramref name="count"/> handles opened (or closed, negative) for this pool's files by its rings.</summary>
    internal void AddFileHandles(int count) => Interlocked.Add(ref _fileHandles, count);

    /// <summary>Handles the rings opened for the pool's files beyond each file's own, open now (Windows; 0 on Linux).</summary>
    internal long FileHandles => Volatile.Read(ref _fileHandles);

    /// <summary>Ring thread: the kernel refused to register memory of ring <paramref name="ring"/>; the pool's first refusal is said.</summary>
    internal void RegistrationRefused(int ring, string? reason)
    {
        if (Interlocked.Exchange(ref _refusalReported, 1) == 0)
            RingEvents.Log.MemoryRegistrationRefused(Id, ring, reason ?? "unknown");
    }

    /// <summary>Any thread: <paramref name="bytes"/> of native memory allocated (or freed, negative) for this pool's files.</summary>
    internal void AddNativeBytes(long bytes) => Interlocked.Add(ref _nativeBytes, bytes);

    /// <summary>Native memory of this pool: its rings' slabs, its scan windows, its writers' and logs' buffers (any thread).</summary>
    internal long NativeBytes
    {
        get
        {
            long bytes = Volatile.Read(ref _nativeBytes);
            foreach (RingThread ring in AllRings)
                bytes += ring.SlabBytes;
            return bytes;
        }
    }

    /// <summary>Where a ring looks first: code rings come after the service rings, and there may be more rings than slots.</summary>
    private int ScanSlotHint => RingThread.Current is { } ring && ring.Pool == this ? ring.Index % _scanWindows.Length : 0;

    internal ScanWindow RentScanWindow(int chunks)
    {
        ScanWindow?[] slots = _scanWindows;
        int start = ScanSlotHint;
        for (int k = 0; k < slots.Length; k++)
        {
            int i = (start + k) % slots.Length;
            if (Volatile.Read(ref slots[i]) is not { } cached || cached.Count < chunks) // too small: it stays for the others
                continue;
            if (Interlocked.CompareExchange(ref slots[i], null, cached) != cached)
                continue;
            Interlocked.Add(ref _scanCacheBytes, -cached.Bytes);
            return cached;
        }

        return new ScanWindow(chunks, this);
    }

    internal void ReturnScanWindow(ScanWindow window)
    {
        if (Volatile.Read(ref _disposed) == 0)
        {
            window.KeptSince = Stopwatch.GetTimestamp();
            Keep(window);
            return;
        }

        window.Free();
    }

    private void Keep(ScanWindow window)
    {
        long bytes = window.Bytes;
        Interlocked.Add(ref _scanCacheBytes, bytes);
        ScanWindow?[] slots = _scanWindows;
        int start = ScanSlotHint;
        for (int k = 0; k < slots.Length; k++)
        {
            int i = (start + k) % slots.Length;
            if (Volatile.Read(ref slots[i]) is not null || Interlocked.CompareExchange(ref slots[i], window, null) is not null)
                continue;
            FreeIfDisposed(i);
            return;
        }

        // Every slot taken: the one that has just served stays, or those of another size would keep it out for good
        if (Interlocked.Exchange(ref slots[start], window) is { } old)
        {
            Interlocked.Add(ref _scanCacheBytes, -old.Bytes);
            old.Free();
        }

        FreeIfDisposed(start);

        // Against DisposeAsync emptying the slots meanwhile: the slot is set (a full fence) before _disposed is read
        // again; DisposeAsync sets _disposed before it empties them.
        void FreeIfDisposed(int slot)
        {
            if (Volatile.Read(ref _disposed) != 0 && Interlocked.CompareExchange(ref slots[slot], null, window) == window)
                window.Free();
        }
    }

    /// <summary>
    /// One ring at a time, at its watch (at least once a second, a pool at rest included): beyond <see cref="ScanCacheBytes"/>,
    /// the windows that have not served for a second go back to the system.
    /// </summary>
    private void TrimScanWindows(long now)
    {
        if (Volatile.Read(ref _scanCacheBytes) <= ScanCacheBytes)
            return;
        ScanWindow?[] slots = _scanWindows;
        for (int i = 0; i < slots.Length && Volatile.Read(ref _scanCacheBytes) > ScanCacheBytes; i++)
        {
            if (Volatile.Read(ref slots[i]) is not { } seen || now - Volatile.Read(ref seen.KeptSince) < s_keptTicks)
                continue;
            if (Interlocked.Exchange(ref slots[i], null) is not { } window)
                continue; // a scan took it
            Interlocked.Add(ref _scanCacheBytes, -window.Bytes);
            if (now - window.KeptSince < s_keptTicks)
                Keep(window); // another one, that has just served
            else
                window.Free();
        }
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
            return AroundHeld(k, active, held);
        return _rings[k];
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private RingThread AroundHeld(int k, int active, long held)
    {
        int other = NextUnheld(k, active, _rings.Length, held);
        if (other >= active)
            WithThreads(other, other + 1); // it takes callers from now on: the next one watches
        return _rings[_rings[other].IsStarted ? other : k];
    }

    /// <summary>
    /// The next active ring that its resumed code does not hold; if every active ring is held, a ring the adaptive rings
    /// left aside (idle, it serves at once); the one given if every ring is held.
    /// </summary>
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
            operations += Volatile.Read(ref ring.Completions);
            direct += Volatile.Read(ref ring.DirectOps);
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

    private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Stops the rings once their pending work has completed. Leases must be disposed before. Called again, it ends when the first call does, and as it does.</summary>
    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
            _ = StopAsync();
        return new ValueTask(_stopped.Task);
    }

    private async Task StopAsync()
    {
        try
        {
            await StopRingsAsync().ConfigureAwait(false);
            _stopped.SetResult();
        }
        catch (Exception e)
        {
            _stopped.SetException(e);
        }
    }

    private async Task StopRingsAsync()
    {
        if (s_shared == this) // first: a file opened from now on is another pool's, not one that would refuse it for good
            Interlocked.CompareExchange(ref s_shared, null, this);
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
        }

        // A ring held by code that never returns (a synchronous wait for an operation of that very ring) never exits.
        // The disposal waits for it a while, then frees what it can and says which code holds which ring, rather than
        // never returning (a test suite that hung on it needed a dump to find why). Nothing can end that code: its ring's
        // thread stays blocked, with its engine.
        Task exited = Task.WhenAll(rings.Select(r => r.Exited));
        await exited.WaitAsync(HeldRingDisposeLimit).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        for (int i = 0; i < _scanWindows.Length; i++)
            Interlocked.Exchange(ref _scanWindows[i], null)?.Free();
        if (!exited.IsCompleted)
            throw new InvalidOperationException(DescribeRingsThatDidNotStop(rings));
    }

    /// <summary>How long the disposal waits for a ring that does not stop before it gives up and says why.</summary>
    private static readonly TimeSpan HeldRingDisposeLimit = TimeSpan.FromSeconds(5);

    private string DescribeRingsThatDidNotStop(List<RingThread> rings)
    {
        var held = rings.Where(r => !r.Exited.IsCompleted).Select(r =>
        {
            object? what = r.IsCodeRing ? r.HeldByNow : r.RunningNow;
            string code = r.InDirectCall ? "a direct call of the ring (a device that does not answer)"
                : what is null ? "no code of the application (the library's own work)" : RingEvents.Describe(what);
            return $"ring {r.Index} runs {code}";
        });
        return $"Pool {Id} could not stop within {HeldRingDisposeLimit.TotalSeconds:N0} s: {string.Join("; ", held)}, which has not returned. "
            + "Code that waits synchronously (.Wait(), .Result, GetAwaiter().GetResult()), even through methods of its own, for an operation "
            + "of the ring it runs on is the usual cause: only that ring could complete it. The pool's other resources were released; "
            + "that ring's thread stays blocked.";
    }
}
