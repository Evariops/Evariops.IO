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

    /// <summary>Size of each ring-owned buffer, the most one <see cref="IoLease"/> or one block of a scan can hold. Default 64 KiB.</summary>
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

    /// <summary>
    /// Whether the rings use more of the processor to answer sooner. Default false: a ring with nothing to do sleeps, and uses
    /// none. True (Linux; no effect on Windows and macOS): it first looks for work for a short while, where work usually comes within
    /// that time. It helps most when few operations are in progress at once, for two to four times the processor time per
    /// operation, and hardly at all once the rings are busy (what it gives and costs: docs/rings/design.md, "Sleeping or
    /// looking for work"). For machines whose processors have nothing else to do.
    /// </summary>
    public bool MaxPerformance { get; init; }

    // ---- Internal options: the measured defaults, kept adjustable for the tests and the benchmark (docs/rings/design.md) ---

    /// <summary>
    /// Ring threads run above normal priority: they sleep most of the time and must run promptly when an
    /// application saturates the processors (64 callers next to a busy thread pool: 716K vs 601K reads/s;
    /// 50 µs of CPU per block: p99 of 3.3 vs 8.5 ms; no difference on an idle machine).
    /// </summary>
    internal ThreadPriority Priority { get; init; } = ThreadPriority.AboveNormal;

    /// <summary>
    /// Linux: the scheduler slice a ring thread asks for (zero: the system's, 2.8 ms here). No privilege is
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

    /// <summary>Bytes a scan keeps in flight ahead of its consumer (between 4 and 32 requests, whatever the chunk size).</summary>
    internal int ScanReadAhead { get; init; } = 8 << 20;

    /// <summary>Time a ring spends per turn in inline continuations of callers that are not bound to it (Adaptive).</summary>
    internal TimeSpan InlineBudget { get; init; } = TimeSpan.FromMicroseconds(100);

    /// <summary>
    /// An overrun of d suspends inlining for this many times d (the ring's, or the async method's on every ring after a
    /// hold of 25 ms or more). Internal: for A/B measurements.
    /// </summary>
    internal int InlineBackoffFactor { get; init; } = 100;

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

    /// <summary>Linux: io_uring (default, worker threads when unavailable), or worker threads whatever the kernel offers.</summary>
    internal LinuxBackend LinuxBackend { get; init; }

    /// <summary>
    /// Adaptive rings: external callers are routed to as many rings as the load needs, not to all of them, so that
    /// each active ring has several operations to batch instead of one ring per caller sleeping after each
    /// operation. Measured on Linux: 16 callers on 2 rings, same throughput as on 16 at a fifth of the CPU per
    /// operation. On Windows light load is already served by direct calls, and it brought nothing. macOS runs the worker
    /// threads of Linux, and does as they do there.
    /// </summary>
    internal bool AdaptiveRings { get; init; } = !OperatingSystem.IsWindows();

    /// <summary>
    /// Adaptive rings: operations in flight or waiting per active ring. Flows that share a ring wait for each other's turn. With 8, 16 callers of an NVMe drive read 350K blocks per second and waited for 44 µs; with 2, 411K
    /// and 37 µs, as the kernel's own tool on io_uring does (412K), for 4.0 µs of CPU each rather than 2.5 (a synchronous thread for each caller: 421K, 4.5 µs). With 1, 1 % more, and on a device that answers in 400 µs twice
    /// the CPU for nothing. 8 was chosen on a device in memory that answers in 50 µs, in a virtual machine, where it cost no throughput.
    /// </summary>
    internal int RingFlows { get; init; } = 2;

    /// <summary>
    /// Adaptive rings, Linux: the share of their busy time the active ring threads waited for a processor (a moving
    /// average over the regulation periods) from which the processors count as contended, with
    /// <see cref="Tuning.ContendedSliceMicroseconds"/> (see RingPool.Regulate). Internal: tests that need the regulation of an idle
    /// machine set it out of reach (above 1).
    /// </summary>
    internal double RingContendedWait { get; init; } = 0.1;

    /// <summary>Linux: writers extend the file ahead of their writes (see <see cref="RingWriter"/>).</summary>
    internal bool WriterExtendAhead { get; init; } = true;

    /// <summary>
    /// Flushes of a file issued while one is in flight share the next one (one flush for all of them,
    /// started when the running one ends). Flushes with a cancellable token are not shared.
    /// Not on Linux by default: NTFS serializes concurrent flushes (write + FlushAsync commits: 16 committers 7.0K -> 9.7K/s,
    /// 64: 11.7K -> 37K/s, 256: 10.4K -> 126K/s);
    /// XFS already merges concurrent fsyncs into one log write, and sharing serialized them (64 committers: 294K -> 164K/s).
    /// On macOS a flush is one of the whole drive, milliseconds long whatever it covers.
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
        if (RingFlows < 1)
            throw new ArgumentOutOfRangeException(nameof(RingFlows));
        if (!Enum.IsDefined(Resume))
            throw new ArgumentOutOfRangeException(nameof(Resume));
        ArgumentOutOfRangeException.ThrowIfNegative(Rings);
        if (Rings > MaxRings)
            throw new ArgumentOutOfRangeException(nameof(Rings), Rings, $"A pool has at most {MaxRings} rings.");
        int rings = Rings > 0 ? Rings : Math.Clamp(Environment.ProcessorCount, 1, 32);
        return this with { Rings = rings };
    }
}
