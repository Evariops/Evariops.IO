using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings;

/// <summary>One completion popped from a ring, in the same terms on every platform.</summary>
/// <param name="userData">The id given when the operation was built.</param>
/// <param name="status">HRESULT: negative on failure (see <see cref="Linux.StatusFromErrno"/> on Linux).</param>
/// <param name="bytes">Bytes transferred.</param>
internal readonly struct RingCompletion(nuint userData, int status, int bytes)
{
    public readonly nuint UserData = userData;
    public readonly int Status = status;
    public readonly int Bytes = bytes;
}

/// <summary>
/// Mechanism only: one kernel I/O ring (Windows IoRing or Linux io_uring), its buffer slab, building
/// operations, popping completions, sleeping until one arrives and being woken from another thread.
/// No policy (when to submit, when to sleep): that belongs to <see cref="RingThread"/>.
/// Not thread-safe: owned by whoever holds the ring's turn.
/// </summary>
internal abstract class RingEngine : IDisposable
{
    private nint _slab;
    private readonly int _bufferCount;
    private readonly int _bufferSize;
    protected int _unsubmitted;
    protected int _inFlight;

    // Counters, read by RingPool.GetStatistics (racy reads). Single writer: the ring's owner, except WakesSent.
    internal long KernelCalls;  // system calls that submit or wait
    internal long WakesSent;    // wake-ups sent by other threads (one system call each)
    internal long SubmitCalls;  // system calls that handed at least one operation to the kernel (worker threads: one per operation)
    internal long SubmittedOps; // the operations they handed over
    internal long RegisteredBytes;      // memory registered with the kernel now: the slab, caller blocks (RingMemory)
    internal long RegistrationsRefused; // registrations the kernel or the engine refused (the slab at start, a caller block)
    internal string? RefusalReason;     // why the last one was refused, in terms an operator can act on
    internal long FileRegistrationsRefused; // files the ring could not register (Linux: every place of its table taken)

    /// <summary>Ring's owner: a registration of <paramref name="bytes"/> was refused, for <paramref name="reason"/>.</summary>
    protected void CountRefused(long bytes, string reason)
    {
        Volatile.Write(ref RefusalReason, $"{bytes / 1024:N0} KiB refused: {reason}");
        Volatile.Write(ref RegistrationsRefused, RegistrationsRefused + 1);
    }

    /// <summary>Ring's owner: <paramref name="bytes"/> more (or fewer) are registered with the kernel.</summary>
    protected void CountRegistered(long bytes) => Volatile.Write(ref RegisteredBytes, RegisteredBytes + bytes);

    /// <summary>Ring's owner: the slab is registered (<paramref name="bytes"/>), counted with the rest and on its own.</summary>
    protected void CountSlabRegistered(long bytes)
    {
        CountRegistered(bytes);
        Volatile.Write(ref RegisteredSlabBytes, bytes);
    }

    internal long RegisteredSlabBytes; // the part of RegisteredBytes that is the slab (0 until it is registered)

    /// <summary>The bytes of the slab while it is allocated (any thread).</summary>
    public long SlabBytes => Volatile.Read(ref _slab) != 0 ? (long)_bufferCount * _bufferSize : 0;

    /// <summary>Ring's owner: the kernel took <paramref name="operations"/> operations in one call (none: not a submission).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    protected void CountSubmitted(int operations)
    {
        if (operations > 0)
        {
            SubmitCalls++;
            SubmittedOps += operations;
        }
    }

    protected RingEngine(int bufferCount, int bufferSize)
    {
        _bufferCount = bufferCount;
        _bufferSize = bufferSize;
        if (bufferCount > 0)
        {
            _slab = LargeBuffers.Allocate((nuint)bufferCount * (nuint)bufferSize, huge: false); // most of its buffers are never used: huge pages would make them all resident
            Interlocked.Increment(ref s_liveSlabs);
        }
    }

    private static int s_liveSlabs;

    /// <summary>Slabs allocated and not freed yet, in the process (tests).</summary>
    internal static int LiveSlabs => Volatile.Read(ref s_liveSlabs);

    // ---- Platform -----------------------------------------------------------------------------------

    protected const string Requirement = "Evariops.IO.Rings requires Windows 11 24H2, Windows Server 2025 or later, or Linux on x64 or arm64. On macOS it has a compatibility mode only, from 14.4 on Apple silicon.";

    /// <summary>
    /// Whether this machine can run a pool: a 64-bit process on Linux (x64 or arm64), on a Windows with I/O rings of
    /// version 4, or, in compatibility mode (worker threads), on macOS on Apple silicon.
    /// </summary>
    public static bool IsSupported =>
        Environment.Is64BitProcess && (OperatingSystem.IsLinux() ? SupportsLinuxArchitecture(RuntimeInformation.ProcessArchitecture)
            : OperatingSystem.IsMacOS() ? MacOS.IsAvailable : IoRingEngine.IsAvailable);

    private const string NoRingOnMacOS = "compatibility mode: macOS has no I/O ring";

    /// <summary>
    /// Whether the library's Linux bindings hold for this architecture: the io_uring system calls have the same numbers
    /// everywhere, but futex and O_DIRECT do not (on RISC-V or LoongArch, the futex number of x64 is another call).
    /// </summary>
    internal static bool SupportsLinuxArchitecture(Architecture architecture) => architecture is Architecture.X64 or Architecture.Arm64;

    public static void ThrowIfUnsupported()
    {
        if (!Environment.Is64BitProcess)
            throw new PlatformNotSupportedException("Evariops.IO.Rings requires a 64-bit process.");
        if (OperatingSystem.IsMacOS())
        {
            if (!MacOS.IsAvailable)
                throw new PlatformNotSupportedException($"{Requirement} This process runs on {RuntimeInformation.OSDescription}, {RuntimeInformation.ProcessArchitecture}.");
        }
        else if (!OperatingSystem.IsLinux())
            IoRingEngine.ThrowIfUnavailable();
        else if (!SupportsLinuxArchitecture(RuntimeInformation.ProcessArchitecture))
            throw new PlatformNotSupportedException($"{Requirement} This process runs on {RuntimeInformation.ProcessArchitecture}.");
    }

    /// <summary>What this machine offers the rings (the benchmark records it).</summary>
    public static string PlatformDescription =>
        OperatingSystem.IsMacOS() ? ThreadEngine.Describe(NoRingOnMacOS)
        : OperatingSystem.IsLinux() ? UringEngine.Refusal() is { } refusal ? ThreadEngine.Describe(refusal) : "io_uring" : IoRingEngine.Describe();

    /// <summary>
    /// The engine of one ring. Linux: io_uring, or blocking system calls on worker threads when io_uring is not
    /// available to this process (sysctl, seccomp, old kernel, locked-memory limit) or is switched off. macOS: always those.
    /// </summary>
    /// <param name="submissionQueueSize">Operations the ring keeps in the kernel at once.</param>
    /// <param name="options">The pool's options.</param>
    /// <param name="threadsReason">Linux: why this ring must run on worker threads (the other rings of its pool do), or null.</param>
    /// <param name="streams">Whether sockets will live on the ring (io_uring only).</param>
    public static RingEngine Create(int submissionQueueSize, RingPoolOptions options, string? threadsReason = null, bool streams = false)
    {
        if (OperatingSystem.IsMacOS())
            return new ThreadEngine(submissionQueueSize, options, NoRingOnMacOS);
        if (!OperatingSystem.IsLinux())
            return new IoRingEngine(submissionQueueSize, options);
        if (threadsReason is not null)
            return new ThreadEngine(submissionQueueSize, options, threadsReason);
        if (options.LinuxBackend == LinuxBackend.Threads)
            return new ThreadEngine(submissionQueueSize, options, "threads requested by the options");
        if (UringEngine.Refusal() is { } refusal)
            return new ThreadEngine(submissionQueueSize, options, refusal, UringEngine.IsRefusalForNow);
        try
        {
            RaceWindow.At(RaceWindow.UringCreating);
            return new UringEngine(submissionQueueSize, options, streams);
        }
        catch (UringUnavailableException e)
        {
            return new ThreadEngine(submissionQueueSize, options, e.Message, e.IsForNow);
        }
    }

    /// <summary>What drives this ring, for <see cref="RingPool.Backend"/>.</summary>
    public abstract string Description { get; }

    public int BufferCount => _bufferCount;

    public int BufferSize => _bufferSize;

    public int Unsubmitted => _unsubmitted;

    /// <summary>Operations built (submitted or not) and not yet popped.</summary>
    public int InFlight => _inFlight;

    /// <summary>The address of slab buffer <paramref name="index"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public nint Buffer(int index) => _slab + (nint)index * _bufferSize;

    /// <summary>The memory of an operation: its slab buffer, or the caller's memory (scatter/gather: the segment list).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    protected nint MemoryOf(IoOp op) => op.Buffer >= 0 ? Buffer(op.Buffer) + op.Before : op.Address;

    // ---- Building -----------------------------------------------------------------------------------

    /// <summary>
    /// Builds <paramref name="op"/> (its kind, offset, length, memory, write-through flag, flush mode) on the file
    /// <paramref name="file"/> (a handle, or a descriptor on Linux), as id <paramref name="userData"/>. Returns a
    /// negative HRESULT when it could not be built; otherwise the operation counts as built and in flight.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int TryBuild(IoOp op, nint file, nuint userData)
    {
        int hr = Build(op, file, userData);
        if (hr >= 0)
        {
            _unsubmitted++;
            _inFlight++;
        }

        return hr;
    }

    /// <summary>Asks the kernel to cancel the operation built as <paramref name="target"/>; its own completion comes as <paramref name="userData"/>.</summary>
    public int TryBuildCancel(nint file, nuint target, nuint userData)
    {
        int hr = BuildCancel(file, target, userData);
        if (hr >= 0)
        {
            _unsubmitted++;
            _inFlight++;
        }

        return hr;
    }

    /// <summary>
    /// One operation into the submission queue. Scatter/gather: <see cref="IoOp.Address"/> holds the segments laid out
    /// by <see cref="IoOp.SetPages"/> (4 KiB page addresses on Windows, iovecs on Linux), <see cref="IoOp.Segments"/> of them.
    /// </summary>
    protected abstract int Build(IoOp op, nint file, nuint userData);

    protected abstract int BuildCancel(nint file, nuint target, nuint userData);

    /// <summary>
    /// Ring thread: registers a block of caller memory with the kernel, so that operations on it name it
    /// (<see cref="IoOp.RegisteredIndex"/>) instead of having its pages pinned each time. Its index, or -1 when the
    /// engine does not register memory or the kernel refused.
    /// </summary>
    public virtual int RegisterCallerBuffer(nint address, int length) => -1;

    /// <summary>Whether the slab waits for the first buffer lent to be registered (<see cref="RegisterSlabNow"/>; set by <see cref="Attach"/>).</summary>
    public virtual bool SlabRegistrationPending => false;

    /// <summary>Ring thread, before it lends its first buffer: registers the slab, if it waits for that.</summary>
    public virtual void RegisterSlabNow()
    {
    }

    /// <summary>Whether this engine registers caller memory (any thread: set once, as the ring starts).</summary>
    public virtual bool RegistersCallerBuffers => false;

    /// <summary>Ring thread: the memory registered as <paramref name="index"/> was freed (no operation uses it any more).</summary>
    public virtual void UnregisterCallerBuffer(int index)
    {
    }

    /// <summary>Ring thread: whether a completion waits to be fetched, without a system call (<see cref="RingPoolOptions.MaxPerformance"/>).</summary>
    public virtual bool HasCompletions => false;

    /// <summary>
    /// Ring thread: registers a file's descriptor with the kernel, so that operations name its place instead (Linux). Its
    /// place, or -1 when the engine does not register files or has no place left.
    /// </summary>
    public virtual int RegisterFile(int fd) => -1;

    /// <summary>Ring thread: the file registered at <paramref name="index"/> is closed (no operation uses it any more).</summary>
    public virtual void UnregisterFile(int index)
    {
    }

    /// <summary>Files registered now (tests; any thread: approximate).</summary>
    public virtual int RegisteredFiles => 0;

    // ---- Submitting and popping ---------------------------------------------------------------------

    /// <summary>Hands every built operation to the kernel (one syscall), without waiting.</summary>
    public abstract void Submit();

    /// <summary>Pops up to <c>completions.Length</c> completions; returns how many.</summary>
    public abstract int TryPopMany(Span<RingCompletion> completions);

    /// <summary>
    /// Ring thread: a call that <see cref="TryPopMany"/> makes to the kernel to fetch completions also submits what was
    /// built (io_uring: the completions held back for this thread, DEFER_TASKRUN). Set by a ring that hosts code.
    /// </summary>
    public bool SubmitWhenFetching;

    /// <summary>The calls that fetched completions and submitted a batch too (<see cref="SubmitWhenFetching"/>; io_uring only).</summary>
    public long FetchSubmits;

    // ---- Threads --------------------------------------------------------------------------------------

    /// <summary>Called once on the ring thread before its loop starts.</summary>
    public virtual void Attach()
    {
    }

    /// <summary>Whether <see cref="Sleep"/> submits what was built (one system call for both) instead of needing <see cref="Submit"/> first.</summary>
    public virtual bool SleepSubmits => false;

    /// <summary>Ring thread, about to sleep: true when the completion queue must be looked at once more first.</summary>
    public virtual bool PrepareSleep() => false;

    /// <summary>
    /// Ring thread: blocks until a completion is queued, <see cref="Wake"/> is called, or <paramref name="nanoseconds"/> have
    /// passed: the bound against a lost wake-up (<see cref="SafetyNanoseconds"/>), a brief look again (<see
    /// cref="BriefMilliseconds"/>), or the time of the ring's next alarm.
    /// </summary>
    /// <returns>Whether the system said that the time was over. False when it did not, or may not say: the clock tells then. Windows alone may be ahead of it, by a millisecond: one sleep in some hundreds.</returns>
    public abstract bool Sleep(long nanoseconds);

    /// <summary>A sleep ends after this long at the latest: a lost wake-up (Linux 7.2 and 7.3, DEFER_TASKRUN) costs this at most.</summary>
    internal const long SafetyNanoseconds = 1_000_000_000;

    /// <summary>A brief sleep ends after about this long at the latest (the caller has something to look at again).</summary>
    internal const int BriefMilliseconds = 2;

    // What a wake-up signals (an event, an eventfd, a futex word) is used by other threads: counted, so that it is
    // freed by the last one out, never under a thread that took the right to wake the ring and is about to signal it.
    private int _wakeRefs = 1; // the engine's reference (let go by Dispose) and those of the threads signaling right now

    /// <summary>Any thread: ends the current or next <see cref="Sleep"/>; nothing once the engine is disposed.</summary>
    public void Wake()
    {
        if (!TryReferenceWake())
            return;
        Interlocked.Increment(ref WakesSent);
        SendWake();
        ReleaseWake();
    }

    /// <summary>Signals what <see cref="Sleep"/> waits for (a reference is held).</summary>
    protected abstract void SendWake();

    /// <summary>Frees what a wake-up signals: the last reference is gone.</summary>
    protected abstract void FreeWake();

    /// <summary>Takes a reference on what a wake-up signals, unless it is freed already (the count reached 0).</summary>
    protected bool TryReferenceWake()
    {
        int refs = Volatile.Read(ref _wakeRefs);
        while (refs > 0)
        {
            int seen = Interlocked.CompareExchange(ref _wakeRefs, refs + 1, refs);
            if (seen == refs)
                return true;
            refs = seen;
        }

        return false;
    }

    /// <summary>Lets a reference go; <see cref="Dispose"/> lets go the engine's own, once.</summary>
    protected void ReleaseWake()
    {
        if (Interlocked.Decrement(ref _wakeRefs) == 0)
            FreeWake();
    }

    // ---- Lifetime ------------------------------------------------------------------------------------

    /// <summary>
    /// Waits for every operation still in flight (their completions are discarded), then frees everything but the
    /// slab: leases may still read it (<see cref="SlabReleasable"/>, <see cref="FreeSlab"/>).
    /// </summary>
    public abstract void Dispose();

    /// <summary>Set by <see cref="Dispose"/>: the kernel can no longer write into the slab (false: it is never freed).</summary>
    public bool SlabReleasable { get; protected set; }

    /// <summary>Whether the slab was freed (tests).</summary>
    internal bool SlabFreed => _bufferCount > 0 && Volatile.Read(ref _slab) == 0;

    /// <summary>Frees the slab, once: when the kernel can no longer write into it, and no lease reads it any more.</summary>
    public void FreeSlab()
    {
        nint slab = Interlocked.Exchange(ref _slab, 0);
        if (slab != 0)
        {
            LargeBuffers.Free(slab, (nuint)_bufferCount * (nuint)_bufferSize);
            Interlocked.Decrement(ref s_liveSlabs);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void ThrowIfFailed(int hr)
    {
        if (hr < 0)
            Throw(hr);

        static void Throw(int hr) => throw new IoRingException(hr, -1);
    }
}

/// <summary>io_uring cannot be used by this process: the pool falls back to <see cref="ThreadEngine"/>.</summary>
internal sealed class UringUnavailableException(string reason, bool isForNow = false) : Exception(reason)
{
    /// <summary>It lacks something that it may have later.</summary>
    public bool IsForNow { get; } = isForNow;
}
