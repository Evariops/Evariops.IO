using System.Runtime.CompilerServices;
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
    internal long WaitTimeouts; // waits that ended on their safety timeout instead of a completion or a wake-up
    internal long WakesSent;    // wake-ups sent by other threads (one system call each)

    protected RingEngine(int bufferCount, int bufferSize)
    {
        _bufferCount = bufferCount;
        _bufferSize = bufferSize;
        if (bufferCount > 0)
        {
            _slab = RawMemory.AlignedAlloc((nuint)bufferCount * (nuint)bufferSize, 4096);
            Interlocked.Increment(ref s_liveSlabs);
        }
    }

    private static int s_liveSlabs;

    /// <summary>Slabs allocated and not freed yet, in the process (tests).</summary>
    internal static int LiveSlabs => Volatile.Read(ref s_liveSlabs);

    // ---- Platform -----------------------------------------------------------------------------------

    protected const string Requirement = "Evariops.IO.Rings requires Windows 11 24H2, Windows Server 2025 or later, or Linux.";

    /// <summary>Whether this machine can run a pool: a 64-bit process on Linux, or on a Windows with I/O rings of version 4.</summary>
    public static bool IsSupported => Environment.Is64BitProcess && (OperatingSystem.IsLinux() || IoRingEngine.IsAvailable);

    public static void ThrowIfUnsupported()
    {
        if (!Environment.Is64BitProcess)
            throw new PlatformNotSupportedException("Evariops.IO.Rings requires a 64-bit process.");
        if (!OperatingSystem.IsLinux())
            IoRingEngine.ThrowIfUnavailable();
    }

    /// <summary>What this machine offers the rings (the benchmark records it).</summary>
    public static string PlatformDescription =>
        OperatingSystem.IsLinux() ? UringEngine.Refusal() is { } refusal ? $"threads (io_uring unavailable: {refusal})" : "io_uring" : IoRingEngine.Describe();

    /// <summary>
    /// The engine of one ring. Linux: io_uring, or blocking system calls on worker threads when io_uring is not
    /// available to this process (sysctl, seccomp, old kernel, locked-memory limit) or is switched off.
    /// </summary>
    /// <param name="submissionQueueSize">Operations the ring keeps in the kernel at once.</param>
    /// <param name="options">The pool's options.</param>
    /// <param name="threadsReason">Linux: why this ring must run on worker threads (the other rings of its pool do), or null.</param>
    public static RingEngine Create(int submissionQueueSize, RingPoolOptions options, string? threadsReason = null)
    {
        if (!OperatingSystem.IsLinux())
            return new IoRingEngine(submissionQueueSize, options);
        if (threadsReason is not null)
            return new ThreadEngine(submissionQueueSize, options, threadsReason);
        if (options.LinuxBackend == LinuxBackend.Threads)
            return new ThreadEngine(submissionQueueSize, options, "threads requested by the options");
        if (UringEngine.Refusal() is { } refusal)
            return new ThreadEngine(submissionQueueSize, options, refusal);
        try
        {
            RaceWindow.At(RaceWindow.UringCreating);
            return new UringEngine(submissionQueueSize, options);
        }
        catch (UringUnavailableException e)
        {
            return new ThreadEngine(submissionQueueSize, options, e.Message);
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
    protected nint MemoryOf(IoOp op) => op.Buffer >= 0 ? Buffer(op.Buffer) : op.Address;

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

    // ---- Submitting and popping ---------------------------------------------------------------------

    /// <summary>Hands every built operation to the kernel (one syscall), without waiting.</summary>
    public abstract void Submit();

    /// <summary>Pops up to <c>completions.Length</c> completions; returns how many.</summary>
    public abstract int TryPopMany(Span<RingCompletion> completions);

    /// <summary>
    /// Whether a completion can be popped right now (a cheap look, no system call), for the spin of a ring that is
    /// about to sleep. The spin is Linux only (<see cref="RingPoolOptions.AdaptiveSpinLimit"/>).
    /// </summary>
    public abstract bool HasCompletions { get; }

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
    /// Ring thread: blocks until a completion is queued or <see cref="Wake"/> is called.
    /// <paramref name="brief"/>: also wake after <see cref="BriefMilliseconds"/> at the latest.
    /// </summary>
    public abstract void Sleep(bool brief = false);

    /// <summary>A brief sleep ends after about this long at the latest (the caller has something to look at again).</summary>
    protected const int BriefMilliseconds = 2;

    /// <summary>Any thread: ends the current or next <see cref="Sleep"/>.</summary>
    public abstract void Wake();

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
            RawMemory.AlignedFree(slab);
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
internal sealed class UringUnavailableException(string reason) : Exception(reason);
