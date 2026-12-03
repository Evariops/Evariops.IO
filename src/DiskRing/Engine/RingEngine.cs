using System.Runtime.CompilerServices;
using DiskRing.Interop;

namespace DiskRing;

/// <summary>One completion popped from a ring, in the same terms on every platform.</summary>
/// <param name="UserData">The id given when the operation was built.</param>
/// <param name="Status">HRESULT: negative on failure (see <see cref="Linux.StatusFromErrno"/> on Linux).</param>
/// <param name="Bytes">Bytes transferred.</param>
internal readonly record struct RingCompletion(nuint UserData, int Status, int Bytes);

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
            _slab = RawMemory.AlignedAlloc((nuint)bufferCount * (nuint)bufferSize, 4096);
    }

    /// <summary>
    /// The engine of one ring. Linux: io_uring, or blocking system calls on worker threads when io_uring is not
    /// available to this process (sysctl, seccomp, old kernel, locked-memory limit) or is switched off.
    /// </summary>
    public static RingEngine Create(int submissionQueueSize, RingPoolOptions options)
    {
        if (!OperatingSystem.IsLinux())
            return new IoRingEngine(submissionQueueSize, options);
        if (options.LinuxBackend == LinuxBackend.Threads)
            return new ThreadEngine(submissionQueueSize, options, "threads requested by the options");
        if (IoRingPlatform.LinuxRefusal() is { } refusal)
            return new ThreadEngine(submissionQueueSize, options, refusal);
        try
        {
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

    public abstract bool RegisteredBuffers { get; }

    public int Unsubmitted => _unsubmitted;

    /// <summary>Operations built (submitted or not) and not yet popped.</summary>
    public int InFlight => _inFlight;

    /// <summary>The address of slab buffer <paramref name="index"/>.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public nint Buffer(int index) => _slab + (nint)index * _bufferSize;

    /// <summary>The slab, for registration with the kernel.</summary>
    protected nint Slab => _slab;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    protected void Built()
    {
        _unsubmitted++;
        _inFlight++;
    }

    // ---- Building: each returns a negative HRESULT when the operation could not be built ------------

    /// <summary>Reads into slab buffer <paramref name="buffer"/>, or at the address <paramref name="raw"/> when buffer is -1.</summary>
    public abstract int TryBuildRead(in IORING_HANDLE_REF file, long offset, int buffer, nint raw, int length, nuint userData);

    public abstract int TryBuildWrite(in IORING_HANDLE_REF file, long offset, int buffer, nint raw, int length, bool writeThrough, nuint userData);

    /// <summary>
    /// One operation over <paramref name="count"/> segments laid out by <see cref="IoOp.SetPages"/> at the address
    /// <paramref name="pages"/>: 4 KiB page addresses on Windows, iovecs (contiguous pages merged) on Linux;
    /// <paramref name="gather"/> = write.
    /// </summary>
    public abstract int TryBuildScatterGather(in IORING_HANDLE_REF file, long offset, nint pages, int count, int bytes, bool gather, bool writeThrough, nuint userData);

    public abstract int TryBuildFlush(in IORING_HANDLE_REF file, int mode, bool afterPreceding, nuint userData);

    public abstract int TryBuildCancel(in IORING_HANDLE_REF file, nuint target, nuint userData);

    /// <summary>
    /// Whether the engine itself holds a flush issued "after preceding operations" until they complete. When it
    /// does not, <see cref="RingThread"/> holds the flush back itself (io_uring's drain would also wait for the
    /// wake-up request that always sits in the ring, so it never starts).
    /// </summary>
    public virtual bool KernelOrdersFlushes => true;

    // ---- Submitting and popping ---------------------------------------------------------------------

    /// <summary>Hands every built operation to the kernel (one syscall), without waiting.</summary>
    public abstract void Submit();

    /// <summary>Submits and blocks until <paramref name="count"/> completions are queued (or the timeout).</summary>
    public abstract void SubmitAndWait(int count, uint milliseconds);

    /// <summary>Pops one completion.</summary>
    public abstract bool TryPop(out RingCompletion completion);

    /// <summary>Pops up to <c>completions.Length</c> completions; returns how many.</summary>
    public virtual int TryPopMany(Span<RingCompletion> completions)
    {
        int n = 0;
        while (n < completions.Length && TryPop(out completions[n]))
            n++;
        return n;
    }

    /// <summary>Whether a completion can be popped right now (a cheap look, no system call).</summary>
    public abstract bool HasCompletions { get; }

    /// <summary>Whether <see cref="HasCompletions"/> really looks; otherwise only popping tells.</summary>
    public virtual bool PeeksCompletions => true;

    // ---- Threads --------------------------------------------------------------------------------------

    /// <summary>Called once on the ring thread before its loop starts.</summary>
    public virtual void Attach()
    {
    }

    /// <summary>Whether <see cref="Sleep"/> submits what was built (one system call for both) instead of needing <see cref="Submit"/> first.</summary>
    public virtual bool SleepSubmits => false;

    /// <summary>Ring thread, about to sleep: true when the completion queue must be looked at once more first.</summary>
    public abstract bool PrepareSleep();

    /// <summary>
    /// Ring thread: blocks until a completion is queued or <see cref="Wake"/> is called. <paramref name="batch"/> &gt; 1:
    /// the caller would rather be woken once that many completions are queued (a hint, see RingPoolOptions.MinWait).
    /// <paramref name="brief"/>: also wake after <see cref="BriefMilliseconds"/> at the latest.
    /// </summary>
    public abstract void Sleep(int batch, bool brief = false);

    /// <summary>A brief sleep ends after about this long at the latest (the caller has something to look at again).</summary>
    protected const int BriefMilliseconds = 2;

    /// <summary>Any thread: ends the current or next <see cref="Sleep"/>.</summary>
    public abstract void Wake();

    // ---- Lifetime ------------------------------------------------------------------------------------

    /// <summary>Waits for every operation still in flight; their completions are discarded.</summary>
    public void DrainDiscarding()
    {
        while (_inFlight > 0)
        {
            SubmitAndWait(_inFlight, 1000);
            while (TryPop(out _))
            {
            }
        }
    }

    public abstract void Dispose();

    /// <summary>Frees the slab: only once the kernel can no longer write into it.</summary>
    protected void FreeSlab()
    {
        RawMemory.AlignedFree(_slab);
        _slab = 0;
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
