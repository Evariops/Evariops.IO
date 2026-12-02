using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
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
internal abstract unsafe class RingEngine : IDisposable
{
    private byte* _slab;
    private readonly int _bufferCount;
    private readonly int _bufferSize;
    protected int _unsubmitted;
    protected int _inFlight;

    protected RingEngine(int bufferCount, int bufferSize)
    {
        _bufferCount = bufferCount;
        _bufferSize = bufferSize;
        if (bufferCount > 0)
            _slab = (byte*)NativeMemory.AlignedAlloc((nuint)bufferCount * (nuint)bufferSize, 4096);
    }

    public static RingEngine Create(int submissionQueueSize, RingPoolOptions options) =>
        OperatingSystem.IsLinux()
            ? new UringEngine(submissionQueueSize, options)
            : new IoRingEngine(submissionQueueSize, options);

    public int BufferCount => _bufferCount;

    public int BufferSize => _bufferSize;

    public abstract bool RegisteredBuffers { get; }

    public int Unsubmitted => _unsubmitted;

    /// <summary>Operations built (submitted or not) and not yet popped.</summary>
    public int InFlight => _inFlight;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public byte* Buffer(int index) => _slab + (nint)index * _bufferSize;

    /// <summary>The slab, for registration with the kernel.</summary>
    protected byte* Slab => _slab;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    protected void Built()
    {
        _unsubmitted++;
        _inFlight++;
    }

    // ---- Building: each returns a negative HRESULT when the operation could not be built ------------

    /// <summary>Reads into slab buffer <paramref name="buffer"/>, or into <paramref name="raw"/> when buffer is -1.</summary>
    public abstract int TryBuildRead(in IORING_HANDLE_REF file, long offset, int buffer, byte* raw, int length, nuint userData);

    public abstract int TryBuildWrite(in IORING_HANDLE_REF file, long offset, int buffer, byte* raw, int length, bool writeThrough, nuint userData);

    /// <summary>One operation for <paramref name="count"/> 4 KiB pages (<see cref="IoOp.SetPages"/> lays out the list); <paramref name="gather"/> = write.</summary>
    public abstract int TryBuildScatterGather(in IORING_HANDLE_REF file, long offset, ulong* pages, int count, bool gather, bool writeThrough, nuint userData);

    public abstract int TryBuildFlush(in IORING_HANDLE_REF file, int mode, bool afterPreceding, nuint userData);

    public abstract int TryBuildCancel(in IORING_HANDLE_REF file, nuint target, nuint userData);

    // ---- Submitting and popping ---------------------------------------------------------------------

    /// <summary>Hands every built operation to the kernel (one syscall), without waiting.</summary>
    public abstract void Submit();

    /// <summary>Submits and blocks until <paramref name="count"/> completions are queued (or the timeout).</summary>
    public abstract void SubmitAndWait(int count, uint milliseconds);

    /// <summary>Pops one completion.</summary>
    public abstract bool TryPop(out RingCompletion completion);

    // ---- Threads --------------------------------------------------------------------------------------

    /// <summary>Called once on the ring thread before its loop starts.</summary>
    public virtual void Attach()
    {
    }

    /// <summary>Whether a thread other than the ring thread may build and submit (while holding the ring's turn).</summary>
    public virtual bool AcceptsOtherSubmitters => true;

    /// <summary>Ring thread, about to sleep: true when the completion queue must be looked at once more first.</summary>
    public abstract bool PrepareSleep();

    /// <summary>Ring thread: blocks until a completion is queued or <see cref="Wake"/> is called.</summary>
    public abstract void Sleep();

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
        NativeMemory.AlignedFree(_slab);
        _slab = null;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void ThrowIfFailed(int hr)
    {
        if (hr < 0)
            Throw(hr);

        static void Throw(int hr) => throw new IoRingException(hr, -1);
    }
}
