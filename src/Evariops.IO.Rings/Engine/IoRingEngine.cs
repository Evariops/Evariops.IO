using System.Runtime.CompilerServices;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

/// <summary>
/// The Windows I/O ring (IoRing, Windows 11). The ring thread sleeps on two events: the ring's completion
/// event and a wake event for work posted by other threads.
/// </summary>
internal sealed class IoRingEngine : RingEngine
{
    /// <summary>Windows 11 24H2 and Windows Server 2025: the first builds with I/O ring version 4 (scatter/gather).</summary>
    private const int MinWindowsBuild = 26100;

    /// <summary>Version 4 adds scatter/gather to the reads, writes and flushes of version 3: everything the library issues.</summary>
    private const int RequiredVersion = 400;

    private static readonly Once<IORING_CAPABILITIES> s_capabilities = new(QueryCapabilities);

    private static IORING_CAPABILITIES Capabilities => s_capabilities.Value;

    private static IORING_CAPABILITIES QueryCapabilities()
    {
        ThrowIfFailed(QueryIoRingCapabilities(out IORING_CAPABILITIES caps));
        return caps;
    }

    /// <summary>Whether this Windows has I/O rings of the version the library needs.</summary>
    public static bool IsAvailable
    {
        get
        {
            try
            {
                return OperatingSystem.IsWindowsVersionAtLeast(10, 0, MinWindowsBuild) && Capabilities.MaxVersion >= RequiredVersion;
            }
            catch (Exception e) when (e is DllNotFoundException or EntryPointNotFoundException or IOException)
            {
                return false;
            }
        }
    }

    public static void ThrowIfUnavailable()
    {
        if (!OperatingSystem.IsWindowsVersionAtLeast(10, 0, MinWindowsBuild))
            throw new PlatformNotSupportedException(Requirement);
        if (Capabilities.MaxVersion < RequiredVersion)
            throw new PlatformNotSupportedException($"{Requirement} The I/O ring of this system is version {Capabilities.MaxVersion}; Evariops.IO.Rings needs {RequiredVersion}.");
    }

    /// <summary>What the I/O ring of this machine offers (the benchmark records it).</summary>
    public static string Describe()
    {
        IORING_CAPABILITIES caps = Capabilities;
        return $"IoRing version {caps.MaxVersion}, queues up to {caps.MaxSubmissionQueueSize}/{caps.MaxCompletionQueueSize}, features 0x{caps.FeatureFlags:X}";
    }

    private nint _handle;
    private readonly nint _wakeEvent;
    private readonly nint _completionEvent;
    private readonly bool _registerBuffers;
    private bool _slabRegistered;

    public IoRingEngine(int submissionQueueSize, RingPoolOptions options)
        : base(options.Buffers, options.BufferSize)
    {
        _registerBuffers = options.RegisteredBuffers;
        try
        {
            ThrowIfUnavailable();
            IORING_CAPABILITIES caps = Capabilities;
            if (submissionQueueSize < 1 || submissionQueueSize > Math.Min(caps.MaxSubmissionQueueSize, caps.MaxCompletionQueueSize / 2))
                throw new ArgumentOutOfRangeException(nameof(submissionQueueSize));

            // At the version the bindings were written for, not the highest the system offers: a later version may
            // change what its callers see, and the library would get it without having been written for it.
            ThrowIfFailed(CreateIoRing(RequiredVersion, default, (uint)submissionQueueSize, (uint)submissionQueueSize * 2, out nint handle));
            _handle = handle;
            _wakeEvent = CreateEventW(0, 0, 0, 0);
            _completionEvent = CreateEventW(0, 1, 0, 0); // manual reset: see PrepareSleep
            if (_wakeEvent == 0 || _completionEvent == 0)
                ThrowLastError();
            ThrowIfFailed(SetIoRingCompletionEvent(_handle, _completionEvent));
        }
        catch
        {
            Dispose();  // the ring and its events, if they were created
            FreeSlab(); // allocated by the base constructor
            throw;
        }
    }

    public override string Description => _slabRegistered ? "IoRing (registered buffers)" : "IoRing";

    /// <summary>The id of the registration's completion: above any in-flight id, and not the cancellations' (RingThread).</summary>
    private const nuint RegisterUserData = 0xFFFF_FFFD;

    public override void Attach()
    {
        if (_registerBuffers && BufferCount > 0)
            RegisterSlab();
    }

    /// <summary>
    /// Ring thread, before its first operation: the slab as one registered buffer (operations on a buffer name it with an
    /// offset), its pages locked once instead of for every operation. Refused: the ring passes addresses as before. The
    /// registration counts as in flight until its completion is popped, here or, late, by the ring (which ignores it).
    /// </summary>
    private unsafe void RegisterSlab()
    {
        long bytes = (long)BufferCount * BufferSize; // 2 GiB at most (RingPoolOptions.Validated)
        IORING_BUFFER_INFO slab = new() { Address = Buffer(0), Length = (uint)bytes };
        int built = BuildIoRingRegisterBuffers(_handle, 1, &slab, RegisterUserData);
        if (built < 0)
        {
            CountRefused(bytes, $"the system refused to register the ring's buffers (0x{built:X8})");
            return;
        }

        _inFlight++;
        uint submitted = 0;
        KernelCalls++;
        _ = SubmitIoRing(_handle, 1, 1000, ref submitted);
        if (submitted == 0)
        {
            _unsubmitted++; // still queued: it goes with the next submission
            return;
        }

        // Submitted, and not done within the second: the call says that it failed, and the completion comes later. Counted as
        // still queued, it kept the ring from ever sleeping

        while (PopIoRingCompletion(_handle, out IORING_CQE cqe) == S_OK)
        {
            _inFlight--;
            if (cqe.UserData == RegisterUserData)
            {
                _slabRegistered = cqe.ResultCode >= 0;
                if (_slabRegistered)
                    CountSlabRegistered(bytes);
                else
                    CountRefused(bytes, $"the system refused to register the ring's buffers (0x{cqe.ResultCode:X8})");
            }
        }
    }

    /// <summary>The version the ring was created at (tests).</summary>
    internal int Version
    {
        get
        {
            ThrowIfFailed(GetIoRingInfo(_handle, out IORING_INFO info));
            return info.IoRingVersion;
        }
    }

    // ---- Building -------------------------------------------------------------------------------

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static IORING_HANDLE_REF FileRef(nint file) => new() { Kind = IORING_REF_RAW, Handle = file };

    /// <summary>A slab buffer by its offset in the registered slab, once registered; any other memory by address.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private IORING_BUFFER_REF BufferRef(IoOp op) => op.Buffer >= 0 && _slabRegistered
        ? new() { Kind = IORING_REF_REGISTERED, BufferIndex = 0, Offset = (uint)((long)op.Buffer * BufferSize) }
        : new() { Kind = IORING_REF_RAW, Address = MemoryOf(op) };

    // The rings of a pool share a file's handle until the file earns their own (RingFile.BecomesHot), and their ids are
    // their own (0 to Depth - 1). A cancellation names its target by file and user data, and the system looks it up among
    // the file object's requests whatever ring issued them: ring A cancelling its id 5 aborted ring B's id 5 on the same
    // file, a read nobody cancelled (found by the endurance trial, 10 December). Each engine tags its user data with a
    // number of its own, in the high half, taken off again on completion.
    private static int s_tags;
    private readonly nuint _tag = (nuint)(uint)Interlocked.Increment(ref s_tags) << 32;
    private const nuint TagMask = 0xFFFF_FFFF;

    /// <summary>Scatter/gather: one address per page (FILE_SEGMENT_ELEMENT).</summary>
    protected override int Build(IoOp op, nint file, nuint userData)
    {
        userData |= _tag;
        int writeFlags = op.WriteThrough ? FILE_WRITE_FLAGS_WRITE_THROUGH : 0;
        return op.Kind switch
        {
            OpKind.Read => BuildIoRingReadFile(_handle, FileRef(file), BufferRef(op), (uint)op.Length, (ulong)op.Offset, userData, 0),
            OpKind.Write => BuildIoRingWriteFile(_handle, FileRef(file), BufferRef(op), (uint)op.Length, (ulong)op.Offset, writeFlags, userData, 0),
            OpKind.ReadScatter => BuildIoRingReadFileScatter(_handle, FileRef(file), (uint)op.Segments, op.Address, (uint)op.Length, (ulong)op.Offset, userData, 0),
            OpKind.WriteGather => BuildIoRingWriteFileGather(_handle, FileRef(file), (uint)op.Segments, op.Address, (uint)op.Length, (ulong)op.Offset, writeFlags, userData, 0),
            _ => BuildIoRingFlushFile(_handle, FileRef(file), op.FlushMode, userData, 0),
        };
    }

    protected override int BuildCancel(nint file, nuint target, nuint userData) =>
        BuildIoRingCancelRequest(_handle, FileRef(file), target | _tag, userData | _tag);

    // ---- Submitting and popping -----------------------------------------------------------------

    public override void Submit()
    {
        if (_unsubmitted == 0)
            return;
        uint submitted = 0;
        KernelCalls++;
        int hr = SubmitIoRing(_handle, 0, 0, ref submitted);
        _unsubmitted -= (int)submitted;
        CountSubmitted((int)submitted);
        if (hr < 0)
            SubmissionFailed(hr);
    }

    /// <summary>
    /// The system is short of memory: what it did not take is still in the queue, and goes with the next call, as on Linux (EAGAIN, EBUSY). Thrown on the ring's thread,
    /// it ended the process. A moment is left to the system first: the ring comes back at once, with something still to submit.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void SubmissionFailed(int hr)
    {
        if (!MayPass(hr))
            ThrowIfFailed(hr);
        _ = WaitForSingleObject(_wakeEvent, 1); // work posted meanwhile is looked at next in any case
    }

    /// <summary>Whether a failure is one of want, which passes, rather than of a ring that is broken.</summary>
    internal static bool MayPass(int hr) => (uint)hr is 0x8007000E or 0x80070008 // out of memory: E_OUTOFMEMORY, ERROR_NOT_ENOUGH_MEMORY
        or 0x800705AA or 0x800705AD or 0x800705AE or 0x800705AF // ERROR_NO_SYSTEM_RESOURCES, the quotas of the working set and of the page file, ERROR_COMMITMENT_LIMIT
        or 0x80070718 or 0xD000009A or 0xD0000017; // ERROR_NOT_ENOUGH_QUOTA; STATUS_INSUFFICIENT_RESOURCES and STATUS_NO_MEMORY, as HRESULTs

    /// <summary>User mode, no syscall.</summary>
    public override int TryPopMany(Span<RingCompletion> completions)
    {
        int n = 0;
        while (n < completions.Length && PopIoRingCompletion(_handle, out IORING_CQE cqe) == S_OK)
            completions[n++] = new RingCompletion(cqe.UserData & TagMask, cqe.ResultCode, (int)cqe.Information);
        _inFlight -= n;
        return n;
    }

    // ---- Sleeping -------------------------------------------------------------------------------

    /// <summary>
    /// The completion event is manual-reset: it stays signaled while the ring is busy, so completions skip the
    /// kernel's event lock (a busy ring spends 9 % less CPU per read than with an auto-reset event). Clear it, then
    /// the caller looks at the queue once more: a completion published after that check signals it again.
    /// </summary>
    public override bool PrepareSleep()
    {
        // Reset before the caller's last look: a completion published after that look signals the event again
        ResetEvent(_completionEvent);
        return true;
    }

    /// <summary>
    /// Waits for a completion or a wake-up, a second at most: a lost wake-up (ours or the system's) costs a second and
    /// shows in WaitTimeouts, as on Linux, instead of a ring that never wakes. A shorter bound (a brief look again, an alarm) is rounded up to the millisecond, then to the timer tick.
    /// </summary>
    public override void Sleep(long nanoseconds, bool safety)
    {
        KernelCalls++;
        uint result = WaitForEither(_completionEvent, _wakeEvent, (uint)Math.Min(WaitTimeoutMilliseconds, (nanoseconds + 999_999) / 1_000_000));
        if (result == WAIT_TIMEOUT && safety && _inFlight > 0)
            WaitTimeouts++;
        else if (result == WAIT_FAILED)
            ThrowLastError();
    }

    private const uint WaitTimeoutMilliseconds = (uint)(SafetyNanoseconds / 1_000_000);
    private const uint WAIT_TIMEOUT = 0x102, WAIT_FAILED = 0xFFFFFFFF;

    [System.Diagnostics.CodeAnalysis.DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowLastError() => throw new IoRingException(unchecked((int)0x80070000) | System.Runtime.InteropServices.Marshal.GetLastSystemError(), -1); // the wait keeps no last error: best effort

    protected override void SendWake() => SetEvent(_wakeEvent);

    /// <summary>The events go together, when no thread signals the wake-up event any more.</summary>
    protected override void FreeWake()
    {
        if (_wakeEvent != 0)
            CloseHandle(_wakeEvent);
        if (_completionEvent != 0)
            CloseHandle(_completionEvent);
    }

    // ---- Lifetime -------------------------------------------------------------------------------

    public override void Dispose()
    {
        if (_handle == 0)
            return;

        bool idle = _inFlight == 0;
        if (!idle)
        {
            try
            {
                Drain();
                idle = true;
            }
            catch
            {
                // keep the memory alive below rather than risk the kernel writing into freed pages
            }
        }

        CloseIoRing(_handle);
        _handle = 0;
        ReleaseWake(); // the engine's reference: the events are closed now, or by the last thread still inside Wake
        SlabReleasable = idle;
    }

    /// <summary>Waits for every operation still in flight; their completions are discarded.</summary>
    private void Drain()
    {
        Span<RingCompletion> discarded = stackalloc RingCompletion[16];
        while (_inFlight > 0)
        {
            uint submitted = 0;
            KernelCalls++;
            int hr = SubmitIoRing(_handle, (uint)_inFlight, 1000, ref submitted);
            _unsubmitted -= (int)submitted;
            if (hr < 0 && hr != unchecked((int)0x800705B4) /* ERROR_TIMEOUT: what SubmitIoRing returns */ && hr != unchecked((int)0x80070102) /* WAIT_TIMEOUT */)
                ThrowIfFailed(hr);
            while (TryPopMany(discarded) > 0)
            {
            }
        }
    }
}
