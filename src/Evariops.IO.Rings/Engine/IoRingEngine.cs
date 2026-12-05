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

    private static IORING_CAPABILITIES? s_capabilities;

    private static IORING_CAPABILITIES Capabilities => s_capabilities ??= QueryCapabilities();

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

    public IoRingEngine(int submissionQueueSize, RingPoolOptions options)
        : base(options.Buffers, options.BufferSize)
    {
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

    public override string Description => "IoRing";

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

    /// <summary>
    /// Buffers are passed by address. Registering them with the kernel made no measurable difference and would pin
    /// every page up front.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static IORING_BUFFER_REF BufferRef(nint address) => new() { Kind = IORING_REF_RAW, Address = address };

    /// <summary>Scatter/gather: one address per page (FILE_SEGMENT_ELEMENT).</summary>
    protected override int Build(IoOp op, nint file, nuint userData)
    {
        int writeFlags = op.WriteThrough ? FILE_WRITE_FLAGS_WRITE_THROUGH : 0;
        return op.Kind switch
        {
            OpKind.Read => BuildIoRingReadFile(_handle, FileRef(file), BufferRef(MemoryOf(op)), (uint)op.Length, (ulong)op.Offset, userData, 0),
            OpKind.Write => BuildIoRingWriteFile(_handle, FileRef(file), BufferRef(MemoryOf(op)), (uint)op.Length, (ulong)op.Offset, writeFlags, userData, 0),
            OpKind.ReadScatter => BuildIoRingReadFileScatter(_handle, FileRef(file), (uint)op.Segments, op.Address, (uint)op.Length, (ulong)op.Offset, userData, 0),
            OpKind.WriteGather => BuildIoRingWriteFileGather(_handle, FileRef(file), (uint)op.Segments, op.Address, (uint)op.Length, (ulong)op.Offset, writeFlags, userData, 0),
            _ => BuildIoRingFlushFile(_handle, FileRef(file), op.FlushMode, userData, 0),
        };
    }

    protected override int BuildCancel(nint file, nuint target, nuint userData) =>
        BuildIoRingCancelRequest(_handle, FileRef(file), target, userData);

    // ---- Submitting and popping -----------------------------------------------------------------

    public override void Submit()
    {
        if (_unsubmitted == 0)
            return;
        uint submitted = 0;
        KernelCalls++;
        int hr = SubmitIoRing(_handle, 0, 0, ref submitted);
        _unsubmitted -= (int)submitted;
        ThrowIfFailed(hr);
    }

    /// <summary>User mode, no syscall.</summary>
    public override int TryPopMany(Span<RingCompletion> completions)
    {
        int n = 0;
        while (n < completions.Length && PopIoRingCompletion(_handle, out IORING_CQE cqe) == S_OK)
            completions[n++] = new RingCompletion(cqe.UserData, cqe.ResultCode, (int)cqe.Information);
        _inFlight -= n;
        return n;
    }

    /// <summary>The Windows ring has no way to peek, and the spin that would ask is Linux only.</summary>
    public override bool HasCompletions => false;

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
    /// shows in WaitTimeouts, as on Linux, instead of a ring that never wakes. Brief: rounded up to the timer tick.
    /// </summary>
    public override void Sleep(bool brief = false)
    {
        KernelCalls++;
        uint result = WaitForEither(_completionEvent, _wakeEvent, brief ? BriefMilliseconds : WaitTimeoutMilliseconds);
        if (result == WAIT_TIMEOUT && !brief && _inFlight > 0)
            WaitTimeouts++;
        else if (result == WAIT_FAILED)
            ThrowLastError();
    }

    private const uint WaitTimeoutMilliseconds = 1000;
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
