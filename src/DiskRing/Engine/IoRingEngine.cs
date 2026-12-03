using System.Runtime.CompilerServices;
using DiskRing.Interop;
using static DiskRing.Interop.Native;

namespace DiskRing;

/// <summary>
/// The Windows I/O ring (IoRing, Windows 11). The ring thread sleeps on two events: the ring's completion
/// event and a wake event for work posted by other threads.
/// </summary>
internal sealed class IoRingEngine : RingEngine
{
    private const nuint ControlUserData = 0xFFFF_FFFF; // above any in-flight id

    private nint _handle;
    private nint _bufferInfo; // IORING_BUFFER_INFO[BufferCount], native: the kernel reads it when the registration is submitted
    private readonly bool _registered;
    private readonly nint _wakeEvent;
    private readonly nint _completionEvent;
    private readonly bool _manualResetCompletion;
    private bool _controlDone;
    private int _controlResult;

    public IoRingEngine(int submissionQueueSize, RingPoolOptions options)
        : base(options.Buffers, options.BufferSize)
    {
        IoRingPlatform.ThrowIfUnsupported();
        IoRingCapabilities caps = IoRingPlatform.Capabilities;
        if (submissionQueueSize < 1 || submissionQueueSize > Math.Min(caps.MaxSubmissionQueueSize, caps.MaxCompletionQueueSize / 2))
            throw new ArgumentOutOfRangeException(nameof(submissionQueueSize));

        bool batchedWaits = options.WaitMode == RingWaitMode.Batched;
        _manualResetCompletion = options.ManualResetCompletionEvent && !batchedWaits;
        IORING_CREATE_FLAGS flags = default;
        if (options.SkipBuilderChecks)
            flags.Advisory = IORING_CREATE_SKIP_BUILDER_PARAM_CHECKS;

        ThrowIfFailed(CreateIoRing(caps.MaxVersion, flags, (uint)submissionQueueSize, (uint)submissionQueueSize * 2, out nint handle));
        _handle = handle;
        try
        {
            if (options.Buffers > 0 && options.RegisterBuffers)
            {
                RawMemory.Clear(Slab, (nuint)options.Buffers * (nuint)options.BufferSize); // registration pins every page: fault them in now
                _registered = TryRegisterBuffers();
            }

            _wakeEvent = CreateEventW(0, 0, 0, 0);
            _completionEvent = CreateEventW(0, _manualResetCompletion ? 1 : 0, 0, 0);
            if (!batchedWaits)
                ThrowIfFailed(SetIoRingCompletionEvent(_handle, _completionEvent));
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public override bool RegisteredBuffers => _registered;

    public override string Description => "IoRing";

    // ---- Building -------------------------------------------------------------------------------

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private IORING_BUFFER_REF BufferRef(int buffer, nint raw)
    {
        IORING_BUFFER_REF r = default;
        if (buffer >= 0 && _registered)
        {
            r.Kind = IORING_REF_REGISTERED;
            r.BufferIndex = (uint)buffer;
        }
        else
        {
            r.Kind = IORING_REF_RAW;
            r.Address = buffer >= 0 ? Buffer(buffer) : raw;
        }

        return r;
    }

    public override int TryBuildRead(in IORING_HANDLE_REF file, long offset, int buffer, nint raw, int length, nuint userData)
    {
        int hr = BuildIoRingReadFile(_handle, file, BufferRef(buffer, raw), (uint)length, (ulong)offset, userData, 0);
        if (hr >= 0)
            Built();
        return hr;
    }

    public override int TryBuildWrite(in IORING_HANDLE_REF file, long offset, int buffer, nint raw, int length, bool writeThrough, nuint userData)
    {
        int hr = BuildIoRingWriteFile(_handle, file, BufferRef(buffer, raw), (uint)length, (ulong)offset,
            writeThrough ? FILE_WRITE_FLAGS_WRITE_THROUGH : 0, userData, 0);
        if (hr >= 0)
            Built();
        return hr;
    }

    /// <summary><paramref name="pages"/>: one address per page (FILE_SEGMENT_ELEMENT).</summary>
    public override int TryBuildScatterGather(in IORING_HANDLE_REF file, long offset, nint pages, int count, int bytes, bool gather, bool writeThrough, nuint userData)
    {
        int hr = gather
            ? BuildIoRingWriteFileGather(_handle, file, (uint)count, pages, (uint)bytes, (ulong)offset, writeThrough ? FILE_WRITE_FLAGS_WRITE_THROUGH : 0, userData, 0)
            : BuildIoRingReadFileScatter(_handle, file, (uint)count, pages, (uint)bytes, (ulong)offset, userData, 0);
        if (hr >= 0)
            Built();
        return hr;
    }

    public override int TryBuildFlush(in IORING_HANDLE_REF file, int mode, bool afterPreceding, nuint userData)
    {
        int hr = BuildIoRingFlushFile(_handle, file, mode, userData, afterPreceding ? IOSQE_FLAGS_DRAIN_PRECEDING_OPS : 0);
        if (hr >= 0)
            Built();
        return hr;
    }

    public override int TryBuildCancel(in IORING_HANDLE_REF file, nuint target, nuint userData)
    {
        int hr = BuildIoRingCancelRequest(_handle, file, target, userData);
        if (hr >= 0)
            Built();
        return hr;
    }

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

    public override void SubmitAndWait(int count, uint milliseconds)
    {
        uint submitted = 0;
        KernelCalls++;
        int hr = SubmitIoRing(_handle, (uint)Math.Clamp(count, 1, Math.Max(1, _inFlight)), milliseconds, ref submitted);
        _unsubmitted -= (int)submitted;
        if (hr < 0 && hr != unchecked((int)0x800705B4) /* ERROR_TIMEOUT: what SubmitIoRing returns */ && hr != unchecked((int)0x80070102) /* WAIT_TIMEOUT */)
            ThrowIfFailed(hr);
    }

    /// <summary>User mode, no syscall.</summary>
    public override bool TryPop(out RingCompletion completion)
    {
        if (PopIoRingCompletion(_handle, out IORING_CQE local) != S_OK)
        {
            completion = default;
            return false;
        }

        _inFlight--;
        completion = new RingCompletion(local.UserData, local.ResultCode, (int)local.Information);
        return true;
    }

    /// <summary>The Windows ring has no way to peek: unknown, so false (only used to tune the adaptive spin, which Windows does not use).</summary>
    public override bool HasCompletions => false;

    public override bool PeeksCompletions => false;

    // ---- Sleeping -------------------------------------------------------------------------------

    /// <summary>
    /// K-15: a manual-reset completion event stays signaled while the ring is busy (completions then skip the
    /// kernel's event lock). Clear it, then the caller looks at the queue once more: a completion published after
    /// that check signals it again.
    /// </summary>
    public override bool PrepareSleep()
    {
        if (!_manualResetCompletion)
            return false;
        ResetEvent(_completionEvent);
        return true;
    }

    public override void Sleep(int batch, bool brief = false)
    {
        KernelCalls++;
        WaitForEither(_completionEvent, _wakeEvent, brief ? BriefMilliseconds : INFINITE); // brief: rounded up to the system's timer tick
    }

    public override void Wake()
    {
        Interlocked.Increment(ref WakesSent);
        SetEvent(_wakeEvent);
    }

    // ---- Registration ---------------------------------------------------------------------------

    private bool TryRegisterBuffers()
    {
        _bufferInfo = RawMemory.Alloc<IORING_BUFFER_INFO>(BufferCount);
        Span<IORING_BUFFER_INFO> buffers = RawMemory.Span<IORING_BUFFER_INFO>(_bufferInfo, BufferCount);
        for (int i = 0; i < buffers.Length; i++)
        {
            buffers[i].Address = Buffer(i);
            buffers[i].Length = (uint)BufferSize;
        }

        if (BuildIoRingRegisterBuffers(_handle, (uint)BufferCount, _bufferInfo, ControlUserData) < 0)
            return false;

        Built();
        _controlDone = false;
        while (!_controlDone)
        {
            SubmitAndWait(1, INFINITE);
            while (TryPop(out RingCompletion cqe))
            {
                if (cqe.UserData == ControlUserData)
                {
                    _controlDone = true;
                    _controlResult = cqe.Status;
                }
            }
        }

        return _controlResult >= 0;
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
                DrainDiscarding();
                idle = true;
            }
            catch
            {
                // keep the memory alive below rather than risk the kernel writing into freed pages
            }
        }

        CloseIoRing(_handle);
        _handle = 0;
        if (_wakeEvent != 0)
            CloseHandle(_wakeEvent);
        if (_completionEvent != 0)
            CloseHandle(_completionEvent);
        if (idle)
        {
            FreeSlab();
            RawMemory.Free(_bufferInfo);
            _bufferInfo = 0;
        }
    }
}
