using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using DiskRing.Interop;
using static DiskRing.Interop.Native;

namespace DiskRing;

/// <summary>
/// Mechanism only: one Windows I/O ring, its registered buffer slab, SQE building and CQE popping.
/// No policy (when to submit, when to sleep): that belongs to <see cref="RingThread"/>.
/// Not thread-safe: owned by a single thread.
/// </summary>
internal sealed unsafe class RingEngine : IDisposable
{
    private const nuint ControlUserData = 0xFFFF_FFFF; // above any in-flight id

    private nint _handle;
    private byte* _slab;
    private IORING_BUFFER_INFO* _bufferInfo;
    private readonly int _bufferCount;
    private readonly int _bufferSize;
    private readonly bool _registered;
    private int _unsubmitted;
    private int _inFlight;
    private bool _controlDone;
    private int _controlResult;

    public RingEngine(int submissionQueueSize, int bufferCount, int bufferSize, bool registerBuffers, bool skipBuilderChecks)
    {
        IoRingPlatform.ThrowIfUnsupported();
        IoRingCapabilities caps = IoRingPlatform.Capabilities;
        if (submissionQueueSize < 1 || submissionQueueSize > Math.Min(caps.MaxSubmissionQueueSize, caps.MaxCompletionQueueSize / 2))
            throw new ArgumentOutOfRangeException(nameof(submissionQueueSize));

        _bufferCount = bufferCount;
        _bufferSize = bufferSize;
        IORING_CREATE_FLAGS flags = default;
        if (skipBuilderChecks)
            flags.Advisory = IORING_CREATE_SKIP_BUILDER_PARAM_CHECKS;

        nint handle;
        ThrowIfFailed(CreateIoRing(caps.MaxVersion, flags, (uint)submissionQueueSize, (uint)submissionQueueSize * 2, &handle));
        _handle = handle;
        try
        {
            if (bufferCount > 0)
            {
                nuint bytes = (nuint)bufferCount * (nuint)bufferSize;
                _slab = (byte*)NativeMemory.AlignedAlloc(bytes, 4096);
                if (registerBuffers)
                {
                    NativeMemory.Clear(_slab, bytes); // registration pins every page: fault them in now
                    _registered = TryRegisterBuffers();
                }
            }
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public int BufferCount => _bufferCount;

    public int BufferSize => _bufferSize;

    public bool RegisteredBuffers => _registered;

    public int Unsubmitted => _unsubmitted;

    /// <summary>Operations built (submitted or not) and not yet popped.</summary>
    public int InFlight => _inFlight;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public byte* Buffer(int index) => _slab + (nint)index * _bufferSize;

    public void SetCompletionEvent(nint handle) => ThrowIfFailed(SetIoRingCompletionEvent(_handle, handle));

    // ---- Building -------------------------------------------------------------------------------

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private IORING_BUFFER_REF BufferRef(int buffer, byte* raw)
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

    /// <summary>Reads into slab buffer <paramref name="buffer"/>, or into <paramref name="raw"/> when buffer is -1.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int TryBuildRead(in IORING_HANDLE_REF file, long offset, int buffer, byte* raw, int length, nuint userData)
    {
        int hr = BuildIoRingReadFile(_handle, file, BufferRef(buffer, raw), (uint)length, (ulong)offset, userData, 0);
        if (hr >= 0)
            Built();
        return hr;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int TryBuildWrite(in IORING_HANDLE_REF file, long offset, int buffer, byte* raw, int length, bool writeThrough, nuint userData)
    {
        int hr = BuildIoRingWriteFile(_handle, file, BufferRef(buffer, raw), (uint)length, (ulong)offset,
            writeThrough ? FILE_WRITE_FLAGS_WRITE_THROUGH : 0, userData, 0);
        if (hr >= 0)
            Built();
        return hr;
    }

    /// <summary>One operation for <paramref name="count"/> page buffers; <paramref name="gather"/> = write.</summary>
    public int TryBuildScatterGather(in IORING_HANDLE_REF file, long offset, ulong* pages, int count, bool gather, bool writeThrough, nuint userData)
    {
        uint bytes = (uint)count * 4096;
        int hr = gather
            ? BuildIoRingWriteFileGather(_handle, file, (uint)count, pages, bytes, (ulong)offset, writeThrough ? FILE_WRITE_FLAGS_WRITE_THROUGH : 0, userData, 0)
            : BuildIoRingReadFileScatter(_handle, file, (uint)count, pages, bytes, (ulong)offset, userData, 0);
        if (hr >= 0)
            Built();
        return hr;
    }

    public int TryBuildFlush(in IORING_HANDLE_REF file, int mode, bool afterPreceding, nuint userData)
    {
        int hr = BuildIoRingFlushFile(_handle, file, mode, userData, afterPreceding ? IOSQE_FLAGS_DRAIN_PRECEDING_OPS : 0);
        if (hr >= 0)
            Built();
        return hr;
    }

    public int TryBuildCancel(in IORING_HANDLE_REF file, nuint target, nuint userData)
    {
        int hr = BuildIoRingCancelRequest(_handle, file, target, userData);
        if (hr >= 0)
            Built();
        return hr;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Built()
    {
        _unsubmitted++;
        _inFlight++;
    }

    // ---- Submitting and popping -----------------------------------------------------------------

    /// <summary>Hands every built operation to the kernel (one syscall), without waiting.</summary>
    public void Submit()
    {
        if (_unsubmitted == 0)
            return;
        uint submitted = 0;
        int hr = SubmitIoRing(_handle, 0, 0, &submitted);
        _unsubmitted -= (int)submitted;
        ThrowIfFailed(hr);
    }

    /// <summary>Submits and blocks until <paramref name="count"/> completions are queued (or the timeout).</summary>
    public void SubmitAndWait(int count, uint milliseconds)
    {
        uint submitted = 0;
        int hr = SubmitIoRing(_handle, (uint)Math.Clamp(count, 1, Math.Max(1, _inFlight)), milliseconds, &submitted);
        _unsubmitted -= (int)submitted;
        if (hr < 0 && hr != unchecked((int)0x800705B4) /* ERROR_TIMEOUT: what SubmitIoRing returns */ && hr != unchecked((int)0x80070102) /* WAIT_TIMEOUT */)
            ThrowIfFailed(hr);
    }

    /// <summary>Pops one completion (user mode, no syscall).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryPop(out IORING_CQE cqe)
    {
        IORING_CQE local;
        if (PopIoRingCompletion(_handle, &local) != S_OK)
        {
            cqe = default;
            return false;
        }

        _inFlight--;
        cqe = local;
        return true;
    }

    // ---- Registration ---------------------------------------------------------------------------

    private bool TryRegisterBuffers()
    {
        _bufferInfo = (IORING_BUFFER_INFO*)NativeMemory.Alloc((nuint)_bufferCount, (nuint)sizeof(IORING_BUFFER_INFO));
        for (int i = 0; i < _bufferCount; i++)
        {
            _bufferInfo[i].Address = Buffer(i);
            _bufferInfo[i].Length = (uint)_bufferSize;
        }

        if (BuildIoRingRegisterBuffers(_handle, (uint)_bufferCount, _bufferInfo, ControlUserData) < 0)
            return false;

        Built();
        _controlDone = false;
        while (!_controlDone)
        {
            SubmitAndWait(1, INFINITE);
            while (TryPop(out IORING_CQE cqe))
            {
                if (cqe.UserData == ControlUserData)
                {
                    _controlDone = true;
                    _controlResult = cqe.ResultCode;
                }
            }
        }

        return _controlResult >= 0;
    }

    // ---- Lifetime -------------------------------------------------------------------------------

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

    public void Dispose()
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
        if (idle)
        {
            NativeMemory.AlignedFree(_slab);
            NativeMemory.Free(_bufferInfo);
            _slab = null;
            _bufferInfo = null;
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
