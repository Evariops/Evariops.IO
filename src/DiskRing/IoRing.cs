using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using DiskRing.Interop;
using static DiskRing.Interop.Native;

namespace DiskRing;

public readonly record struct IoRingCapabilities(int MaxVersion, uint MaxSubmissionQueueSize, uint MaxCompletionQueueSize, int Features)
{
    public bool IsEmulated => (Features & IORING_FEATURE_UM_EMULATION) != 0;
}

/// <summary>
/// A Windows I/O ring that owns its memory: <see cref="Depth"/> slots, each one an aligned, pinned,
/// kernel-registered buffer of <see cref="BufferSize"/> bytes carrying at most one operation in flight.
/// </summary>
/// <remarks>
/// <para>Single owner by design: the thread that submits is the thread that reaps. Completions are
/// pulled by the caller (<c>foreach</c>), never pushed through callbacks or continuations, so there is
/// no completion thread and no thread hop. Parallelism lives in the device queue, not in threads;
/// scale out with one ring per thread.</para>
/// <para>Because a ring never has more than <see cref="Depth"/> operations in flight and its completion
/// queue is twice that size, the submission queue can never be full and the completion queue can never
/// overflow.</para>
/// </remarks>
public sealed unsafe partial class IoRing : IDisposable
{
    private const nuint ControlUserData = 0xFFFF_FFFF;   // slots are < 2^31, so this never collides
    private static IoRingCapabilities? s_capabilities;

    private nint _handle;
    private byte* _memory;
    private IORING_BUFFER_INFO* _bufferInfo;
    private readonly int _depth;
    private readonly int _bufferSize;
    private readonly bool _registered;

    private readonly Slot[] _slots;
    private readonly int[] _free;      // LIFO stack of free slots (hot buffers first)
    private int _freeCount;
    private readonly int[] _queue;     // completed reads (unordered reader) or issue-order FIFO (scan)
    private int _queueHead;
    private int _queueCount;

    private int _unsubmitted;          // built, not yet handed to the kernel
    private int _inFlight;             // built and not yet reaped
    private int _submitBatch;
    private bool _controlDone;
    private int _controlResult;
    private int _writeError;
    private long _writeErrorOffset;
    private ReaderMode _reader;
    private int _pendingWriteSlot = -1;
    private NativeMemoryManager?[]? _memoryManagers;

    public IoRing(int depth = 64, int bufferSize = 64 * 1024) : this(depth, bufferSize, registerBuffers: true)
    {
    }

    internal IoRing(int depth, int bufferSize, bool registerBuffers)
    {
        if (!Environment.Is64BitProcess || !OperatingSystem.IsWindowsVersionAtLeast(10, 0, 22000))
            throw new PlatformNotSupportedException("DiskRing requires a 64-bit process on Windows 11 or later.");

        IoRingCapabilities caps = Capabilities;
        ArgumentOutOfRangeException.ThrowIfLessThan(depth, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(depth, (int)Math.Min(caps.MaxSubmissionQueueSize, caps.MaxCompletionQueueSize / 2));
        if (bufferSize <= 0 || (bufferSize & 4095) != 0)
            throw new ArgumentOutOfRangeException(nameof(bufferSize), bufferSize, "Buffer size must be a positive multiple of 4096.");

        _depth = depth;
        _bufferSize = bufferSize;
        _submitBatch = Math.Max(1, depth / 4);
        _slots = new Slot[depth];
        _free = new int[depth];
        _queue = new int[depth];
        for (int i = depth - 1; i >= 0; i--)
            _free[_freeCount++] = i;

        nint handle;
        ThrowIfFailed(CreateIoRing(caps.MaxVersion, default, (uint)depth, (uint)depth * 2, &handle));
        _handle = handle;
        try
        {
            nuint bytes = (nuint)depth * (nuint)bufferSize;
            _memory = (byte*)NativeMemory.AlignedAlloc(bytes, 4096);
            NativeMemory.Clear(_memory, bytes); // commit and fault the pages now, not on the I/O path
            if (registerBuffers)
                _registered = TryRegisterBuffers();
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    ~IoRing() => Dispose(disposing: false);

    /// <summary>Number of slots: maximum number of operations in flight.</summary>
    public int Depth => _depth;

    /// <summary>Size in bytes of each slot buffer.</summary>
    public int BufferSize => _bufferSize;

    /// <summary>True when buffers are pre-registered with the kernel (no per-I/O page probe-and-lock).</summary>
    public bool RegisteredBuffers => _registered;

    /// <summary>Operations built or submitted and not yet reaped.</summary>
    public int InFlight => _inFlight;

    /// <summary>Number of queued operations that triggers a submission (one syscall) while completions are flowing.</summary>
    public int SubmitBatch
    {
        get => _submitBatch;
        set => _submitBatch = Math.Clamp(value, 1, _depth);
    }

    public static bool IsSupported
    {
        get
        {
            try { return Environment.Is64BitProcess && OperatingSystem.IsWindowsVersionAtLeast(10, 0, 22000) && Capabilities.MaxVersion > 0; }
            catch (Exception e) when (e is DllNotFoundException or EntryPointNotFoundException or IOException) { return false; }
        }
    }

    public static IoRingCapabilities Capabilities => s_capabilities ??= QueryCapabilities();

    private static IoRingCapabilities QueryCapabilities()
    {
        IORING_CAPABILITIES caps;
        ThrowIfFailed(QueryIoRingCapabilities(&caps));
        return new IoRingCapabilities(caps.MaxVersion, caps.MaxSubmissionQueueSize, caps.MaxCompletionQueueSize, caps.FeatureFlags);
    }

    /// <summary>Hands every queued operation to the kernel (one syscall) without waiting.</summary>
    public void Submit()
    {
        ThrowIfDisposed();
        if (_unsubmitted == 0)
            return;
        uint submitted = 0;
        int hr = SubmitIoRing(_handle, 0, 0, &submitted);
        _unsubmitted -= (int)submitted;
        ThrowIfFailed(hr);
    }

    /// <summary>Waits until every operation in flight has completed, then surfaces any write failure.</summary>
    public void Drain()
    {
        ThrowIfDisposed();
        while (_inFlight > 0)
        {
            if (Reap() == 0)
                Wait();
        }

        ThrowIfWriteFailed();
    }

    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }

    private void Dispose(bool disposing)
    {
        if (_handle == 0)
            return;

        // The kernel may still DMA into the slots: only free them once nothing is in flight.
        bool idle = _inFlight == 0;
        if (disposing && !idle)
        {
            try
            {
                while (_inFlight > 0)
                {
                    if (Reap() == 0)
                        Wait();
                }

                idle = true;
            }
            catch
            {
                // leave the memory alive below rather than risk a use-after-free
            }
        }

        CloseIoRing(_handle);
        _handle = 0;
        if (idle)
        {
            NativeMemory.AlignedFree(_memory);
            NativeMemory.Free(_bufferInfo);
            _memory = null;
            _bufferInfo = null;
        }
    }

    // ---- Slots ----------------------------------------------------------------------------------

    internal enum SlotState : byte { Free, Held, Reading, Writing, ReadDone }

    internal enum ReaderMode : byte { None, Unordered, Ordered }

    internal struct Slot
    {
        public long Offset;
        public int Length;
        public int Tag;
        public int Result;
        public int Bytes;
        public SlotState State;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal byte* SlotPointer(int slot) => _memory + (nint)slot * _bufferSize;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal Span<byte> SlotSpan(int slot) => new(SlotPointer(slot), _bufferSize);

    internal Memory<byte> SlotMemory(int slot)
    {
        _memoryManagers ??= new NativeMemoryManager?[_depth];
        return (_memoryManagers[slot] ??= new NativeMemoryManager(SlotPointer(slot), _bufferSize)).Memory;
    }

    internal ref Slot SlotRef(int slot) => ref _slots[slot];

    internal int[] Queue => _queue;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryRent(out int slot)
    {
        if (_freeCount == 0)
        {
            slot = -1;
            return false;
        }

        slot = _free[--_freeCount];
        _slots[slot].State = SlotState.Held;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void Release(int slot)
    {
        _slots[slot].State = SlotState.Free;
        _free[_freeCount++] = slot;
    }

    /// <summary>Rents a slot, reaping (and if needed waiting for) completed writes when none is free.</summary>
    internal int RentForWrite()
    {
        ThrowIfDisposed();
        while (_freeCount == 0)
        {
            if (Reap() > 0)
                continue;
            if (_inFlight == 0)
                throw new InvalidOperationException("No free buffer: every slot is held by a reader or a pending write.");
            Wait();
        }

        int slot = _free[--_freeCount];
        _slots[slot].State = SlotState.Held;
        return slot;
    }

    // ---- Building operations --------------------------------------------------------------------

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private IORING_BUFFER_REF BufferRef(int slot)
    {
        IORING_BUFFER_REF r = default;
        if (_registered)
        {
            r.Kind = IORING_REF_REGISTERED;
            r.BufferIndex = (uint)slot;
        }
        else
        {
            r.Kind = IORING_REF_RAW;
            r.Address = SlotPointer(slot);
        }

        return r;
    }

    // Registered file handles were measured (BuildIoRingRegisterFileHandles): no gain on this
    // workload, so files are referenced raw and the API stays free of registration ceremony.

    private void RunControl()
    {
        _unsubmitted++;
        _inFlight++;
        _controlDone = false;
        while (!_controlDone)
        {
            if (Reap() == 0)
                Wait();
        }

        ThrowIfFailed(_controlResult);
    }

    internal void PrepareRead(RingFile file, long offset, int slot, int length, int tag)
    {
        if (((offset | (long)length) & file.AlignmentMask) != 0 || offset < 0)
        {
            Release(slot);
            ThrowMisaligned(file, offset, length);
        }

        ref Slot s = ref _slots[slot];
        s.Offset = offset;
        s.Length = length;
        s.Tag = tag;
        s.State = SlotState.Reading;
        int hr = BuildIoRingReadFile(_handle, file.Ref, BufferRef(slot), (uint)length, (ulong)offset, (nuint)slot, 0);
        if (hr < 0)
        {
            Release(slot);
            ThrowIfFailed(hr);
        }

        _unsubmitted++;
        _inFlight++;
    }

    internal void PrepareWrite(RingFile file, long offset, int slot, int length)
    {
        if (((offset | (long)length) & file.AlignmentMask) != 0 || offset < 0)
        {
            Release(slot);
            ThrowMisaligned(file, offset, length);
        }

        ref Slot s = ref _slots[slot];
        s.Offset = offset;
        s.Length = length;
        s.State = SlotState.Writing;
        int hr = BuildIoRingWriteFile(_handle, file.Ref, BufferRef(slot), (uint)length, (ulong)offset, 0, (nuint)slot, 0);
        if (hr < 0)
        {
            Release(slot);
            ThrowIfFailed(hr);
        }

        _unsubmitted++;
        _inFlight++;
        if (_unsubmitted >= _submitBatch)
            Submit();
    }

    // ---- Completions ----------------------------------------------------------------------------

    /// <summary>Pops every available completion (user mode, no syscall). Returns how many were reaped.</summary>
    internal int Reap()
    {
        IORING_CQE cqe;
        nint handle = _handle;
        int reaped = 0;
        while (PopIoRingCompletion(handle, &cqe) == S_OK)
        {
            reaped++;
            _inFlight--;
            if (cqe.UserData == ControlUserData)
            {
                _controlDone = true;
                _controlResult = cqe.ResultCode;
                continue;
            }

            int slot = (int)cqe.UserData;
            ref Slot s = ref _slots[slot];
            s.Result = cqe.ResultCode;
            s.Bytes = (int)cqe.Information;
            if (s.State == SlotState.Writing)
            {
                if (_writeError == 0 && (cqe.ResultCode < 0 || s.Bytes != s.Length))
                {
                    _writeError = cqe.ResultCode < 0 ? cqe.ResultCode : unchecked((int)0x8007001D); // ERROR_WRITE_FAULT
                    _writeErrorOffset = s.Offset;
                }

                Release(slot);
            }
            else
            {
                s.State = SlotState.ReadDone;
                if (_reader == ReaderMode.Unordered)
                {
                    int tail = _queueHead + _queueCount;
                    if (tail >= _depth)
                        tail -= _depth;
                    _queue[tail] = slot;
                    _queueCount++;
                }
            }
        }

        return reaped;
    }

    /// <summary>
    /// Called when the completion queue was found empty: submits everything queued, then (optionally)
    /// polls the completion queue in user mode, then blocks until a batch of completions is ready.
    /// Waking once per batch instead of once per completion is what keeps the per-I/O cost flat.
    /// </summary>
    private void Wait()
    {
        Debug.Assert(_inFlight > 0);
        if (_spinPolls > 0)
        {
            if (_unsubmitted > 0)
                Submit();
            for (int i = 0; i < _spinPolls; i++)
            {
                if (Reap() > 0)
                    return;
                Thread.SpinWait(1);
            }
        }

        uint submitted = 0;
        int batch = Math.Max(1, _inFlight / _waitDivisor);
        int hr = SubmitIoRing(_handle, (uint)batch, INFINITE, &submitted);
        _unsubmitted -= (int)submitted;
        ThrowIfFailed(hr);
    }

    private int _spinPolls;
    private int _waitDivisor = 4;

    /// <summary>User-mode completion-queue polls before blocking (0 = never spin).</summary>
    internal int SpinPolls { get => _spinPolls; set => _spinPolls = Math.Max(0, value); }

    /// <summary>When blocking, wake up once in-flight/divisor completions are ready (int.MaxValue = wake on the first).</summary>
    internal int WaitDivisor { get => _waitDivisor; set => _waitDivisor = Math.Max(1, value); }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void SubmitIfBatchFull()
    {
        if (_unsubmitted >= _submitBatch)
            Submit();
    }

    // ---- Readers --------------------------------------------------------------------------------

    internal void BeginReader(ReaderMode mode)
    {
        ThrowIfDisposed();
        if (_reader != ReaderMode.None)
            throw new InvalidOperationException("A read enumeration is already running on this ring.");
        _reader = mode;
        _queueHead = 0;
        _queueCount = 0;
    }

    internal void EndReader() => _reader = ReaderMode.None;

    /// <summary>Next completed read, in completion order.</summary>
    internal int TakeCompletedRead()
    {
        while (_queueCount == 0)
        {
            if (Reap() == 0)
                Wait();
        }

        SubmitIfBatchFull();
        int slot = _queue[_queueHead];
        if (++_queueHead == _depth)
            _queueHead = 0;
        _queueCount--;
        return slot;
    }

    /// <summary>Waits for one specific read (issue-order delivery).</summary>
    internal void WaitForRead(int slot)
    {
        while (_slots[slot].State != SlotState.ReadDone)
        {
            if (Reap() == 0)
                Wait();
        }

        SubmitIfBatchFull();
    }

    internal void ThrowIfReadFailed(int slot)
    {
        ref Slot s = ref _slots[slot];
        if (s.Result < 0)
            throw new IoRingException(s.Result, s.Offset);
    }

    // ---- Registration ---------------------------------------------------------------------------

    private bool TryRegisterBuffers()
    {
        _bufferInfo = (IORING_BUFFER_INFO*)NativeMemory.Alloc((nuint)_depth, (nuint)sizeof(IORING_BUFFER_INFO));
        for (int i = 0; i < _depth; i++)
        {
            _bufferInfo[i].Address = SlotPointer(i);
            _bufferInfo[i].Length = (uint)_bufferSize;
        }

        if (BuildIoRingRegisterBuffers(_handle, (uint)_depth, _bufferInfo, ControlUserData) < 0)
            return false;

        try
        {
            RunControl();
            return true;
        }
        catch (IoRingException)
        {
            return false;
        }
    }

    // ---- Errors ---------------------------------------------------------------------------------

    private void ThrowIfWriteFailed()
    {
        if (_writeError != 0)
        {
            int hr = _writeError;
            _writeError = 0;
            throw new IoRingException(hr, _writeErrorOffset);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_handle == 0, this);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void ThrowIfFailed(int hr)
    {
        if (hr < 0)
            Throw(hr);

        static void Throw(int hr) => throw new IoRingException(hr, -1);
    }

    private static void ThrowMisaligned(RingFile file, long offset, int length) =>
        throw new ArgumentException($"Offset {offset} and length {length} must be non-negative multiples of {file.Alignment} for unbuffered file '{file.Path}'.");
}
