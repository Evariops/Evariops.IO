using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using DiskRing.Interop;
using static DiskRing.Interop.Linux;

namespace DiskRing;

/// <summary>How a Linux ring delivers completions (io_uring setup flags).</summary>
internal enum UringSetup
{
    /// <summary>The kernel interrupts the ring thread to post completions (task work signalled with an IPI). Callers may submit.</summary>
    Interrupt,

    /// <summary>COOP_TASKRUN: completions wait for the ring thread's next system call, no IPI. Only the ring thread submits.</summary>
    Cooperative,

    /// <summary>
    /// SINGLE_ISSUER + DEFER_TASKRUN: completions are posted only when the ring thread asks for them, in batches,
    /// on its own processor. The recommended mode for a ring owned by one thread. Only the ring thread submits.
    /// </summary>
    Deferred,
}

/// <summary>
/// Linux io_uring (kernel 6.1+ for the default mode, 5.4+ for <see cref="UringSetup.Interrupt"/>), through
/// raw system calls and the rings mapped into the process. The ring thread sleeps in io_uring_enter until a
/// completion arrives; other threads wake it through an eventfd whose read is always pending in the ring.
/// </summary>
internal sealed unsafe class UringEngine : RingEngine
{
    private const ulong WakeUserData = 0xFFFF_FFFD; // above any in-flight id

    private int _fd = -1;
    private readonly int _eventFd = -1;
    private readonly uint _setupFlags;
    private readonly bool _taskrunFlag;   // the kernel tells us (IORING_SQ_TASKRUN) when completions wait for a system call
    private readonly bool _registered;

    private void* _rings;
    private nuint _ringsSize;
    private io_uring_sqe* _sqes;
    private nuint _sqesSize;
    private readonly uint* _sqHead;
    private readonly uint* _sqTail;
    private readonly uint* _sqFlags;
    private readonly uint _sqMask;
    private readonly uint _sqEntries;
    private uint _sqLocalTail;
    private readonly uint* _cqHead;
    private readonly uint* _cqTail;
    private readonly uint _cqMask;
    private readonly io_uring_cqe* _cqes;

    private ulong* _wakeValue;            // what the pending eventfd read writes into
    private bool _wakeArmed;
    private int _closing;
    private int _wakers;                  // threads inside Wake: the eventfd is not closed under them

    public UringEngine(int submissionQueueSize, RingPoolOptions options)
        : base(options.Buffers, options.BufferSize)
    {
        IoRingPlatform.ThrowIfUnsupported();
        uint entries = (uint)submissionQueueSize + 1; // + the wake read
        io_uring_params p = default;
        foreach (uint flags in Candidates(options.LinuxSetup))
        {
            p = default;
            p.flags = flags | IORING_SETUP_CQSIZE | IORING_SETUP_CLAMP;
            p.cq_entries = entries * 2;
            _fd = io_uring_setup(entries, &p);
            if (_fd >= 0)
            {
                _setupFlags = flags;
                break;
            }

            int errno = Marshal.GetLastPInvokeError();
            if (errno != EINVAL)
                throw new IoRingException(StatusFromErrno(errno), -1);
        }

        if (_fd < 0)
            throw new PlatformNotSupportedException("io_uring_setup refused every configuration (kernel too old?).");

        _taskrunFlag = (_setupFlags & IORING_SETUP_TASKRUN_FLAG) != 0;
        try
        {
            if ((p.features & IORING_FEAT_SINGLE_MMAP) == 0)
                throw new PlatformNotSupportedException("DiskRing needs Linux 5.4 or later (IORING_FEAT_SINGLE_MMAP).");

            _ringsSize = Math.Max(p.sq_off.array + p.sq_entries * 4u, p.cq_off.cqes + p.cq_entries * (uint)sizeof(io_uring_cqe));
            _rings = Map(_ringsSize, IORING_OFF_SQ_RING);
            _sqesSize = p.sq_entries * (nuint)sizeof(io_uring_sqe);
            _sqes = (io_uring_sqe*)Map(_sqesSize, IORING_OFF_SQES);

            byte* rings = (byte*)_rings;
            _sqHead = (uint*)(rings + p.sq_off.head);
            _sqTail = (uint*)(rings + p.sq_off.tail);
            _sqFlags = (uint*)(rings + p.sq_off.flags);
            _sqMask = *(uint*)(rings + p.sq_off.ring_mask);
            _sqEntries = p.sq_entries;
            uint* array = (uint*)(rings + p.sq_off.array);
            for (uint i = 0; i < p.sq_entries; i++)
                array[i] = i; // SQE i sits in slot i, once and for all
            _sqLocalTail = *_sqTail;
            _cqHead = (uint*)(rings + p.cq_off.head);
            _cqTail = (uint*)(rings + p.cq_off.tail);
            _cqMask = *(uint*)(rings + p.cq_off.ring_mask);
            _cqes = (io_uring_cqe*)(rings + p.cq_off.cqes);

            _eventFd = eventfd(0, EFD_CLOEXEC);
            if (_eventFd < 0)
                throw new IoRingException(StatusFromErrno(Marshal.GetLastPInvokeError()), -1);
            _wakeValue = (ulong*)NativeMemory.AlignedAlloc(64, 64);

            if (options.RegisterBuffers && BufferCount > 0)
                _registered = TryRegisterBuffers();
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    private static uint[] Candidates(UringSetup setup)
    {
        const uint Deferred = IORING_SETUP_SUBMIT_ALL | IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_TASKRUN_FLAG | IORING_SETUP_R_DISABLED;
        const uint Cooperative = IORING_SETUP_SUBMIT_ALL | IORING_SETUP_COOP_TASKRUN | IORING_SETUP_TASKRUN_FLAG;
        return setup switch
        {
            UringSetup.Deferred => [Deferred, Cooperative, IORING_SETUP_SUBMIT_ALL, 0],
            UringSetup.Cooperative => [Cooperative, IORING_SETUP_SUBMIT_ALL, 0],
            _ => [IORING_SETUP_SUBMIT_ALL, 0],
        };
    }

    private void* Map(nuint size, long offset)
    {
        void* address = mmap(null, size, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, _fd, offset);
        if (address == (void*)-1)
            throw new IoRingException(StatusFromErrno(Marshal.GetLastPInvokeError()), -1);
        return address;
    }

    /// <summary>Which mode the kernel accepted (it may fall back to an older one).</summary>
    public UringSetup Setup =>
        (_setupFlags & IORING_SETUP_DEFER_TASKRUN) != 0 ? UringSetup.Deferred
        : (_setupFlags & IORING_SETUP_COOP_TASKRUN) != 0 ? UringSetup.Cooperative
        : UringSetup.Interrupt;

    public override bool RegisteredBuffers => _registered;

    /// <summary>
    /// Never: the completion work of an io_uring request runs on the thread that submitted it, and the kernel
    /// cancels a thread's requests when that thread exits. A thread-pool thread that submitted an operation (or
    /// the pending wake-up read) and then retires would cancel it. Only the ring thread submits.
    /// </summary>
    public override bool AcceptsOtherSubmitters => false;

    public override void Attach()
    {
        if ((_setupFlags & IORING_SETUP_R_DISABLED) != 0)
        {
            // SINGLE_ISSUER: the thread that enables the ring becomes its only submitter
            if (io_uring_register(_fd, IORING_REGISTER_ENABLE_RINGS, null, 0) < 0)
                throw new IoRingException(StatusFromErrno(Marshal.GetLastPInvokeError()), -1);
        }

        ArmWake();
        Submit();
    }

    // ---- Building -------------------------------------------------------------------------------

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int Prep(byte opcode, int fd, ulong address, uint length, ulong offset, uint opFlags, ulong userData, byte sqeFlags = 0, ushort bufferIndex = 0)
    {
        uint tail = _sqLocalTail;
        if (tail - Volatile.Read(ref *_sqHead) >= _sqEntries)
            return StatusFromErrno(EBUSY); // cannot happen while RingThread bounds what is in flight
        io_uring_sqe* sqe = &_sqes[tail & _sqMask];
        *sqe = default;
        sqe->opcode = opcode;
        sqe->flags = sqeFlags;
        sqe->fd = fd;
        sqe->off = offset;
        sqe->addr = address;
        sqe->len = length;
        sqe->op_flags = opFlags;
        sqe->user_data = userData;
        sqe->buf_index = bufferIndex;
        _sqLocalTail = tail + 1;
        Volatile.Write(ref *_sqTail, tail + 1); // release: the kernel reads the entry only after it sees the tail
        return 0;
    }

    public override int TryBuildRead(in IORING_HANDLE_REF file, long offset, int buffer, byte* raw, int length, nuint userData)
    {
        int hr = buffer >= 0 && _registered
            ? Prep(IORING_OP_READ_FIXED, (int)file.Handle, (ulong)Buffer(buffer), (uint)length, (ulong)offset, 0, userData, bufferIndex: (ushort)buffer)
            : Prep(IORING_OP_READ, (int)file.Handle, (ulong)(buffer >= 0 ? Buffer(buffer) : raw), (uint)length, (ulong)offset, 0, userData);
        if (hr >= 0)
            Built();
        return hr;
    }

    public override int TryBuildWrite(in IORING_HANDLE_REF file, long offset, int buffer, byte* raw, int length, bool writeThrough, nuint userData)
    {
        uint flags = writeThrough ? RWF_DSYNC : 0;
        int hr = buffer >= 0 && _registered
            ? Prep(IORING_OP_WRITE_FIXED, (int)file.Handle, (ulong)Buffer(buffer), (uint)length, (ulong)offset, flags, userData, bufferIndex: (ushort)buffer)
            : Prep(IORING_OP_WRITE, (int)file.Handle, (ulong)(buffer >= 0 ? Buffer(buffer) : raw), (uint)length, (ulong)offset, flags, userData);
        if (hr >= 0)
            Built();
        return hr;
    }

    /// <summary><paramref name="pages"/>: an IoVec per page.</summary>
    public override int TryBuildScatterGather(in IORING_HANDLE_REF file, long offset, ulong* pages, int count, bool gather, bool writeThrough, nuint userData)
    {
        int hr = Prep(gather ? IORING_OP_WRITEV : IORING_OP_READV, (int)file.Handle, (ulong)pages, (uint)count, (ulong)offset,
            gather && writeThrough ? RWF_DSYNC : 0, userData);
        if (hr >= 0)
            Built();
        return hr;
    }

    public override int TryBuildFlush(in IORING_HANDLE_REF file, int mode, bool afterPreceding, nuint userData)
    {
        byte sqeFlags = afterPreceding ? IOSQE_IO_DRAIN : (byte)0;
        int hr = (FlushMode)mode switch
        {
            FlushMode.NoSync => Prep(IORING_OP_SYNC_FILE_RANGE, (int)file.Handle, 0, 0, 0, SYNC_FILE_RANGE_WRITE, userData, sqeFlags),
            FlushMode.Full => Prep(IORING_OP_FSYNC, (int)file.Handle, 0, 0, 0, 0, userData, sqeFlags),
            _ => Prep(IORING_OP_FSYNC, (int)file.Handle, 0, 0, 0, IORING_FSYNC_DATASYNC, userData, sqeFlags),
        };
        if (hr >= 0)
            Built();
        return hr;
    }

    public override int TryBuildCancel(in IORING_HANDLE_REF file, nuint target, nuint userData)
    {
        int hr = Prep(IORING_OP_ASYNC_CANCEL, -1, target, 0, 0, 0, userData);
        if (hr >= 0)
            Built();
        return hr;
    }

    private void ArmWake()
    {
        if (Prep(IORING_OP_READ, _eventFd, (ulong)_wakeValue, 8, 0, 0, WakeUserData) >= 0)
        {
            _unsubmitted++; // not in flight: it never completes on its own
            _wakeArmed = true;
        }
    }

    // ---- Submitting and popping -----------------------------------------------------------------

    /// <summary>io_uring_enter; returns the result or -errno.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int Enter(uint toSubmit, uint minComplete, uint flags, void* arg = null, nuint argSize = 0)
    {
        int r = io_uring_enter(_fd, toSubmit, minComplete, flags, arg, argSize);
        return r >= 0 ? r : -Marshal.GetLastPInvokeError();
    }

    private void Submitted(int r)
    {
        // What the kernel has not taken yet, read from the ring itself rather than counted: it cannot drift.
        _unsubmitted = (int)(_sqLocalTail - Volatile.Read(ref *_sqHead));
        if (r < 0 && r is not (-EAGAIN or -EBUSY or -EINTR or -ETIME))
            throw new IoRingException(StatusFromErrno(-r), -1); // anything else: the ring is broken
    }

    public override void Submit()
    {
        if (_unsubmitted == 0)
            return;
        // GETEVENTS with no minimum also posts the completions that wait for this thread (COOP/DEFER_TASKRUN)
        Submitted(Enter((uint)_unsubmitted, 0, _taskrunFlag ? IORING_ENTER_GETEVENTS : 0));
    }

    public override void SubmitAndWait(int count, uint milliseconds)
    {
        uint minimum = (uint)Math.Clamp(count, 1, Math.Max(1, _inFlight));
        if (milliseconds == uint.MaxValue)
        {
            Submitted(Enter((uint)_unsubmitted, minimum, IORING_ENTER_GETEVENTS));
            return;
        }

        kernel_timespec timeout = new() { tv_sec = milliseconds / 1000, tv_nsec = milliseconds % 1000 * 1_000_000L };
        io_uring_getevents_arg arg = new() { ts = (ulong)&timeout };
        Submitted(Enter((uint)_unsubmitted, minimum, IORING_ENTER_GETEVENTS | IORING_ENTER_EXT_ARG, &arg, (nuint)sizeof(io_uring_getevents_arg)));
    }

    /// <summary>User mode, unless the kernel holds completions back for this thread (COOP/DEFER_TASKRUN): one system call then.</summary>
    public override bool TryPop(out RingCompletion completion)
    {
        while (true)
        {
            uint head = *_cqHead;
            if (head == Volatile.Read(ref *_cqTail))
            {
                if (!_taskrunFlag || (Volatile.Read(ref *_sqFlags) & IORING_SQ_TASKRUN) == 0)
                {
                    completion = default;
                    return false;
                }

                Enter(0, 0, IORING_ENTER_GETEVENTS);
                if (head == Volatile.Read(ref *_cqTail))
                {
                    completion = default;
                    return false;
                }
            }

            io_uring_cqe* cqe = &_cqes[head & _cqMask];
            ulong userData = cqe->user_data;
            int res = cqe->res;
            Volatile.Write(ref *_cqHead, head + 1); // release: the kernel may reuse the entry

            if (userData == WakeUserData)
            {
                _wakeArmed = false;
                if (Volatile.Read(ref _closing) == 0)
                    ArmWake();
                continue;
            }

            _inFlight--;
            completion = res >= 0 ? new RingCompletion((nuint)userData, 0, res) : new RingCompletion((nuint)userData, StatusFromErrno(-res), 0);
            return true;
        }
    }

    // ---- Sleeping -------------------------------------------------------------------------------

    public override bool PrepareSleep() => false; // io_uring_enter checks the queue and sleeps atomically

    public override void Sleep() => Submitted(Enter((uint)_unsubmitted, 1, IORING_ENTER_GETEVENTS));

    public override void Wake()
    {
        Interlocked.Increment(ref _wakers);
        try
        {
            if (Volatile.Read(ref _closing) == 0)
            {
                ulong one = 1;
                write(_eventFd, &one, 8);
            }
        }
        finally
        {
            Interlocked.Decrement(ref _wakers);
        }
    }

    // ---- Registration ---------------------------------------------------------------------------

    /// <summary>Pins the slab once: reads and writes into it skip pinning their pages each time (READ_FIXED/WRITE_FIXED).</summary>
    private bool TryRegisterBuffers()
    {
        IoVec* vectors = (IoVec*)NativeMemory.Alloc((nuint)BufferCount, (nuint)sizeof(IoVec));
        try
        {
            for (int i = 0; i < BufferCount; i++)
            {
                vectors[i].iov_base = Buffer(i);
                vectors[i].iov_len = (nuint)BufferSize;
            }

            return io_uring_register(_fd, IORING_REGISTER_BUFFERS, vectors, (uint)BufferCount) >= 0; // fails beyond RLIMIT_MEMLOCK
        }
        finally
        {
            NativeMemory.Free(vectors);
        }
    }

    // ---- Lifetime -------------------------------------------------------------------------------

    public override void Dispose()
    {
        if (_fd < 0)
            return;

        Interlocked.Exchange(ref _closing, 1);
        while (Volatile.Read(ref _wakers) != 0)
            Thread.SpinWait(1);

        bool idle;
        try
        {
            // Complete the pending eventfd read too: nothing of ours stays in the kernel.
            if (_wakeArmed)
            {
                ulong one = 1;
                write(_eventFd, &one, 8);
            }

            while (_inFlight > 0 || _wakeArmed)
            {
                SubmitAndWait(1, 1000);
                while (TryPop(out _))
                {
                }
            }

            idle = true;
        }
        catch
        {
            idle = false; // keep the memory alive rather than risk the kernel writing into freed pages
        }

        if (_sqes is not null)
            munmap(_sqes, _sqesSize);
        if (_rings is not null)
            munmap(_rings, _ringsSize);
        _sqes = null;
        _rings = null;
        close(_fd);
        _fd = -1;
        if (_eventFd >= 0)
            close(_eventFd);
        if (idle)
        {
            FreeSlab();
            NativeMemory.AlignedFree(_wakeValue);
            _wakeValue = null;
        }
    }
}
