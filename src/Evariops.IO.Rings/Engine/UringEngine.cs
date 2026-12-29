using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings;

/// <summary>
/// Linux io_uring (6.1+), through raw system calls and the rings mapped into the process. The ring thread sleeps
/// in io_uring_enter until a completion arrives, and submits what it built in the same call; other threads wake
/// it through an eventfd watched by a multishot poll that stays in the ring.
/// </summary>
/// <remarks>
/// Rings are created SINGLE_ISSUER | DEFER_TASKRUN: completions are posted only when the ring thread asks for
/// them, in batches, on its own processor, and only the ring thread submits. The cooperative and interrupt-driven
/// modes measured the same in a VM.
/// <para>
/// The rings are memory shared with the kernel, read and written for every operation: they are the one place of the
/// library that dereferences pointers on the I/O path (fields and methods marked unsafe below). Every index into
/// them is masked by the ring's size.
/// </para>
/// </remarks>
internal sealed partial class UringEngine : RingEngine
{
    private const ulong WakeUserData = 0xFFFF_FFFD;         // above any in-flight id, below the streams' (StreamBase)
    private const ulong EngineCancelUserData = 0xFFFF_FFFC; // cancels the wake-up request when the ring closes

    private int _fd = -1;
    private int _enterFd = -1;   // the ring's descriptor, or its index once registered with this thread
    private uint _enterFlags;    // IORING_ENTER_REGISTERED_RING once registered
    private bool _ringRegistered;
    private readonly int _eventFd = -1;
    private readonly uint _setupFlags;
    private readonly uint _features;
    private readonly bool _taskrunFlag;   // the kernel tells us (IORING_SQ_TASKRUN) when completions wait for a system call
    private readonly int _ioWorkers;
    private readonly bool _registerBuffers;
    private int _buffersPerChunk;         // slab buffers per registered region; 0 while the slab is not registered
    private bool _multishotWake = true;   // a multishot poll on the eventfd; a re-armed read if the kernel refuses it
    private bool _attached;

    private nint _rings;
    private nuint _ringsSize;
    private unsafe io_uring_sqe* _sqes;
    private nuint _sqesSize;
    private readonly unsafe uint* _sqHead;
    private readonly unsafe uint* _sqTail;
    private readonly unsafe uint* _sqFlags;
    private readonly uint _sqMask;
    private readonly uint _sqEntries;
    private uint _sqLocalTail;            // published to the kernel only before a system call
    private readonly unsafe uint* _cqHead;
    private readonly unsafe uint* _cqTail;
    private readonly uint _cqMask;
    private readonly unsafe io_uring_cqe* _cqes;

    private nint _wakeValue;              // what a wake-up read writes into (read mode only)
    private bool _wakeArmed;
    private int _closing;

    private const uint IORING_SQ_CQ_OVERFLOW = 1u << 1;

    /// <param name="submissionQueueSize">Operations the ring keeps in the kernel at once.</param>
    /// <param name="options">The pool's options.</param>
    /// <param name="streams">Whether sockets will live on the ring: its queues hold a burst of their operations.</param>
    public UringEngine(int submissionQueueSize, RingPoolOptions options, bool streams = false)
        : base(options.Buffers, options.BufferSize)
    {
        uint entries = (uint)submissionQueueSize + 2; // + the wake-up request and its cancellation
        if (streams)
            entries = Math.Max(entries, StreamSubmissions);
        io_uring_params p = default;
        int errno = 0;
        foreach (uint flags in SetupCandidates)
        {
            p = default;
            p.flags = flags | IORING_SETUP_CQSIZE | IORING_SETUP_CLAMP;
            p.cq_entries = Math.Max(entries * 2, streams ? StreamCompletions : 0);
            _fd = io_uring_setup(entries, ref p);
            if (_fd >= 0)
            {
                _setupFlags = flags;
                break;
            }

            errno = Marshal.GetLastPInvokeError();
            if (errno != EINVAL)
                break; // EINVAL: a flag this kernel does not know, try the next set
        }

        if (_fd < 0)
        {
            FreeSlab();
            throw new UringUnavailableException(SetupFailure(errno));
        }

        _enterFd = _fd;
        if (p.sq_entries < entries)
        {
            // IORING_SETUP_CLAMP cut the queue to the kernel's maximum: the ring could not hold its depth
            close(_fd);
            _fd = -1;
            FreeSlab();
            throw new ArgumentOutOfRangeException(nameof(submissionQueueSize), submissionQueueSize, $"The kernel's submission queues hold at most {p.sq_entries} entries.");
        }

        _features = p.features;
        _taskrunFlag = (_setupFlags & IORING_SETUP_TASKRUN_FLAG) != 0;
        _ioWorkers = options.IoWorkersPerRing;
        _registerBuffers = options.RegisteredBuffers;
        _lazySlab = options.LazySlab;
        try
        {
            if ((p.features & IORING_FEAT_SINGLE_MMAP) == 0)
                throw new UringUnavailableException("the kernel is too old (IORING_FEAT_SINGLE_MMAP: Linux 5.4).");

            bool noSqArray = (_setupFlags & IORING_SETUP_NO_SQARRAY) != 0;
            uint sqRing = noSqArray ? p.sq_off.flags + 4 : p.sq_off.array + p.sq_entries * 4u;
            _sqEntries = p.sq_entries;
            unsafe
            {
                _ringsSize = Math.Max(sqRing, p.cq_off.cqes + p.cq_entries * (uint)sizeof(io_uring_cqe));
                _rings = Map(_ringsSize, IORING_OFF_SQ_RING);
                _sqesSize = p.sq_entries * (nuint)sizeof(io_uring_sqe);
                _sqes = (io_uring_sqe*)Map(_sqesSize, IORING_OFF_SQES);

                byte* rings = (byte*)_rings;
                _sqHead = (uint*)(rings + p.sq_off.head);
                _sqTail = (uint*)(rings + p.sq_off.tail);
                _sqFlags = (uint*)(rings + p.sq_off.flags);
                _sqMask = *(uint*)(rings + p.sq_off.ring_mask);
                if (!noSqArray)
                {
                    uint* array = (uint*)(rings + p.sq_off.array);
                    for (uint i = 0; i < p.sq_entries; i++)
                        array[i] = i; // SQE i sits in slot i, once and for all
                }

                _sqLocalTail = *_sqTail;
                _cqHead = (uint*)(rings + p.cq_off.head);
                _cqTail = (uint*)(rings + p.cq_off.tail);
                _cqMask = *(uint*)(rings + p.cq_off.ring_mask);
                _cqes = (io_uring_cqe*)(rings + p.cq_off.cqes);
            }

            _eventFd = eventfd(0, EFD_CLOEXEC);
            if (_eventFd < 0)
                throw new UringUnavailableException($"eventfd failed: {ErrorMessage(Marshal.GetLastPInvokeError())}");
            _wakeValue = RawMemory.AlignedAlloc(64, 64);
        }
        catch
        {
            Dispose();
            FreeSlab(); // the kernel never saw it
            throw;
        }
    }

    private static string? s_refusal;

    /// <summary>
    /// Null when this process can create an io_uring, otherwise why not (probed once). Switched off by the
    /// environment variable EVARIOPS_IO_RINGS_DISABLEIOURING=1 or the AppContext switch Evariops.IO.Rings.DisableIoUring.
    /// </summary>
    public static string? Refusal()
    {
        if (s_refusal is { } known)
            return known.Length == 0 ? null : known;

        string? reason;
        bool transient = false;
        // The variable follows .NET's naming of a switch (DOTNET_SYSTEM_NET_DISABLEIPV6 for System.Net.DisableIPv6)
        if (Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_DISABLEIOURING") is { } variable
                && (variable == "1" || variable.Equals("true", StringComparison.OrdinalIgnoreCase))
            || (AppContext.TryGetSwitch("Evariops.IO.Rings.DisableIoUring", out bool disabled) && disabled))
        {
            reason = "switched off by EVARIOPS_IO_RINGS_DISABLEIOURING=1 or the Evariops.IO.Rings.DisableIoUring switch";
        }
        else
        {
            reason = Probe(out transient);
        }

        // A refusal that may pass (no locked memory or descriptor left right now) is not kept: the next pool asks again
        if (reason is null || !transient)
            s_refusal = reason ?? "";
        return reason;
    }

    /// <summary>Asks the kernel: null when the calling thread may create a ring and use it.</summary>
    internal static string? Probe(out bool transient)
    {
        io_uring_params p = default;
        int fd = io_uring_setup(1, ref p);
        if (fd < 0)
        {
            int errno = Marshal.GetLastPInvokeError();
            transient = errno is ENOMEM or EMFILE or EAGAIN;
            return errno switch
            {
                ENOSYS => "the kernel has no io_uring, or a seccomp profile hides it (Podman, CRI-O, gVisor)",
                EPERM or EACCES => $"io_uring is disabled for this process ({DisabledBy()})",
                _ => $"io_uring_setup failed: {ErrorMessage(errno)}",
            };
        }

        close(fd);
        transient = false;
        // The two other calls, on no ring: EBADF when they are allowed. A profile that lets only the first one through (three
        // names to add by hand) built rings that failed on their thread, which ended the process.
        return Forbidden(io_uring_enter(-1, 0, 0, 0, 0, 0)) || Forbidden(io_uring_register(-1, 0, Span<int>.Empty))
            ? "a seccomp profile allows io_uring_setup but not io_uring_enter and io_uring_register: allow the three"
            : null;
    }

    private static bool Forbidden(int result) => result < 0 && Marshal.GetLastPInvokeError() is EPERM or EACCES or ENOSYS;

    /// <summary>Which of the usual suspects disables io_uring: the sysctl, or (when it allows it) a seccomp profile.</summary>
    private static string DisabledBy()
    {
        try
        {
            string value = File.ReadAllText("/proc/sys/kernel/io_uring_disabled").Trim();
            return value switch
            {
                "2" => "sysctl kernel.io_uring_disabled = 2, the RHEL default",
                "1" => "sysctl kernel.io_uring_disabled = 1: only members of kernel.io_uring_group may use it",
                _ => "a seccomp profile: Docker and containerd block io_uring by default",
            };
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return "sysctl kernel.io_uring_disabled or a seccomp profile";
        }
    }

    // Linux 6.1 is the floor: SINGLE_ISSUER (6.0) and DEFER_TASKRUN (6.1) are required, NO_SQARRAY (6.6) is used when
    // the kernel has it. An older kernel refuses them with EINVAL and the pool falls back to blocking calls on worker threads.
    private const uint Deferred = IORING_SETUP_SUBMIT_ALL | IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_TASKRUN_FLAG | IORING_SETUP_R_DISABLED;
    private static readonly uint[] SetupCandidates = [Deferred | IORING_SETUP_NO_SQARRAY, Deferred];

    /// <summary>Why io_uring_setup failed, in terms an operator can act on.</summary>
    private static string SetupFailure(int errno) => errno switch
    {
        ENOMEM => $"io_uring_setup ran out of locked memory (RLIMIT_MEMLOCK is {MemlockLimit()}; Linux 6.14 to 7.3 charge every ring to it): " +
                  "raise it (systemd LimitMEMLOCK=, docker --ulimit memlock=, ulimit -l) or grant CAP_IPC_LOCK.",
        EPERM or EACCES => $"io_uring is disabled for this process ({DisabledBy()}).",
        ENOSYS => "the kernel has no io_uring, or a seccomp profile hides it (Podman, CRI-O, gVisor).",
        EINVAL => "the kernel is too old for the setup Evariops.IO.Rings needs (Linux 6.1 or later; 6.18 recommended).",
        EMFILE => "too many open files (RLIMIT_NOFILE).",
        _ => $"io_uring_setup failed: {ErrorMessage(errno)}.",
    };

    private static string MemlockLimit()
    {
        if (getrlimit(RLIMIT_MEMLOCK, out RLimit limit) != 0)
            return "unknown";
        return limit.rlim_cur == ulong.MaxValue ? "unlimited" : $"{limit.rlim_cur / 1024} KiB";
    }

    private nint Map(nuint size, long offset)
    {
        nint address = mmap(0, size, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, _fd, offset);
        if (address == MAP_FAILED)
            throw new UringUnavailableException($"mmap of the ring failed: {ErrorMessage(Marshal.GetLastPInvokeError())}");
        return address;
    }

    public override string Description =>
        "io_uring (SINGLE_ISSUER | DEFER_TASKRUN"
        + ((_setupFlags & IORING_SETUP_NO_SQARRAY) != 0 ? ", NO_SQARRAY" : "")
        + (_ringRegistered ? ", registered ring" : "")
        + (_buffersPerChunk > 0 || _slabPending ? ", registered buffers" : "") // pending: at the first buffer lent
        + (_multishotWake ? "" : ", eventfd read") + ")";

    /// <summary>The ring submits in the same system call as it sleeps: one call per cycle instead of two.</summary>
    public override bool SleepSubmits => true;

    public override void Attach()
    {
        if ((_setupFlags & IORING_SETUP_R_DISABLED) != 0)
        {
            // SINGLE_ISSUER: the thread that enables the ring becomes its only submitter
            if (io_uring_register(_fd, IORING_REGISTER_ENABLE_RINGS, Span<byte>.Empty) < 0)
                throw new IoRingException(StatusFromErrno(Marshal.GetLastPInvokeError()), -1);
        }

        _attached = true;

        // The ring's descriptor registered with this thread: io_uring_enter skips looking it up (fget/fput) each time.
        io_uring_rsrc_update update = new() { offset = uint.MaxValue, data = (ulong)_fd };
        if (io_uring_register(_fd, IORING_REGISTER_RING_FDS, new Span<io_uring_rsrc_update>(ref update)) == 1)
        {
            _enterFd = (int)update.offset;
            _enterFlags = IORING_ENTER_REGISTERED_RING;
            _ringRegistered = true;
        }

        // Each ring thread has its own io-wq: bound the workers a burst of punted requests (fsync) can create.
        if (_ioWorkers > 0)
        {
            Span<uint> limits = stackalloc uint[2] { (uint)_ioWorkers, 0 };
            io_uring_register(_fd, IORING_REGISTER_IOWQ_MAX_WORKERS, limits);
        }

        if (_registerBuffers)
        {
            RegisterBuffers();
            RegisterFiles();
        }

        ArmWake();
        Submit();
    }

    // ---- Registered files -----------------------------------------------------------------------

    /// <summary>Places in each ring's table of registered files (a sparse table: empty until a file is used enough).</summary>
    private const int FileSlots = 1024;

    private int[]? _fileFree;     // free places of the table (a stack); null while the ring registers no file
    private int _fileFreeCount;

    /// <summary>
    /// Ring thread: an empty table of registered files. An operation on a registered file names its place
    /// (IOSQE_FIXED_FILE) instead of a descriptor, and the kernel no longer looks the descriptor up and takes and drops a
    /// reference to its file for each one (fget, fput: 5 % of a read on a fast device).
    /// </summary>
    private void RegisterFiles()
    {
        int[] empty = new int[FileSlots];
        Array.Fill(empty, -1);
        if (io_uring_register(_fd, IORING_REGISTER_FILES, empty.AsSpan()) != 0)
            return; // a kernel without sparse tables: descriptors, as before
        int[] free = new int[FileSlots];
        for (int i = 0; i < FileSlots; i++)
            free[i] = FileSlots - 1 - i; // the lowest place on top
        _fileFreeCount = FileSlots;
        _fileFree = free;
    }

    /// <summary>
    /// Ring thread: puts descriptor <paramref name="fd"/> in a free place of the table; the kernel keeps a reference to its
    /// file until the place is emptied (<see cref="UnregisterFile"/>), whatever becomes of the descriptor. -1: no place.
    /// </summary>
    public override int RegisterFile(int fd)
    {
        if (_fileFree is null)
            return -1;
        if (_fileFreeCount == 0)
        {
            FileRegistrationsRefused++; // every place taken: the file's operations name its descriptor, as before
            return -1;
        }

        int index = _fileFree[--_fileFreeCount];
        if (UpdateFile(index, fd) == 1)
            return index;
        _fileFree[_fileFreeCount++] = index;
        FileRegistrationsRefused++;
        return -1;
    }

    public override int RegisteredFiles => _fileFree is null ? 0 : FileSlots - Volatile.Read(ref _fileFreeCount);

    public override void UnregisterFile(int index)
    {
        if (_fileFree is null || _fd < 0)
            return; // the ring closed: its table went with it
        UpdateFile(index, -1);
        _fileFree[_fileFreeCount++] = index;
    }

    private int UpdateFile(int index, int fd)
    {
        unsafe
        {
            io_uring_rsrc_update2 update = new() { offset = (uint)index, data = (ulong)(&fd), nr = 1 };
            int r = io_uring_register_struct(_fd, IORING_REGISTER_FILES_UPDATE2, ref update);
            return r >= 0 ? r : -Marshal.GetLastPInvokeError();
        }
    }

    /// <summary>A registered region spans at most 1 GiB (the kernel's limit).</summary>
    private const long MaxRegisteredRegion = 1L << 30;

    /// <summary>Places for caller memory in each ring's table of registered buffers (RingMemory blocks; the kernel allows 16,384 entries).</summary>
    private const int CallerSlots = 1024;

    private int[]? _callerFree;   // free places for caller memory (a stack); null while the ring registers none
    private int _callerFreeCount;

    public override bool RegistersCallerBuffers => _callerFree is not null;

    /// <summary>
    /// Ring thread (SINGLE_ISSUER: the submitter registers): one table of registered buffers, the slab first, in regions of
    /// at most 1 GiB made of whole buffers, then <see cref="CallerSlots"/> empty places for caller memory
    /// (<see cref="RegisterCallerBuffer"/>). Pages are pinned once instead of for every operation that reads or writes
    /// into them (with O_DIRECT, about a quarter of the kernel's work on a 4 KiB read). The slab refused (locked memory,
    /// RLIMIT_MEMLOCK without CAP_IPC_LOCK): the table holds the places alone, and the ring reads into its buffers as before.
    /// </summary>
    private void RegisterBuffers()
    {
        int perChunk = BufferCount > 0 ? (int)Math.Min(BufferCount, MaxRegisteredRegion / BufferSize) : 0;
        int chunks = perChunk > 0 ? (BufferCount + perChunk - 1) / perChunk : 0;
        var table = new IoVec[chunks + CallerSlots]; // the places after the slab: empty entries (null base, length 0)
        for (int c = 0; c < chunks; c++)
        {
            int first = c * perChunk;
            int count = Math.Min(perChunk, BufferCount - first);
            table[c] = new IoVec { iov_base = Buffer(first), iov_len = (nuint)count * (nuint)BufferSize };
        }

        int slabRegions = chunks;
        long slabBytes = (long)BufferCount * BufferSize;
        if (_lazySlab && chunks > 0)
        {
            // The slab's places stay empty until the ring lends its first buffer (RegisterSlabNow): an application that
            // never leases (it reads into its own memory) pins no slab, and keeps its locked memory for its own blocks
            _slabTable = table[..chunks];
            _slabPerChunk = perChunk;
            for (int c = 0; c < chunks; c++)
                table[c] = default;
            if (io_uring_register(_fd, IORING_REGISTER_BUFFERS, table.AsSpan()) != 0)
                return; // no registered buffers at all (a kernel without empty entries, or locked memory exhausted)
            _slabPending = true;
            InitCallerSlots(chunks);
            return;
        }

        if (io_uring_register(_fd, IORING_REGISTER_BUFFERS, table.AsSpan()) != 0)
        {
            int errno = Marshal.GetLastPInvokeError();
            slabRegions = 0;
            if (chunks > 0)
                CountRefused(slabBytes, $"the ring's buffers: {RegistrationFailure(errno)}");
            if (chunks == 0 || io_uring_register(_fd, IORING_REGISTER_BUFFERS, table.AsSpan(chunks)) != 0)
                return; // no registered buffers at all (a kernel without empty entries, or locked memory exhausted)
        }
        else if (chunks > 0)
        {
            CountSlabRegistered(slabBytes);
        }

        _buffersPerChunk = slabRegions > 0 ? perChunk : 0;
        InitCallerSlots(slabRegions);
    }

    /// <summary>The places of caller memory, after the <paramref name="slabRegions"/> places of the slab.</summary>
    private void InitCallerSlots(int slabRegions)
    {
        _callerLengths = new int[slabRegions + CallerSlots];
        int[] free = new int[CallerSlots];
        for (int i = 0; i < CallerSlots; i++)
            free[i] = slabRegions + CallerSlots - 1 - i; // the lowest index on top
        _callerFreeCount = CallerSlots;
        _callerFree = free;
    }

    private readonly bool _lazySlab;
    private bool _slabPending;     // the slab's places are empty until the first lent buffer (RegisterSlabNow)
    private IoVec[]? _slabTable;   // the slab's regions, to register then
    private int _slabPerChunk;

    public override bool SlabRegistrationPending => _slabPending;

    /// <summary>Ring thread, before it lends its first buffer: the slab's regions go into their empty places.</summary>
    public override void RegisterSlabNow()
    {
        if (!_slabPending || _slabTable is not { } regions)
            return;
        _slabPending = false;
        long slabBytes = (long)BufferCount * BufferSize;
        for (int c = 0; c < regions.Length; c++)
        {
            int r = UpdateBuffer(c, regions[c].iov_base, (int)regions[c].iov_len);
            if (r != 1)
            {
                for (int done = 0; done < c; done++)
                    UpdateBuffer(done, 0, 0); // all or nothing: a slab half registered would mix fixed and plain reads
                CountRefused(slabBytes, $"the ring's buffers: {RegistrationFailure(-r)}");
                return;
            }
        }

        CountSlabRegistered(slabBytes);
        _buffersPerChunk = _slabPerChunk; // from now on, reads into the slab name their region (READ_FIXED)
    }

    /// <summary>
    /// Ring thread: puts a block of caller memory in a free place of the table (its pages pinned now, for as long as it
    /// stays). -1: no place left, a block over 1 GiB, or the kernel refused (locked memory).
    /// </summary>
    public override int RegisterCallerBuffer(nint address, int length)
    {
        if (_callerFree is null || length <= 0)
            return -1;
        if (_callerFreeCount == 0)
        {
            CountRefused(length, $"no place left: a ring registers {CallerSlots:N0} blocks of caller memory at most (allocate one RingMemory and use slices of it)");
            return -1;
        }

        if (length > MaxRegisteredRegion)
        {
            CountRefused(length, "a block over 1 GiB, the kernel's limit for one registered region");
            return -1;
        }

        int index = _callerFree[--_callerFreeCount];
        int r = UpdateBuffer(index, address, length);
        if (r == 1)
        {
            _callerLengths![index] = length;
            CountRegistered(length);
            return index;
        }

        _callerFree[_callerFreeCount++] = index;
        CountRefused(length, RegistrationFailure(-r));
        return -1;
    }

    public override void UnregisterCallerBuffer(int index)
    {
        if (_callerFree is null || _fd < 0)
            return; // the ring closed: its table went with it
        UpdateBuffer(index, 0, 0); // an empty entry again: the kernel lets the pages go once no operation uses them
        CountRegistered(-_callerLengths![index]);
        _callerLengths[index] = 0;
        _callerFree[_callerFreeCount++] = index;
    }

    private int[]? _callerLengths; // the length registered at each index of the table (0: empty), for the count of registered bytes

    /// <summary>Why the kernel refused a registration, in terms an operator can act on.</summary>
    private static string RegistrationFailure(int errno) => errno == ENOMEM
        ? $"the locked-memory limit (RLIMIT_MEMLOCK is {MemlockLimit()}): raise it (systemd LimitMEMLOCK=, docker --ulimit memlock=, ulimit -l) or grant CAP_IPC_LOCK"
        : $"the kernel refused it: {ErrorMessage(errno)}";

    /// <summary>Replaces entry <paramref name="index"/> of the table: the count of entries updated (1), or -errno.</summary>
    private int UpdateBuffer(int index, nint address, int length)
    {
        IoVec entry = new() { iov_base = address, iov_len = (nuint)length };
        unsafe
        {
            io_uring_rsrc_update2 update = new() { offset = (uint)index, data = (ulong)(&entry), nr = 1 };
            int r = io_uring_register_struct(_fd, IORING_REGISTER_BUFFERS_UPDATE, ref update);
            return r >= 0 ? r : -Marshal.GetLastPInvokeError();
        }
    }

    // ---- Building -------------------------------------------------------------------------------

    /// <summary>
    /// Fills the next SQE, once the queue has room for it. The tail is published to the kernel only before the next system call.
    /// Whoever calls it counts the entry as not submitted, but only after: what is counted is what the kernel is handed here.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private unsafe int Prep(byte opcode, int fd, ulong address, uint length, ulong offset, uint opFlags, ulong userData, ushort bufIndex = 0, byte sqeFlags = 0)
    {
        uint tail = _sqLocalTail;
        if (tail - Volatile.Read(ref *_sqHead) >= _sqEntries && !TryMakeRoom())
            return StatusFromErrno(EBUSY);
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
        sqe->buf_index = bufIndex;
        _sqLocalTail = tail + 1;
        return 0;
    }

    /// <summary>
    /// The queue is full: the kernel takes what is in it. RingThread bounds what the files have in flight, not what the sockets of the
    /// ring do, which share the queue. False when it takes nothing (it is out of memory).
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private unsafe bool TryMakeRoom()
    {
        Submit();
        return _sqLocalTail - Volatile.Read(ref *_sqHead) < _sqEntries;
    }

    /// <summary>
    /// Scatter/gather: <see cref="IoOp.Segments"/> iovecs. A read or write into a slab buffer names its registered region
    /// (READ_FIXED, WRITE_FIXED) once the slab is registered, and one into registered caller memory names its entry.
    /// </summary>
    protected override int Build(IoOp op, nint file, nuint userData)
    {
        int fd = (int)file;
        byte fixedFile = (file & RegisteredFileTag) != 0 ? IOSQE_FIXED_FILE : (byte)0; // a place of the table (RingFile.HandleFor)
        uint dsync = op.WriteThrough ? RWF_DSYNC : 0;
        if (op.Kind is OpKind.Read or OpKind.Write)
        {
            int perChunk = _buffersPerChunk;
            ulong address;
            int registered;
            if (op.Buffer >= 0)
            {
                address = (ulong)Buffer(op.Buffer);
                registered = perChunk == 0 ? -1 : perChunk == BufferCount ? 0 : op.Buffer / perChunk; // one region: no division
            }
            else
            {
                address = (ulong)op.Address;
                registered = op.RegisteredIndex;
            }

            if (registered >= 0)
            {
                return op.Kind == OpKind.Read
                    ? Prep(IORING_OP_READ_FIXED, fd, address, (uint)op.Length, (ulong)op.Offset, 0, userData, (ushort)registered, fixedFile)
                    : Prep(IORING_OP_WRITE_FIXED, fd, address, (uint)op.Length, (ulong)op.Offset, dsync, userData, (ushort)registered, fixedFile);
            }
        }

        return op.Kind switch
        {
            OpKind.Read => Prep(IORING_OP_READ, fd, (ulong)MemoryOf(op), (uint)op.Length, (ulong)op.Offset, 0, userData, 0, fixedFile),
            OpKind.Write => Prep(IORING_OP_WRITE, fd, (ulong)MemoryOf(op), (uint)op.Length, (ulong)op.Offset, dsync, userData, 0, fixedFile),
            OpKind.ReadScatter => Prep(IORING_OP_READV, fd, (ulong)op.Address, (uint)op.Segments, (ulong)op.Offset, 0, userData, 0, fixedFile),
            OpKind.WriteGather => Prep(IORING_OP_WRITEV, fd, (ulong)op.Address, (uint)op.Segments, (ulong)op.Offset, dsync, userData, 0, fixedFile),
            _ => (FlushMode)op.FlushMode switch
            {
                FlushMode.NoSync => Prep(IORING_OP_SYNC_FILE_RANGE, fd, 0, 0, 0, SYNC_FILE_RANGE_WRITE, userData, 0, fixedFile),
                FlushMode.Full => Prep(IORING_OP_FSYNC, fd, 0, 0, 0, 0, userData, 0, fixedFile),
                _ => Prep(IORING_OP_FSYNC, fd, 0, 0, 0, IORING_FSYNC_DATASYNC, userData, 0, fixedFile),
            },
        };
    }

    /// <summary>The bit of a handle value that names a place of the ring's table of registered files rather than a descriptor.</summary>
    internal const long RegisteredFileTag = 1L << 40;

    protected override int BuildCancel(nint file, nuint target, nuint userData) => Prep(IORING_OP_ASYNC_CANCEL, -1, target, 0, 0, 0, userData);

    /// <summary>
    /// The request that lets other threads wake the ring: a multishot poll on the eventfd (one completion per
    /// write, never re-armed), or a read of it re-armed after each wake-up if the kernel refuses the poll.
    /// </summary>
    private void ArmWake()
    {
        int hr = _multishotWake
            ? Prep(IORING_OP_POLL_ADD, _eventFd, 0, IORING_POLL_ADD_MULTI, 0, POLLIN, WakeUserData)
            : Prep(IORING_OP_READ, _eventFd, (ulong)_wakeValue, 8, 0, 0, WakeUserData);
        if (hr >= 0)
        {
            _unsubmitted++; // not in flight: it never completes on its own
            _wakeArmed = true;
        }
    }

    private void OnWakeCompletion(int res, uint flags)
    {
        if ((flags & IORING_CQE_F_MORE) != 0)
            return; // the multishot poll stays armed

        _wakeArmed = false;
        if (_multishotWake && res < 0 && res != -ECANCELED)
            _multishotWake = false; // the kernel refused the poll: fall back to a read
        if (Volatile.Read(ref _closing) == 0)
            ArmWake();
    }

    // ---- Submitting and popping -----------------------------------------------------------------

    /// <summary>io_uring_enter; returns the result or -errno. <paramref name="arg"/>: the address of an io_uring_getevents_arg, or 0.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private unsafe int Enter(uint toSubmit, uint minComplete, uint flags, nint arg = 0, nuint argSize = 0)
    {
        Volatile.Write(ref *_sqTail, _sqLocalTail); // release: the kernel reads the entries only after it sees the tail
        KernelCalls++;
        int r = io_uring_enter(_enterFd, toSubmit, minComplete, flags | _enterFlags, arg, argSize);
        return r >= 0 ? r : -Marshal.GetLastPInvokeError();
    }

    private unsafe void Submitted(int r)
    {
        // What the kernel has not taken yet, read from the ring itself rather than counted: it cannot drift.
        int before = _unsubmitted;
        _unsubmitted = (int)(_sqLocalTail - Volatile.Read(ref *_sqHead));
        CountSubmitted(before - _unsubmitted); // a submission in a call that also sleeps or reaps counts too
        if (r == -ETIME)
            return;
        if (r < 0 && r is not (-EAGAIN or -EBUSY or -EINTR))
            throw new IoRingException(StatusFromErrno(-r), -1); // anything else (EBADR: a completion was lost): the ring is broken
    }

    public override void Submit()
    {
        if (_unsubmitted == 0)
            return;
        // GETEVENTS with no minimum also posts the completions that wait for this thread (COOP/DEFER_TASKRUN)
        Submitted(Enter((uint)_unsubmitted, 0, _taskrunFlag ? IORING_ENTER_GETEVENTS : 0));
    }

    /// <summary>Submits and waits a second at most for one completion (closing the ring).</summary>
    private unsafe void SubmitAndWaitOne()
    {
        kernel_timespec timeout = new() { tv_sec = 1 };
        io_uring_getevents_arg arg = new() { ts = (ulong)&timeout };
        Submitted(Enter((uint)_unsubmitted, 1, IORING_ENTER_GETEVENTS | IORING_ENTER_EXT_ARG, (nint)(&arg), (nuint)sizeof(io_uring_getevents_arg)));
    }

    /// <summary>
    /// User mode: reads the queue's tail once and publishes its head once. One system call when the queue is empty
    /// and the kernel holds completions back for this thread (DEFER_TASKRUN). On a service ring that call does not
    /// submit what was built: it runs between the continuations of a turn, and a submission there (tens of µs for a few
    /// dozen requests) ate the turn's inline budget: 22 % of the continuations went to the thread pool instead of 0.02 %.
    /// On a code ring it does (<see cref="RingEngine.SubmitWhenFetching"/>): otherwise, while the completions of a deep
    /// flow kept coming, what their continuations issued waited for the turn to end and the device ran dry.
    /// </summary>
    private static readonly int FetchSubmitBatch = Tuning.FetchSubmitBatch; // 16

    /// <summary>
    /// Whether a code ring submits in the call that fetches its held-back completions: a batch that pays for its call
    /// (<see cref="FetchSubmitBatch"/>), once the device holds no more of its operations than wait to be submitted.
    /// </summary>
    internal static bool SubmitsWhenFetching(int unsubmitted, int inFlight) =>
        unsubmitted >= FetchSubmitBatch && unsubmitted >= inFlight - unsubmitted;

    public override unsafe int TryPopMany(Span<RingCompletion> completions)
    {
        uint head = *_cqHead;
        uint tail = Volatile.Read(ref *_cqTail);
        if (head == tail)
        {
            if (!_taskrunFlag || (Volatile.Read(ref *_sqFlags) & (IORING_SQ_TASKRUN | IORING_SQ_CQ_OVERFLOW)) == 0)
                return 0;
            // A code ring also submits there a batch that pays for its call, once the device holds no more of its
            // operations than wait to be submitted. With sockets, always: what they send has a peer that waits for it
            bool submit = CarriesStreams ? _unsubmitted > 0 : SubmitWhenFetching && SubmitsWhenFetching(_unsubmitted, _inFlight);
            if (submit)
                FetchSubmits++;
            Submitted(Enter(submit ? (uint)_unsubmitted : 0, 0, IORING_ENTER_GETEVENTS));
            tail = Volatile.Read(ref *_cqTail);
        }

        int n = 0;
        while (head != tail && n < completions.Length)
        {
            io_uring_cqe* cqe = &_cqes[head & _cqMask];
            ulong userData = cqe->user_data;
            int res = cqe->res;
            uint flags = cqe->flags;
            head++;
            if (userData >= EngineCancelUserData && userData <= WakeUserData)
            {
                if (userData == WakeUserData)
                    OnWakeCompletion(res, flags);
                continue;
            }

            if (userData >= StreamBase)
            {
                completions[n++] = new RingCompletion((nuint)userData, res, (int)flags); // a stream's: as the kernel gives it
                continue;
            }

            _inFlight--;
            completions[n++] = res >= 0 ? new RingCompletion((nuint)userData, 0, res) : new RingCompletion((nuint)userData, StatusFromErrno(-res), 0);
        }

        Volatile.Write(ref *_cqHead, head); // release: the kernel may reuse the entries
        return n;
    }

    // ---- Sleeping -------------------------------------------------------------------------------

    /// <summary>
    /// Submits what was built and sleeps, in one system call. The wait is bounded (a lost wake-up costs one
    /// second, not a hung ring). If the kernel takes only part of the submission it returns without waiting.
    /// </summary>
    public override unsafe void Sleep(long nanoseconds, bool safety)
    {
        if (!_wakeArmed)
        {
            ArmWake(); // the kernel took nothing when it was armed last: no other thread could wake the ring, for good
            if (!_wakeArmed)
                nanoseconds = Math.Min(nanoseconds, 1_000_000);
        }

        kernel_timespec timeout = new() { tv_sec = nanoseconds / 1_000_000_000, tv_nsec = nanoseconds % 1_000_000_000 };
        io_uring_getevents_arg arg = new() { ts = (ulong)&timeout };
        int r = Enter((uint)_unsubmitted, 1, IORING_ENTER_GETEVENTS | IORING_ENTER_EXT_ARG, (nint)(&arg), (nuint)sizeof(io_uring_getevents_arg));
        if (r == -ETIME && _inFlight > 0 && safety)
            WaitTimeouts++; // an idle ring times out every second; with operations in flight, it hints at a lost wake-up
        Submitted(r);
    }

    protected override void SendWake() => SignalEventFd(_eventFd);

    protected override void FreeWake()
    {
        if (_eventFd >= 0)
            close(_eventFd);
    }

    // ---- Lifetime -------------------------------------------------------------------------------

    /// <summary>On the ring thread (its registered descriptor is only valid there), or before it attached.</summary>
    public override void Dispose()
    {
        if (_fd < 0)
            return;

        Interlocked.Exchange(ref _closing, 1);

        bool idle;
        try
        {
            // The wake-up request never completes on its own: cancel it, so nothing of ours stays in the kernel.
            if (_wakeArmed && _attached && Prep(IORING_OP_ASYNC_CANCEL, -1, WakeUserData, 0, 0, 0, EngineCancelUserData) >= 0)
                _unsubmitted++;

            Span<RingCompletion> discarded = stackalloc RingCompletion[16];
            while (_attached && (_inFlight > 0 || _wakeArmed))
            {
                SubmitAndWaitOne();
                while (TryPopMany(discarded) > 0)
                {
                }
            }

            idle = true;
        }
        catch
        {
            idle = false; // keep the memory alive rather than risk the kernel writing into freed pages
        }

        if (_ringRegistered)
        {
            io_uring_rsrc_update update = new() { offset = (uint)_enterFd };
            io_uring_register(_fd, IORING_UNREGISTER_RING_FDS, new Span<io_uring_rsrc_update>(ref update));
            _ringRegistered = false;
        }

        unsafe
        {
            if (_sqes is not null)
                munmap((nint)_sqes, _sqesSize);
            _sqes = null;
        }

        if (_rings != 0)
            munmap(_rings, _ringsSize);
        _rings = 0;
        close(_fd);
        _fd = -1;
        ReleaseWake(); // the engine's reference: the eventfd is closed now, or by the last thread still inside Wake
        SlabReleasable = idle;
        if (idle)
        {
            RawMemory.AlignedFree(_wakeValue);
            _wakeValue = 0;
            FreeStreams();
        }
    }
}
