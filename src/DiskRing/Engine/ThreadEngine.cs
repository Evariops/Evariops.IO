using System.Numerics;
using System.Runtime.InteropServices;
using DiskRing.Interop;
using static DiskRing.Interop.Linux;

namespace DiskRing;

/// <summary>
/// Linux without io_uring (RHEL and container defaults, an old kernel, RLIMIT_MEMLOCK, DISKRING_IO_URING=0): the
/// same ring interface over blocking system calls (pread, pwritev2, fdatasync...) run by a set of worker threads
/// shared by every ring. Everything above the engine (adaptive resumption, admission, scans, writers) is unchanged;
/// only the kernel path differs, so throughput is bounded by the workers as it is for .NET's own file I/O.
/// </summary>
internal sealed class ThreadEngine : RingEngine
{
    private readonly Work[] _work;                      // indexed by user data (in-flight id)
    private readonly List<Work> _built = [];
    private readonly Submissions _submissions;          // submitted work, taken by the workers
    private Work? _doneHead;                            // finished work: a stack that workers push onto, the ring takes whole
    private Work? _done;                                // ring thread: what is left of the stack taken last
    private readonly Queue<RingCompletion> _cancels = new(); // ring thread: completions of cancellations
    private readonly nint _signal;                      // futex word: 1 when completions or a wake-up are pending (native: its address never moves)
    private int _signalRefs = 1;                        // the engine's reference and those of the threads signaling right now: the last one frees the word
    private int _closing;
    private readonly string _reason;

    public ThreadEngine(int submissionQueueSize, RingPoolOptions options, string reason)
        : base(options.Buffers, options.BufferSize)
    {
        _reason = reason;
        _work = new Work[submissionQueueSize];
        for (int i = 0; i < _work.Length; i++)
            _work[i] = new Work(this);
        _signal = RawMemory.AlignedAlloc(64, 64);
        SignalWord = 0;
        _submissions = new Submissions((int)BitOperations.RoundUpToPowerOf2((uint)submissionQueueSize));
        Workers.Register(_submissions);
    }

    /// <summary>The futex word, for atomic operations (valid until the last reference is released: see <see cref="ReleaseSignal"/>).</summary>
    private unsafe ref int SignalWord => ref *(int*)_signal;

    public override string Description => $"threads (io_uring unavailable: {_reason})";

    /// <summary>Worker threads started so far in this process (tests).</summary>
    internal static int WorkerThreads => Workers.Threads;

    public override bool RegisteredBuffers => false;

    /// <summary>A flush after preceding operations is held back by RingThread until they complete.</summary>
    public override bool KernelOrdersFlushes => false;

    /// <summary>No: submitting hands the work to the workers and costs no system call; the sleep only waits.</summary>
    public override bool SleepSubmits => false;

    // ---- Building -------------------------------------------------------------------------------

    private int Build(nuint userData, Kind kind, in IORING_HANDLE_REF file, long offset, nint address, int length, bool dsync)
    {
        if (userData >= (nuint)_work.Length)
            return StatusFromErrno(EINVAL);
        Work w = _work[userData];
        w.Kind = kind;
        w.Fd = (int)file.Handle;
        w.Offset = offset;
        w.Address = address;
        w.Length = length;
        w.DSync = dsync;
        w.UserData = userData;
        _built.Add(w);
        Built();
        return 0;
    }

    public override int TryBuildRead(in IORING_HANDLE_REF file, long offset, int buffer, nint raw, int length, nuint userData) =>
        Build(userData, Kind.Read, file, offset, buffer >= 0 ? Buffer(buffer) : raw, length, false);

    public override int TryBuildWrite(in IORING_HANDLE_REF file, long offset, int buffer, nint raw, int length, bool writeThrough, nuint userData) =>
        Build(userData, Kind.Write, file, offset, buffer >= 0 ? Buffer(buffer) : raw, length, writeThrough);

    public override int TryBuildScatterGather(in IORING_HANDLE_REF file, long offset, nint pages, int count, int bytes, bool gather, bool writeThrough, nuint userData) =>
        Build(userData, gather ? Kind.WriteV : Kind.ReadV, file, offset, pages, count, gather && writeThrough);

    public override int TryBuildFlush(in IORING_HANDLE_REF file, int mode, bool afterPreceding, nuint userData) =>
        Build(userData, (FlushMode)mode switch { FlushMode.NoSync => Kind.SyncRange, FlushMode.Full => Kind.FSync, _ => Kind.FDataSync }, file, 0, 0, 0, false);

    /// <summary>A blocking call cannot be cancelled: the cancellation completes at once, the operation completes normally.</summary>
    public override int TryBuildCancel(in IORING_HANDLE_REF file, nuint target, nuint userData)
    {
        Built();
        _unsubmitted--;
        _cancels.Enqueue(new RingCompletion(userData, StatusFromErrno(EALREADY), 0));
        return 0;
    }

    // ---- Submitting and popping -----------------------------------------------------------------

    public override void Submit()
    {
        foreach (Work w in _built)
            Workers.Enqueue(_submissions, w);
        _built.Clear();
        _unsubmitted = 0;
    }

    public override void SubmitAndWait(int count, uint milliseconds)
    {
        Submit();
        WaitSignal(milliseconds == uint.MaxValue ? -1 : milliseconds * 1_000_000L);
    }

    public override bool TryPop(out RingCompletion completion)
    {
        if (_cancels.TryDequeue(out completion))
        {
            _inFlight--;
            return true;
        }

        Work? work = _done ?? Interlocked.Exchange(ref _doneHead, null);
        if (work is null)
            return false;
        _done = work.NextDone;
        work.NextDone = null;
        completion = new RingCompletion(work.UserData, work.Status, work.Bytes);
        _inFlight--;
        return true;
    }

    public override bool HasCompletions => _cancels.Count > 0 || _done is not null || Volatile.Read(ref _doneHead) is not null;

    // ---- Sleeping -------------------------------------------------------------------------------

    public override bool PrepareSleep() => false;

    public override void Sleep(int batch, bool brief = false) => WaitSignal(brief ? BriefMilliseconds * 1_000_000L : 1_000_000_000, expected: brief);

    private void WaitSignal(long timeoutNanoseconds, bool expected = false)
    {
        if (Interlocked.Exchange(ref SignalWord, 0) != 0 || HasCompletions)
            return;
        KernelCalls++;
        long start = System.Diagnostics.Stopwatch.GetTimestamp();
        FutexWait(_signal, 0, timeoutNanoseconds);
        // a futex wait also ends early on a signal (the runtime uses some): only a full wait is a timeout
        if (!expected && timeoutNanoseconds > 0 && _inFlight > 0 && Volatile.Read(ref SignalWord) == 0
            && System.Diagnostics.Stopwatch.GetElapsedTime(start).Ticks * 100 >= timeoutNanoseconds)
            WaitTimeouts++;
    }

    private void Signal()
    {
        if (Interlocked.Exchange(ref SignalWord, 1) == 0)
            FutexWake(_signal, 1);
    }

    public override void Wake()
    {
        if (Volatile.Read(ref _closing) != 0 || !TryReferenceSignal())
            return;
        Interlocked.Increment(ref WakesSent);
        Signal();
        ReleaseSignal();
    }

    /// <summary>Worker thread: an operation finished (a lock-free push, then the futex).</summary>
    private void Complete(Work work, int status, int bytes)
    {
        Workers.Released(); // first: the ring, woken below, may queue its next operation before this thread is back
        work.Status = status;
        work.Bytes = bytes;
        bool referenced = TryReferenceSignal(); // always, in practice: the engine waits for its work before it closes
        Work? head = Volatile.Read(ref _doneHead);
        while (true)
        {
            work.NextDone = head;
            Work? seen = Interlocked.CompareExchange(ref _doneHead, work, head);
            if (seen == head)
                break;
            head = seen;
        }

        if (referenced)
        {
            Signal();
            ReleaseSignal();
        }
    }

    /// <summary>Takes a reference on the futex word, unless it is freed already (the count reached 0).</summary>
    private bool TryReferenceSignal()
    {
        int refs = Volatile.Read(ref _signalRefs);
        while (refs > 0)
        {
            int seen = Interlocked.CompareExchange(ref _signalRefs, refs + 1, refs);
            if (seen == refs)
                return true;
            refs = seen;
        }

        return false;
    }

    private void ReleaseSignal()
    {
        if (Interlocked.Decrement(ref _signalRefs) == 0)
            RawMemory.AlignedFree(_signal); // the last one out: nobody signals any more
    }

    // ---- Lifetime -------------------------------------------------------------------------------

    public override void Dispose()
    {
        if (Interlocked.Exchange(ref _closing, 1) != 0)
            return;
        Submit();
        while (_inFlight > 0)
        {
            WaitSignal(1_000_000_000); // waits for the kernel calls in flight, not for a lock
            while (TryPop(out _))
            {
            }
        }

        Workers.Unregister(_submissions); // nothing of ours is queued any more
        FreeSlab();
        ReleaseSignal(); // the engine's reference: the word goes when the last thread signaling lets it go
    }

    // ---- Work and workers -----------------------------------------------------------------------

    private enum Kind : byte { Read, Write, ReadV, WriteV, FSync, FDataSync, SyncRange }

    private sealed class Work(ThreadEngine engine)
    {
        public Kind Kind;
        public int Fd;
        public long Offset;
        public nint Address;              // the data, or the iovecs of ReadV and WriteV
        public int Length;
        public bool DSync;
        public nuint UserData;
        public int Status;
        public int Bytes;
        public Work? NextDone;

        public void Run()
        {
            nint r;
            do
            {
                r = Kind switch
                {
                    Kind.Read => pread(Fd, Address, (nuint)Length, Offset),
                    Kind.Write => PWriteOne(Fd, Address, (nuint)Length, Offset, DSync ? (int)RWF_DSYNC : 0),
                    Kind.ReadV => preadv(Fd, Address, Length, Offset),
                    Kind.WriteV => pwritev2(Fd, Address, Length, Offset, DSync ? (int)RWF_DSYNC : 0),
                    Kind.FSync => fsync(Fd),
                    Kind.FDataSync => fdatasync(Fd),
                    _ => sync_file_range(Fd, 0, 0, SYNC_FILE_RANGE_WRITE),
                };
            }
            while (r < 0 && Marshal.GetLastPInvokeError() == EINTR);

            if (r < 0)
                engine.Complete(this, StatusFromErrno(Marshal.GetLastPInvokeError()), 0);
            else
                engine.Complete(this, 0, Kind is Kind.FSync or Kind.FDataSync or Kind.SyncRange ? 0 : (int)r);
        }
    }

    /// <summary>
    /// The work a ring submitted, in order: one producer (the ring thread), any number of consumers (the workers), in a
    /// ring buffer that holds every work item of the ring at once, so the producer never waits for room. A consumer
    /// reads the head, then takes it by CAS; the producer only fills a slot that every consumer has moved past.
    /// </summary>
    [StructLayout(LayoutKind.Explicit)]
    private sealed class Submissions
    {
        [FieldOffset(0)] private readonly Work?[] _slots;
        [FieldOffset(8)] public int Slot;      // place in Workers' table
        [FieldOffset(12)] private readonly int _mask;
        [FieldOffset(64)] private long _head;  // consumers
        [FieldOffset(128)] private long _tail; // the producer

        public Submissions(int capacity)
        {
            _slots = new Work?[capacity];
            _mask = capacity - 1;
        }

        public void Publish(Work work)
        {
            long tail = _tail;
            Volatile.Write(ref _slots[tail & _mask], work);
            Volatile.Write(ref _tail, tail + 1);
        }

        public Work? TryTake()
        {
            long head = Volatile.Read(ref _head);
            while (head < Volatile.Read(ref _tail))
            {
                Work? work = Volatile.Read(ref _slots[head & _mask]);
                long seen = Interlocked.CompareExchange(ref _head, head + 1, head);
                if (seen == head)
                    return work;
                head = seen;
            }

            return null;
        }
    }

    /// <summary>
    /// Worker threads shared by every fallback ring of the process. A thread is added when the items queued and not
    /// claimed yet outnumber the threads that hold none, up to <see cref="MaxThreads"/>: blocking calls in flight at
    /// once = threads. A worker claims an item of the count, then takes work from the rings' queues, starting where
    /// it stopped last time.
    /// </summary>
    /// <remarks>
    /// The two counts share one 64-bit word, changed atomically: items queued and not claimed yet in the low half (also
    /// the futex word: x86-64 and arm64 are little-endian), threads that hold no item in the high half. A claim takes
    /// an item and a free thread in one exchange, so the thread that queues an item compares both as of one instant. In
    /// two words, a queuing thread that read one count before a claim and the other after it started a worker for an
    /// item already taken (a caller that waits for each result, measured: one extra thread every few hundred reads).
    /// </remarks>
    private static class Workers
    {
        private const int MaxQueues = 4096;
        private const long OneFree = 1L << 32;
        private static readonly Submissions?[] s_queues = new Submissions?[MaxQueues];
        private static int s_queueCount;                       // slots used so far (the highest + 1)
        private static readonly nint s_state = Allocate();     // unclaimed items | free threads << 32 (native: never moves, never freed)
        private static int s_waiters;
        private static int s_threads;
        private static readonly int MaxThreads = Math.Clamp(Environment.ProcessorCount * 8, 32, 512);

        [ThreadStatic]
        private static int t_cursor;

        public static void Register(Submissions queue)
        {
            for (int i = 0; i < MaxQueues; i++)
            {
                if (Volatile.Read(ref s_queues[i]) is not null || Interlocked.CompareExchange(ref s_queues[i], queue, null) is not null)
                    continue;
                queue.Slot = i;
                int count = Volatile.Read(ref s_queueCount);
                while (count <= i)
                {
                    int seen = Interlocked.CompareExchange(ref s_queueCount, i + 1, count);
                    if (seen == count)
                        break;
                    count = seen;
                }

                return;
            }

            throw new InvalidOperationException($"More than {MaxQueues} rings without io_uring in this process.");
        }

        public static void Unregister(Submissions queue) => Volatile.Write(ref s_queues[queue.Slot], null);

        private static Work? TakeAny()
        {
            int count = Volatile.Read(ref s_queueCount);
            int start = t_cursor;
            for (int k = 0; k < count; k++)
            {
                int i = (int)((uint)(start + k) % (uint)count);
                if (Volatile.Read(ref s_queues[i])?.TryTake() is { } work)
                {
                    t_cursor = i + 1; // the next search starts after this queue: every ring gets its turn
                    return work;
                }
            }

            return null;
        }

        private static nint Allocate()
        {
            nint word = RawMemory.AlignedAlloc(64, 64);
            RawMemory.Clear(word, sizeof(long));
            return word;
        }

        /// <summary>The state word, for atomic operations (its low half is the futex word).</summary>
        private static unsafe ref long State => ref *(long*)s_state;

        private static int Unclaimed(long state) => (int)state;

        private static int Free(long state) => (int)(state >> 32);

        public static void Enqueue(Submissions queue, Work work)
        {
            queue.Publish(work);
            long state = Interlocked.Increment(ref State); // one more unclaimed item, once it is published: a claim always finds one
            if (Volatile.Read(ref s_waiters) > 0)
                FutexWake(s_state, 1);

            // A worker between two items (its result just handed over) takes the next one itself. Counting only the
            // waiting workers, the ring started a thread for nothing (and allocated it) whenever its caller issued
            // operations one after the other: each one found the worker on its way back.
            if (Unclaimed(state) > Free(state) && Volatile.Read(ref s_threads) < MaxThreads)
                Start();
        }

        /// <summary>Worker thread: its item is done (before the result is handed over: the ring may queue the next one at once).</summary>
        public static void Released() => Interlocked.Add(ref State, OneFree);

        public static int Threads => Volatile.Read(ref s_threads);

        private static void Start()
        {
            if (Interlocked.Increment(ref s_threads) > MaxThreads)
            {
                Interlocked.Decrement(ref s_threads);
                return;
            }

            Interlocked.Add(ref State, OneFree); // free from now on: the items queued next count on it
            new Thread(Loop, 256 * 1024) { IsBackground = true, Name = "DiskRing worker" }.Start();
        }

        private static void Loop()
        {
            while (true)
            {
                long state = Volatile.Read(ref State);
                if (Unclaimed(state) > 0)
                {
                    // One item fewer, one free thread fewer, in one exchange
                    if (Interlocked.CompareExchange(ref State, state - 1 - OneFree, state) != state)
                        continue;

                    // Claimed: the count goes up once an item is published, and every taker holds a claim, so one is
                    // there for us. Should the search still miss it, give the claim back and start over.
                    if (TakeAny() is not { } work)
                    {
                        Interlocked.Add(ref State, 1 + OneFree);
                        continue;
                    }

                    work.Run(); // free again once the call returns (Released)
                    continue;
                }

                Interlocked.Increment(ref s_waiters);
                if (Unclaimed(Volatile.Read(ref State)) == 0)
                    FutexWait(s_state, 0);
                Interlocked.Decrement(ref s_waiters);
            }
        }
    }
}
