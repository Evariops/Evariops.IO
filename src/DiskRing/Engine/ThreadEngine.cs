using System.Collections.Concurrent;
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
internal sealed unsafe class ThreadEngine : RingEngine
{
    private readonly Work[] _work;                      // indexed by user data (in-flight id)
    private readonly List<Work> _built = [];
    private readonly ConcurrentQueue<RingCompletion> _completions = new();
    private readonly int* _signal;                      // futex word: 1 when completions or a wake-up are pending
    private int _users;                                 // threads signaling right now: the word is not freed under them
    private int _closing;
    private readonly string _reason;

    public ThreadEngine(int submissionQueueSize, RingPoolOptions options, string reason)
        : base(options.Buffers, options.BufferSize)
    {
        _reason = reason;
        _work = new Work[submissionQueueSize];
        for (int i = 0; i < _work.Length; i++)
            _work[i] = new Work(this);
        _signal = (int*)NativeMemory.AlignedAlloc(64, 64);
        *_signal = 0;
    }

    public override string Description => $"threads (io_uring unavailable: {_reason})";

    public override bool RegisteredBuffers => false;

    /// <summary>The engine holds no kernel state per thread: any thread holding the ring's turn may submit.</summary>
    public override bool AcceptsOtherSubmitters => true;

    /// <summary>A flush after preceding operations is held back by RingThread until they complete.</summary>
    public override bool KernelOrdersFlushes => false;

    /// <summary>
    /// No: a caller may build into the engine while the ring thread sleeps (it holds the ring's turn then), so the
    /// list of built work is only touched under that turn; submitting costs no system call here anyway.
    /// </summary>
    public override bool SleepSubmits => false;

    // ---- Building -------------------------------------------------------------------------------

    private int Build(nuint userData, Kind kind, in IORING_HANDLE_REF file, long offset, byte* address, int length, bool dsync)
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

    public override int TryBuildRead(in IORING_HANDLE_REF file, long offset, int buffer, byte* raw, int length, nuint userData) =>
        Build(userData, Kind.Read, file, offset, buffer >= 0 ? Buffer(buffer) : raw, length, false);

    public override int TryBuildWrite(in IORING_HANDLE_REF file, long offset, int buffer, byte* raw, int length, bool writeThrough, nuint userData) =>
        Build(userData, Kind.Write, file, offset, buffer >= 0 ? Buffer(buffer) : raw, length, writeThrough);

    public override int TryBuildScatterGather(in IORING_HANDLE_REF file, long offset, ulong* pages, int count, int bytes, bool gather, bool writeThrough, nuint userData) =>
        Build(userData, gather ? Kind.WriteV : Kind.ReadV, file, offset, (byte*)pages, count, gather && writeThrough);

    public override int TryBuildFlush(in IORING_HANDLE_REF file, int mode, bool afterPreceding, nuint userData) =>
        Build(userData, (FlushMode)mode switch { FlushMode.NoSync => Kind.SyncRange, FlushMode.Full => Kind.FSync, _ => Kind.FDataSync }, file, 0, null, 0, false);

    /// <summary>A blocking call cannot be cancelled: the cancellation completes at once, the operation completes normally.</summary>
    public override int TryBuildCancel(in IORING_HANDLE_REF file, nuint target, nuint userData)
    {
        Built();
        _unsubmitted--;
        _completions.Enqueue(new RingCompletion(userData, StatusFromErrno(EALREADY), 0));
        return 0;
    }

    // ---- Submitting and popping -----------------------------------------------------------------

    public override void Submit()
    {
        foreach (Work w in _built)
            Workers.Enqueue(w);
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
        if (!_completions.TryDequeue(out completion))
            return false;
        _inFlight--;
        return true;
    }

    public override bool HasCompletions => !_completions.IsEmpty;

    // ---- Sleeping -------------------------------------------------------------------------------

    public override bool PrepareSleep() => false;

    /// <summary>Called without the ring's turn when callers may submit: touches nothing but the completion signal.</summary>
    public override void Sleep(int batch) => WaitSignal(1_000_000_000);

    private void WaitSignal(long timeoutNanoseconds)
    {
        if (Interlocked.Exchange(ref *_signal, 0) != 0 || !_completions.IsEmpty)
            return;
        KernelCalls++;
        long start = System.Diagnostics.Stopwatch.GetTimestamp();
        FutexWait(_signal, 0, timeoutNanoseconds);
        // a futex wait also ends early on a signal (the runtime uses some): only a full wait is a timeout
        if (timeoutNanoseconds > 0 && _inFlight > 0 && Volatile.Read(ref *_signal) == 0
            && System.Diagnostics.Stopwatch.GetElapsedTime(start).Ticks * 100 >= timeoutNanoseconds)
            WaitTimeouts++;
    }

    private void Signal()
    {
        if (Interlocked.Exchange(ref *_signal, 1) == 0)
            FutexWake(_signal, 1);
    }

    public override void Wake()
    {
        Interlocked.Increment(ref _users);
        try
        {
            if (Volatile.Read(ref _closing) == 0)
            {
                Interlocked.Increment(ref WakesSent);
                Signal();
            }
        }
        finally
        {
            Interlocked.Decrement(ref _users);
        }
    }

    /// <summary>Worker thread: an operation finished.</summary>
    private void Complete(nuint userData, int status, int bytes)
    {
        Interlocked.Increment(ref _users);
        _completions.Enqueue(new RingCompletion(userData, status, bytes));
        Signal();
        Interlocked.Decrement(ref _users);
    }

    // ---- Lifetime -------------------------------------------------------------------------------

    public override void Dispose()
    {
        if (Interlocked.Exchange(ref _closing, 1) != 0)
            return;
        Submit();
        while (_inFlight > 0)
        {
            WaitSignal(1_000_000_000);
            while (TryPop(out _))
            {
            }
        }

        while (Volatile.Read(ref _users) != 0)
            Thread.SpinWait(1);
        NativeMemory.AlignedFree(_signal);
        FreeSlab();
    }

    // ---- Work and workers -----------------------------------------------------------------------

    private enum Kind : byte { Read, Write, ReadV, WriteV, FSync, FDataSync, SyncRange }

    private sealed class Work(ThreadEngine engine)
    {
        public Kind Kind;
        public int Fd;
        public long Offset;
        public byte* Address;
        public int Length;
        public bool DSync;
        public nuint UserData;

        public void Run()
        {
            nint r;
            do
            {
                r = Kind switch
                {
                    Kind.Read => pread(Fd, Address, (nuint)Length, Offset),
                    Kind.Write => WriteOne(),
                    Kind.ReadV => preadv(Fd, (IoVec*)Address, Length, Offset),
                    Kind.WriteV => pwritev2(Fd, (IoVec*)Address, Length, Offset, DSync ? (int)RWF_DSYNC : 0),
                    Kind.FSync => fsync(Fd),
                    Kind.FDataSync => fdatasync(Fd),
                    _ => sync_file_range(Fd, 0, 0, SYNC_FILE_RANGE_WRITE),
                };
            }
            while (r < 0 && Marshal.GetLastPInvokeError() == EINTR);

            if (r < 0)
                engine.Complete(UserData, StatusFromErrno(Marshal.GetLastPInvokeError()), 0);
            else
                engine.Complete(UserData, 0, Kind is Kind.FSync or Kind.FDataSync or Kind.SyncRange ? 0 : (int)r);
        }

        private nint WriteOne()
        {
            IoVec vector = new() { iov_base = Address, iov_len = (nuint)Length };
            return pwritev2(Fd, &vector, 1, Offset, DSync ? (int)RWF_DSYNC : 0);
        }
    }

    /// <summary>
    /// Worker threads shared by every fallback ring of the process. A thread is added whenever work is queued and
    /// none is idle, up to <see cref="MaxThreads"/>: blocking calls in flight at once = threads.
    /// </summary>
    private static class Workers
    {
        private static readonly ConcurrentQueue<Work> s_queue = new();
        private static readonly int* s_available = Allocate(); // futex word: queued items not claimed yet
        private static int s_waiters;
        private static int s_threads;
        private static readonly int MaxThreads = Math.Clamp(Environment.ProcessorCount * 8, 32, 512);

        private static int* Allocate()
        {
            int* word = (int*)NativeMemory.AlignedAlloc(64, 64);
            *word = 0;
            return word;
        }

        public static void Enqueue(Work work)
        {
            s_queue.Enqueue(work);
            Interlocked.Increment(ref *s_available);
            if (Volatile.Read(ref s_waiters) > 0)
                FutexWake(s_available, 1);
            else if (Volatile.Read(ref s_threads) < MaxThreads)
                Start();
        }

        private static void Start()
        {
            if (Interlocked.Increment(ref s_threads) > MaxThreads)
            {
                Interlocked.Decrement(ref s_threads);
                return;
            }

            new Thread(Loop, 256 * 1024) { IsBackground = true, Name = "DiskRing worker" }.Start();
        }

        private static void Loop()
        {
            while (true)
            {
                int available = Volatile.Read(ref *s_available);
                if (available > 0)
                {
                    if (Interlocked.CompareExchange(ref *s_available, available - 1, available) != available)
                        continue;
                    Work? work;
                    SpinWait spin = default;
                    while (!s_queue.TryDequeue(out work))
                        spin.SpinOnce(); // claimed: it was enqueued before the count went up
                    work.Run();
                    continue;
                }

                Interlocked.Increment(ref s_waiters);
                if (Volatile.Read(ref *s_available) == 0)
                    FutexWait(s_available, 0);
                Interlocked.Decrement(ref s_waiters);
            }
        }
    }
}
