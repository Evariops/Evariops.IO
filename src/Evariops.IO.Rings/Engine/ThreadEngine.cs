using System.Numerics;
using static Evariops.IO.Rings.Interop.Posix;

namespace Evariops.IO.Rings;

/// <summary>
/// Linux without io_uring (RHEL and container defaults, an old kernel, RLIMIT_MEMLOCK, EVARIOPS_IO_RINGS_DISABLEIOURING=1), and
/// macOS, whose kernel has no I/O ring: the same ring interface over blocking system calls (pread, pwritev2, fdatasync...:
/// <see cref="Interop.Posix"/>) run by a set of worker threads shared by every ring. Everything above the engine (adaptive resumption, admission, scans, writers) is unchanged;
/// only the kernel path differs, so throughput is bounded by the workers as it is for .NET's own file I/O.
/// </summary>
internal sealed partial class ThreadEngine : RingEngine
{
    private readonly Work[] _work;                      // indexed by user data (in-flight id)
    private readonly List<Work> _built = [];
    private readonly Submissions _submissions;          // submitted work, taken by the workers
    private Work? _doneHead;                            // finished work: a stack that workers push onto, the ring takes whole
    private Work? _done;                                // ring thread: what is left of the stack taken last
    private readonly Queue<RingCompletion> _cancels = new(); // ring thread: completions of cancellations
    private readonly nint _signal;                      // futex word: 1 when completions or a wake-up are pending (native: its address never moves)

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
        try
        {
            Workers.Register(_submissions);
        }
        catch
        {
            RawMemory.AlignedFree(_signal);
            FreeSlab();
            throw;
        }
    }

    /// <summary>The futex word, for atomic operations (valid until the last reference is released: see <see cref="RingEngine.ReleaseWake"/>).</summary>
    private unsafe ref int SignalWord => ref *(int*)_signal;

    public override string Description => Describe(_reason);

    /// <summary>What <see cref="RingPool.Backend"/> says of rings on worker threads.</summary>
    internal static string Describe(string reason) =>
        OperatingSystem.IsMacOS() ? $"threads ({reason})" : $"threads (io_uring unavailable: {reason})";

    /// <summary>Worker threads of this process, started and not ended (tests).</summary>
    internal static int WorkerThreads => Workers.Threads;

    /// <summary>How long a worker waits for work before it ends (tests; the workers that wait look again at once).</summary>
    internal static TimeSpan WorkerIdleTimeout
    {
        get => Workers.IdleTimeout;
        set => Workers.IdleTimeout = value;
    }

    /// <summary>No: submitting hands the work to the workers and costs no system call; the sleep only waits.</summary>
    public override bool SleepSubmits => false;

    // ---- Building -------------------------------------------------------------------------------

    /// <summary>Scatter/gather: <see cref="IoOp.Segments"/> iovecs.</summary>
    protected override int Build(IoOp op, nint file, nuint userData)
    {
        if (userData >= (nuint)_work.Length)
            return StatusFromErrno(EINVAL);
        Work w = _work[userData];
        w.State = Queued;
        (w.Kind, w.Address, w.Length) = op.Kind switch
        {
            OpKind.Read => (Kind.Read, MemoryOf(op), op.Length),
            OpKind.Write => (Kind.Write, MemoryOf(op), op.Length),
            OpKind.ReadScatter => (Kind.ReadV, op.Address, op.Segments),
            OpKind.WriteGather => (Kind.WriteV, op.Address, op.Segments),
            _ => ((FlushMode)op.FlushMode == FlushMode.Full ? Kind.FlushAll : Kind.Flush, 0, 0),
        };
        w.Fd = (int)file;
        w.Offset = op.Offset;
        w.DSync = op.WriteThrough && op.Kind is OpKind.Write or OpKind.WriteGather;
        w.UserData = userData;
        _built.Add(w);
        return 0;
    }

    /// <summary>
    /// The cancellation of io_uring, for blocking calls: an operation no worker has taken yet is cancelled, and one a
    /// worker runs cannot be stopped: it completes with its result. A cancelled operation not submitted yet completes at
    /// once; one in the queue completes when a worker reaches it, which leaves it without its system call. The
    /// cancellation itself completes at once. (It counts as built until the next <see cref="Submit"/>, which has nothing
    /// of it to hand over.)
    /// </summary>
    protected override int BuildCancel(nint file, nuint target, nuint userData)
    {
        if (target < (nuint)_work.Length)
        {
            Work work = _work[target];
            if (Interlocked.CompareExchange(ref work.State, Cancelled, Queued) == Queued)
            {
                // In the queue, it keeps its id until a worker takes it. Completed at once, it gave its id to the next
                // operation while it still held its place in the queue: cancelled faster than the workers took them (two
                // CPUs, busy), the queue overflowed, and the producer overwrote an operation no worker had taken, which
                // never completed (a test run hung on CI, 13 December).
                if (_built.Remove(work))
                    _cancels.Enqueue(new RingCompletion(target, StatusFromErrno(ECANCELED), 0));
                _cancels.Enqueue(new RingCompletion(userData, 0, 0));
                return 0;
            }
        }

        _cancels.Enqueue(new RingCompletion(userData, StatusFromErrno(EALREADY), 0));
        return 0;
    }

    // ---- Submitting and popping -----------------------------------------------------------------

    public override void Submit()
    {
        if (_built.Count == 0)
        {
            _unsubmitted = 0; // cancellations only
            return;
        }

        // Each operation is a system call of its own, on a worker: one submission per operation
        SubmitCalls += _built.Count;
        SubmittedOps += _built.Count;
        Workers.Enqueue(_submissions, _built);
        _built.Clear();
        _unsubmitted = 0;
    }

    public override int TryPopMany(Span<RingCompletion> completions)
    {
        int n = 0;
        while (n < completions.Length && _cancels.TryDequeue(out RingCompletion cancel))
            completions[n++] = cancel;
        while (n < completions.Length)
        {
            Work? work = _done ?? Interlocked.Exchange(ref _doneHead, null);
            if (work is null)
                break;
            _done = work.NextDone;
            work.NextDone = null;
            completions[n++] = new RingCompletion(work.UserData, work.Status, work.Bytes);
        }

        _inFlight -= n;
        return n;
    }

    public override bool HasCompletions => _cancels.Count > 0 || _done is not null || Volatile.Read(ref _doneHead) is not null;

    // ---- Sleeping -------------------------------------------------------------------------------

    public override void Sleep(long nanoseconds, bool safety) => WaitSignal(nanoseconds, expected: !safety);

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

    protected override void SendWake() => Signal();

    protected override void FreeWake() => RawMemory.AlignedFree(_signal); // nobody signals any more

    /// <summary>Worker thread: an operation finished (a lock-free push, then the futex).</summary>
    private void Complete(Work work, int status, int bytes)
    {
        Workers.Released(); // first: the ring, woken below, may queue its next operation before this thread is back
        work.Status = status;
        work.Bytes = bytes;
        bool referenced = TryReferenceWake(); // always, in practice: the engine waits for its work before it closes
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
            ReleaseWake();
        }
    }

    // ---- Lifetime -------------------------------------------------------------------------------

    public override void Dispose()
    {
        if (Interlocked.Exchange(ref _closing, 1) != 0)
            return;
        Submit();
        Span<RingCompletion> discarded = stackalloc RingCompletion[16];
        while (_inFlight > 0)
        {
            WaitSignal(1_000_000_000); // waits for the kernel calls in flight, not for a lock
            while (TryPopMany(discarded) > 0)
            {
            }
        }

        Workers.Unregister(_submissions); // nothing of ours is queued any more
        SlabReleasable = true;
        ReleaseWake(); // the engine's reference: the word goes when the last thread signaling lets it go
    }

    // ---- Work and workers -----------------------------------------------------------------------
}
