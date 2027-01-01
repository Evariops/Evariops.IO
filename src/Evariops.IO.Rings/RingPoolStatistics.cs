namespace Evariops.IO.Rings;

/// <summary>A snapshot of <see cref="RingPool.GetStatistics"/>: what the meter publishes (<see cref="RingMetrics"/>), and more.</summary>
internal readonly struct RingPoolStatistics
{
    internal RingPoolStatistics(long operations, long direct, long inline, long handedOver, long overruns, long stalls, long submissions, long sleeps,
        long refused, int inFlight, int waiting, long kernelCalls, long wakeups, long waitTimeouts, int activeRings,
        long holds = 0, double heldMilliseconds = 0, long holdReports = 0, int heldRings = 0)
    {
        RingCodeHolds = holds;
        RingCodeHeldMilliseconds = heldMilliseconds;
        RingCodeHoldReports = holdReports;
        HeldCodeRings = heldRings;
        KernelCalls = kernelCalls;
        Wakeups = wakeups;
        WaitTimeouts = waitTimeouts;
        ActiveRings = activeRings;
        RefusedOperations = refused;
        InFlight = inFlight;
        Waiting = waiting;
        Operations = operations;
        DirectOperations = direct;
        InlineContinuations = inline;
        HandedOverContinuations = handedOver;
        InlineOverruns = overruns;
        ThreadPoolStalls = stalls;
        Submissions = submissions;
        Sleeps = sleeps;
    }

    /// <summary>Operations completed by the rings.</summary>
    public long Operations { get; }

    /// <summary>Operations among them that a ring ran through a synchronous call, because it had nothing else in flight and they came one after the other (a commit loop, dependent lookups).</summary>
    public long DirectOperations { get; }

    /// <summary>Continuations of callers without a ring context that a ring ran inline (no thread hop).</summary>
    public long InlineContinuations { get; }

    /// <summary>Continuations of ordinary code that a ring handed to the thread pool instead of running them: every one with <see cref="ResumeMode.ThreadPool"/>, the long or blocking ones with <see cref="ResumeMode.Ring"/>.</summary>
    public long HandedOverContinuations { get; }

    /// <summary>Inline continuations that held a ring for more than 400 µs: CPU-heavy or blocking code. Each one suspends inlining on its ring for 100 times its duration.</summary>
    public long InlineOverruns { get; }

    /// <summary>Times a ring found that the thread pool was not starting the continuations handed to it (starvation), and kept its continuations.</summary>
    public long ThreadPoolStalls { get; }

    /// <summary>Kernel submissions (one syscall each, for any number of operations).</summary>
    public long Submissions { get; }

    /// <summary>Times a ring thread went to sleep because it had nothing to do.</summary>
    public long Sleeps { get; }

    /// <summary>Operations refused by <see cref="RingPoolOptions.QueueLimit"/>.</summary>
    public long RefusedOperations { get; }

    /// <summary>Operations in the kernel right now (a gauge, not a counter).</summary>
    public int InFlight { get; }

    /// <summary>Operations waiting for a ring right now: the load beyond what the rings keep in the kernel (a gauge).</summary>
    public int Waiting { get; }

    /// <summary>System calls the rings made to submit operations or wait for them (fewer per operation: more batching).</summary>
    public long KernelCalls { get; }

    /// <summary>Wake-ups sent to sleeping rings by other threads (one system call each).</summary>
    public long Wakeups { get; }

    /// <summary>
    /// Sleeps of a ring that lasted their whole second, and after which there was something to do: a wake-up was lost (Linux 7.2 and 7.3 before their fixes).
    /// Should stay at zero, but for one in twenty thousand: what the system completes just as the second ends counts too.
    /// </summary>
    public long WaitTimeouts { get; }

    /// <summary>Rings that callers outside the pool are routed to right now: fewer than the pool's rings under light load (a gauge).</summary>
    public int ActiveRings { get; }

    /// <summary>Pieces of code that lives on a ring that held their ring for more than 400 µs (they blocked or computed): the ring's other code waited.</summary>
    public long RingCodeHolds { get; }

    /// <summary>The time those pieces held their rings.</summary>
    public double RingCodeHeldMilliseconds { get; }

    /// <summary>Holds of more than 25 ms reported (the event RingCodeHeld of the event source Evariops-IO-Rings), while they lasted or when they ended.</summary>
    public long RingCodeHoldReports { get; }

    /// <summary>Code rings that their code holds right now, for more than 400 µs (a gauge).</summary>
    public int HeldCodeRings { get; }
}
