using System.Diagnostics;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings;

/// <summary>
/// The thread pool's high-priority queue, where .NET itself runs the continuations of its I/O completions:
/// work queued there overtakes ordinary work items, so I/O keeps flowing when the pool is saturated or
/// starved. The entry point is internal to the runtime: without it, the ordinary queue is used.
/// </summary>
internal static class ThreadPoolHighPriority
{
    private static readonly Action<IThreadPoolWorkItem>? s_queue = Find();

    public static bool IsAvailable => s_queue is not null;

    public static void Queue(IThreadPoolWorkItem item)
    {
        if (s_queue is { } queue)
            queue(item);
        else
            ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false);
    }

    private static Action<IThreadPoolWorkItem>? Find()
    {
        try
        {
            return typeof(ThreadPool)
                .GetMethod("UnsafeQueueHighPriorityWorkItemInternal", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static, [typeof(IThreadPoolWorkItem)])
                ?.CreateDelegate<Action<IThreadPoolWorkItem>>();
        }
        catch (Exception)
        {
            return null;
        }
    }
}

/// <summary>
/// Where the continuations that must run on the thread pool go: its high-priority queue, as long as the pool starts
/// them. When a ring finds that it does not any more (every worker blocked by the application: starvation), they are
/// kept here instead, and a drainer, a thread of the library, runs them until the pool is fine again.
/// </summary>
/// <remarks>
/// <para>Why: a starved pool gets a new thread now and then (about one per second). That thread runs the queued
/// continuations, then takes one of the blocking items that starve the pool, for good, the first time its queue of
/// continuations is empty, which happens between any two I/O completions: each new thread serves one round of
/// continuations (measured: 63 reads per second for 64 callers). The awaiters of scans, streams, logs and writers
/// consumed from thread-pool code always resume through the pool, and so does every awaiter when the pool is asked
/// to run them all: without a drainer they stop with the pool. The default mode already keeps the continuations of
/// single operations on its rings when the pool stalls; a drainer does the same without holding a ring.</para>
/// <para>A continuation handed over belongs to whoever takes it first (RingCompletionCore.RunQueued). So a drainer
/// starts by taking what the rings of every pool handed over lately and the thread pool never started (each ring
/// remembers its last ones), and the pool items left behind find nothing when a worker gets to them at last.</para>
/// <para>A drainer with nothing to run sleeps in the kernel, and whoever keeps a continuation wakes it. One that sleeps is
/// enough: another that finds nothing to run ends. One more comes only when none sleeps and none has got on for 10 ms (they are
/// blocked, or run code that computes for long), or when one was busy for 60 % of 10 ms, as the rings count it, with batches
/// of more than 25 µs, for which the next one waits: one drainer alone ran 1.2 million continuations a second of 256 flows, several three times as many. The last one ends after a second without a continuation, or when two probes in a
/// row, items queued to the pool 20 ms apart, were each started within 1 ms: the pool is fine again. One is not enough: a starved pool makes a thread now
/// and then, which may come by just then. A probe that is answered wakes the drainer that sleeps. While the
/// last probe waits for a worker, the pool is still starved: the next continuation handed over starts a drainer at once.
/// Lock-free: a stack any thread pushes onto, taken whole by a drainer; process-wide, like the thread pool.</para>
/// <para>Until 29 December they polled, for 2 ms without a continuation, then ended. A read every 5 ms next to a starved
/// pool took 44 % of a processor and a thread each, and each continuation waited 100 ms once a drainer was blocked: what ran was
/// counted, and not what was free to run.</para>
/// <para>A drainer runs callers' code, which may block it, for good if what it waits for is behind it. So what a drainer
/// took and has not run yet stays where the next one takes it, and when every drainer is blocked (or none can start: the
/// process is at its limit of threads) what is kept goes back to the thread pool, where the continuations that follow go
/// too until a drainer comes back: the library is then no worse than a starved pool, and recovers with it.</para>
/// </remarks>
internal static unsafe class PoolContinuations
{
    // Two at least: with one, on one processor, a drainer blocked by a caller's code left every continuation to the starved pool
    private static readonly int s_maxDrainers = Math.Max(2, Environment.ProcessorCount);
    private static readonly bool s_severalProcessors = Environment.ProcessorCount > 1; // on one, a second busy drainer would only share it
    private static readonly long s_lingerTicks = Stopwatch.Frequency;        // asleep for a second without a continuation: the I/O is idle
    private static readonly long s_lateTicks = Stopwatch.Frequency / 100;    // no drainer got on for 10 ms: blocked, or as good as
    private static readonly long s_slowTicks = Stopwatch.Frequency / 40_000; // a batch that takes more than 25 µs keeps the next one waiting for as long
    private static readonly long s_probeTicks = Stopwatch.Frequency / 50;    // after a probe that was answered, the next one leaves 20 ms later
    private static readonly long s_promptTicks = Stopwatch.Frequency / 1000; // a probe started within 1 ms: a worker was free
    private const int PromptProbes = 2;                                      // in a row: the pool is fine
    private static readonly Probe s_probe = new();

    // The bottom of the stack. A carrier whose link is null is not in the stack; in it, its link is the carrier
    // below, or this one. That is what keeps a carrier from being pushed twice (see Keep).
    private static readonly IPoolCarrier s_bottom = new Bottom();

    private static IPoolCarrier? s_head;                 // kept continuations: pushed by any thread, taken whole by a drainer
    private static readonly IPoolCarrier?[] s_rests = new IPoolCarrier?[s_maxDrainers]; // what each drainer took and has not run yet
    private static readonly int[] s_places = new int[s_maxDrainers]; // 1: taken by a drainer (its place in s_rests)
    private static int s_stuck;                          // 1: no drainer serves, the thread pool gets everything
    private static int s_drainers;                       // drainers running: above 0, continuations are kept here
    private static long s_probeSent;                     // when the probe was queued (0: none is out)
    private static int s_prompt;                         // the last probes in a row that a worker started at once
    private static long s_nextProbe;                     // not before
    private static long s_progress;                      // when a drainer last took a continuation (Asleep: one sleeps, or is being woken)
    private static int s_takeBack;                       // 1: a ring saw what it handed to the pool wait: the drainer that wakes takes it back

    // Who sleeps: 1 + its place, or 0. Native: the word of a futex, whose address never moves; never freed (process-wide).
    // Whoever puts it back to 0 has the right, and the duty, to wake that one.
    private static readonly int* s_sleeper = (int*)NativeMemory.AllocZeroed(sizeof(int));
    private static readonly nint[] s_events = new nint[s_maxDrainers]; // Windows: what each place sleeps on
    private const long Asleep = long.MaxValue;
    private const double Busy = 0.6; // as Tuning.GrowBusy for the rings

    /// <summary>Continuations taken by drainers so far, drainers started, and times one went to sleep (diagnostics, tests).</summary>
    internal static long Drained, Captures, Sleeps;

    /// <summary>Drainers there are, asleep and blocked ones included (tests).</summary>
    internal static int Drainers => Volatile.Read(ref s_drainers);

    /// <summary>Whether continuations are kept for a drainer right now.</summary>
    internal static bool IsCaptive => Volatile.Read(ref s_drainers) > 0;

    public static void Queue(IPoolCarrier carrier)
    {
        if ((Volatile.Read(ref s_drainers) == 0 && !StillStarved) || Volatile.Read(ref s_stuck) != 0)
        {
            ThreadPoolHighPriority.Queue(carrier);
            return;
        }

        Keep(carrier);
        if (Volatile.Read(ref s_stuck) != 0)
        {
            GiveBackToPool(); // said since: the thread that said it may have looked before this one was kept
            return;
        }

        // Against the last drainer leaving: it lowers the count (a full fence) before it takes what is left, and Keep
        // is a full fence before the count is read: one of the two sees the other. Seen gone, a drainer starts again
        // if the pool is still starved (one that started meanwhile takes it too); otherwise the pool gets it too
        // (whoever comes first runs it).
        if (Volatile.Read(ref s_drainers) == 0)
        {
            if (StillStarved)
                Capture(another: false);
            else
                ThreadPoolHighPriority.Queue(carrier);
        }
        else if (!Wake() && Stopwatch.GetTimestamp() - Volatile.Read(ref s_progress) > s_lateTicks)
        {
            Capture(another: true, stalled: true); // every drainer is held by what it runs
        }
    }

    /// <summary>
    /// Wakes the drainer that sleeps, if there is one. Against a lost wake-up: whoever keeps a continuation (a full fence) then
    /// reads who sleeps; the drainer says that it sleeps (a full fence) then looks at what is kept. One of the two sees the other.
    /// </summary>
    private static bool Wake()
    {
        int sleeper = Volatile.Read(ref *s_sleeper);
        while (sleeper != 0)
        {
            int seen = Interlocked.CompareExchange(ref *s_sleeper, 0, sleeper);
            if (seen == sleeper)
            {
                RaceWindow.At(RaceWindow.DrainerWake);
                if (OperatingSystem.IsWindows())
                    SetEvent(sleeper);
                else
                    Posix.FutexWake((nint)s_sleeper, int.MaxValue); // another may sleep there by now: it looks, and sleeps again
                return true;
            }

            sleeper = seen;
        }

        return false;
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)] // the import is bound as its caller is compiled
    private static void SetEvent(int sleeper) => Native.SetEvent(s_events[sleeper - 1]);

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static void AwaitEvent(int place, long nanoseconds)
    {
        // Signaled by a wake-up that came as it woke by itself: it looks once for nothing
        _ = Native.WaitForSingleObject(s_events[place], (uint)(nanoseconds / 1_000_000) + 1);
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static void CreateEvent(int place) => s_events[place] = Native.CreateEventW(0, 0, 0, 0); // kept with the place

    /// <summary>A drainer with nothing to run: sleeps until it is woken, or for that long. False when another one sleeps already: one is enough.</summary>
    private static bool Sleep(int place, long ticks)
    {
        int self = place + 1;
        if (OperatingSystem.IsWindows() && s_events[place] == 0)
            CreateEvent(place); // before it says that it sleeps: whoever wakes it signals this
        Volatile.Write(ref s_progress, Asleep);
        if (Interlocked.CompareExchange(ref *s_sleeper, self, 0) != 0)
            return false;
        RaceWindow.At(RaceWindow.DrainerSleeping);
        if (Volatile.Read(ref s_head) is null && Volatile.Read(ref s_takeBack) == 0)
        {
            Interlocked.Increment(ref Sleeps);
            long nanoseconds = Math.Max(1, (long)(ticks * (1_000_000_000.0 / Stopwatch.Frequency)));
            if (OperatingSystem.IsWindows())
                AwaitEvent(place, nanoseconds);
            else
                Posix.FutexWait((nint)s_sleeper, self, nanoseconds);
        }

        // Woken, or not: it no longer sleeps. Never the mark of another one, which may sleep there by now
        Interlocked.CompareExchange(ref *s_sleeper, 0, self);
        Volatile.Write(ref s_progress, Stopwatch.GetTimestamp());
        return true;
    }

    /// <summary>
    /// The last drainer left for want of continuations, and the pool has not started the probe it sent: the pool is
    /// still starved. A ring would take 100 ms to find out again, for each continuation of a flow sparser than a
    /// drainer lingers (a device that answers in 5 ms paid 100 ms per operation): the next one starts a drainer at once.
    /// </summary>
    internal static bool StillStarved => Volatile.Read(ref s_probeSent) != 0;

    /// <summary>
    /// Pushes a carrier, unless it is in the stack already. That happens: a carrier kept here may be served by a pool
    /// item left from an earlier hand-over, complete its next operation and be handed over again before a drainer
    /// took the stack. The drainer that reaches it runs whatever it carries then (the hand-over published its
    /// continuation before it came here, and the drainer takes the carrier out before it looks).
    /// </summary>
    private static void Keep(IPoolCarrier carrier)
    {
        if (Interlocked.CompareExchange(ref carrier.NextCaptive, s_bottom, null) is not null)
            return;
        IPoolCarrier? head = Volatile.Read(ref s_head);
        while (true)
        {
            Volatile.Write(ref carrier.NextCaptive, head ?? s_bottom);
            IPoolCarrier? seen = Interlocked.CompareExchange(ref s_head, carrier, head);
            if (ReferenceEquals(seen, head))
                return;
            head = seen;
        }
    }

    /// <summary>
    /// The thread pool does not start what the rings hand over (a ring found it, or a continuation came while it still
    /// does not): a drainer, if there is none (<paramref name="another"/>: one more, if there is room; they do not keep up).
    /// The one that sleeps, if there is one, rather than a new one.
    /// </summary>
    /// <param name="another">One more, beside those that run.</param>
    /// <param name="stalled">Nothing of what was handed over has started for a while.</param>
    public static void Capture(bool another, bool stalled = false)
    {
        if (another)
        {
            if (stalled)
                Interlocked.Exchange(ref s_takeBack, 1); // before it is woken; one that starts looks by itself
            if (Wake())
                return;
        }

        int drainers = Volatile.Read(ref s_drainers);
        if (stalled && drainers >= s_maxDrainers)
        {
            Stuck(); // every drainer is there, and what is kept still waits: they are blocked by what they run
            return;
        }

        while (drainers < (another ? s_maxDrainers : 1))
        {
            int seen = Interlocked.CompareExchange(ref s_drainers, drainers + 1, drainers);
            if (seen == drainers)
            {
                if (drainers == 0) // a new episode: no verdict from an older one, and the first probe leaves at once
                {
                    Volatile.Write(ref s_prompt, 0);
                    Volatile.Write(ref s_nextProbe, 0);
                }

                Interlocked.Increment(ref Captures);
                Volatile.Write(ref s_progress, Stopwatch.GetTimestamp()); // it gets on from here
                // The default stack and no ExecutionContext: it runs callers' continuations, as a thread-pool worker does
                try
                {
                    RaceWindow.At(RaceWindow.DrainerStarting);
                    new Thread(Drain) { IsBackground = true, Name = ThreadName }.UnsafeStart();
                }
                catch (Exception)
                {
                    // No thread: the process is at its limit (the pids limit of a container), which is also how a pool
                    // starves. Thrown here, on a ring's thread, it ended the process.
                    Interlocked.Decrement(ref s_drainers);
                    Stuck();
                }

                return;
            }

            drainers = seen;
        }
    }

    /// <summary>No drainer serves what is kept: the thread pool gets it, and what follows, until a drainer has run something.</summary>
    private static void Stuck()
    {
        Interlocked.Exchange(ref s_stuck, 1); // before what is kept is taken: a carrier kept meanwhile sees it (Queue)
        GiveBackToPool();
    }

    /// <summary>A drainer is here, not blocked: what follows is kept for it again.</summary>
    private static void Serves()
    {
        if (Volatile.Read(ref s_stuck) != 0)
            Volatile.Write(ref s_stuck, 0);
    }

    private static void GiveBackToPool()
    {
        GiveBack(Interlocked.Exchange(ref s_head, null)); // newest first: the pool's queue has no order to keep then
        for (int i = 0; i < s_rests.Length; i++)
            GiveBack(TakeRest(i));

        static void GiveBack(IPoolCarrier? first)
        {
            while (first is not null && !ReferenceEquals(first, s_bottom))
            {
                IPoolCarrier next = first.NextCaptive!;
                Interlocked.Exchange(ref first.NextCaptive, null);
                ThreadPoolHighPriority.Queue(first);
                first = next;
            }
        }
    }

    private static IPoolCarrier? TakeRest(int place) =>
        Volatile.Read(ref s_rests[place]) is null ? null : Interlocked.Exchange(ref s_rests[place], null);

    /// <summary>A drainer thread, for as long as the thread pool is starved and continuations come.</summary>
    private static void Drain()
    {
        int place = 0;
        while (Interlocked.CompareExchange(ref s_places[place], 1, 0) != 0)
            place = (place + 1) % s_places.Length; // one is free, or about to be: there are never more drainers than places
        var self = new OwnThread(null);
        TakeBack(self);

        long idle = 0; // since when it has nothing to run
        long window = Stopwatch.GetTimestamp(), slept = 0, longest = 0; // over 10 ms or more: since when, its sleep, its longest batch
        while (true)
        {
            Serves();
            if (Volatile.Read(ref s_takeBack) != 0 && Interlocked.Exchange(ref s_takeBack, 0) != 0)
                TakeBack(self);

            // Looked at before it is taken: an exchange on an empty stack would pull its line away from the rings that push onto it
            IPoolCarrier? batch = Volatile.Read(ref s_head) is null ? null : Interlocked.Exchange(ref s_head, null);
            bool ran = batch is not null;
            if (batch is not null)
                longest = Math.Max(longest, Run(batch, place, self));
            else
                ran = RunRests(place, self);

            long now = Stopwatch.GetTimestamp();
            if (PoolIsFine(now))
            {
                Leave(place, fine: true);
                return;
            }

            if (now - window > s_lateTicks)
            {
                if (s_severalProcessors && longest > s_slowTicks && slept < (now - window) * (1 - Busy))
                    Capture(another: true);
                (window, slept, longest) = (now, 0, 0);
            }

            if (ran)
            {
                idle = 0;
                continue;
            }

            if (idle == 0)
                idle = now;
            long left = s_lingerTicks - (now - idle);
            if (Volatile.Read(ref s_probeSent) == 0)
                left = Math.Min(left, Math.Max(1, Volatile.Read(ref s_nextProbe) - now)); // the pool answered: asked again then
            if (now - idle >= s_lingerTicks || !Sleep(place, left))
            {
                Leave(place, fine: false);
                return;
            }

            slept += Stopwatch.GetTimestamp() - now;
        }
    }

    /// <summary>
    /// What the rings handed to the thread pool before one of them saw that it had stopped (the rings of every pool: the thread
    /// pool is the process's): it would wait there for the next thread the pool creates.
    /// </summary>
    private static void TakeBack(OwnThread self)
    {
        foreach (RingPool pool in RingMetrics.LivePools)
        {
            foreach (RingThread ring in pool.AllRings)
            {
                foreach (IPoolCarrier? carrier in ring.RecentlyHandedOver)
                {
                    if (carrier is null)
                        continue;
                    carrier.Execute(); // runs it only if it still waits
                    self.AfterCode();
                }
            }
        }
    }

    /// <summary>What the other drainers took and have not run: they may be blocked. False when there was none.</summary>
    private static bool RunRests(int place, OwnThread self)
    {
        bool ran = false;
        for (int i = 0; i < s_rests.Length; i++)
        {
            if (TakeRest(i) is { } rest)
            {
                RunInOrder(rest, place, self);
                ran = true;
            }
        }

        return ran;
    }

    /// <summary>A drainer ends: the pool is fine again, or there is nothing to run.</summary>
    private static void Leave(int place, bool fine)
    {
        if (!fine && Volatile.Read(ref s_probeSent) == 0)
            SendProbe(Stopwatch.GetTimestamp()); // whether the pool is still starved, for the next continuation
        Volatile.Write(ref s_places[place], 0); // before the count: a drainer counted finds a place
        if (!fine && Volatile.Read(ref *s_sleeper) == 0)
            Volatile.Write(ref s_progress, 0); // the others are blocked, or busy: the next continuation does not wait to find out
        int left = Interlocked.Decrement(ref s_drainers);
        if (left > 0)
        {
            // The others may be blocked by what they run: kept for them, each continuation waited for a ring to find it (100 ms).
            // One that sleeps leaves in turn; one that is not blocked takes over again at its next round, and leaves in turn.
            if (fine && !Wake())
                Stuck();
            else if (!fine && Volatile.Read(ref s_head) is not null)
                Capture(another: true); // kept as this one left, for a drainer that seemed to get on: one of the two sees the other
        }
        else if (Volatile.Read(ref s_head) is not null)
        {
            // Pushed before the count reached 0: nobody else would take them out of the stack. Not run here: this
            // thread is no longer counted, and could be blocked by one with the others behind it.
            if (StillStarved)
                Capture(another: false);
            else
                GiveBackToPool();
        }
    }

    private const string ThreadName = "Evariops.IO continuations";

    /// <summary>Runs a batch, taken newest first, in the order it was handed over. How long it took; 0 if it was one continuation, that kept none waiting.</summary>
    private static long Run(IPoolCarrier newest, int place, OwnThread self)
    {
        // Reversed in place. Every link stays non-null meanwhile: these carriers are still "in the stack" for Keep.
        IPoolCarrier first = s_bottom;
        int count = 0;
        for (IPoolCarrier carrier = newest; !ReferenceEquals(carrier, s_bottom); count++)
        {
            IPoolCarrier next = carrier.NextCaptive!;
            carrier.NextCaptive = first;
            first = carrier;
            carrier = next;
        }

        Interlocked.Add(ref Drained, count);
        long since = Stopwatch.GetTimestamp();
        RunInOrder(first, place, self);
        return count > 1 ? Stopwatch.GetTimestamp() - since : 0;
    }

    /// <summary>Runs them one by one, those that follow left in the drainer's place meanwhile: another drainer takes them if this one is blocked.</summary>
    private static void RunInOrder(IPoolCarrier first, int place, OwnThread self)
    {
        while (!ReferenceEquals(first, s_bottom))
        {
            IPoolCarrier next = first.NextCaptive!;
            if (!ReferenceEquals(next, s_bottom))
                Interlocked.Exchange(ref s_rests[place], next);
            // Out of the stack (a full fence), then looked at: a hand-over from now on pushes it again. With a plain write,
            // still in this processor's store buffer when the carrier was looked at, a hand-over could see it linked and
            // leave it here, and this thread see it empty: nobody ran the continuation.
            Interlocked.Exchange(ref first.NextCaptive, null);
            Volatile.Write(ref s_progress, Stopwatch.GetTimestamp());
            first.Execute();
            self.AfterCode();
            Serves();
            if (ReferenceEquals(next, s_bottom) || TakeRest(place) is not { } rest)
                return;
            first = rest;
        }
    }

    private sealed class Bottom : IPoolCarrier
    {
        private IPoolCarrier? _next;

        public ref IPoolCarrier? NextCaptive => ref _next;

        public void Execute()
        {
        }
    }

    /// <summary>
    /// The verdict of the last probes, and a new probe when it is time. A probe is a work item queued like a
    /// continuation: started at once, a worker was free; still waiting, or started late, there was none. The pool is fine
    /// after two in a row that started at once: a drainer started for nothing leaves after 20 ms. After one alone, it left
    /// on the answer of a thread that the starved pool had just made, and that blocked right after. Looked at on every round
    /// of a drainer: two reads.
    /// </summary>
    private static bool PoolIsFine(long now)
    {
        if (Volatile.Read(ref s_probeSent) != 0)
            return false; // the last probe still waits for a worker
        if (Volatile.Read(ref s_prompt) >= PromptProbes)
            return true;
        if (now < Volatile.Read(ref s_nextProbe))
            return false;
        SendProbe(now);
        return false;
    }

    private static void SendProbe(long now)
    {
        Volatile.Write(ref s_nextProbe, now + s_probeTicks);
        if (Interlocked.CompareExchange(ref s_probeSent, now, 0) == 0)
            ThreadPoolHighPriority.Queue(s_probe);
    }

    private sealed class Probe : IThreadPoolWorkItem
    {
        public void Execute()
        {
            long sent = Volatile.Read(ref s_probeSent);
            if (sent == 0)
                return;
            long now = Stopwatch.GetTimestamp();
            Volatile.Write(ref s_prompt, now - sent < s_promptTicks ? Volatile.Read(ref s_prompt) + 1 : 0); // one probe is out at a time
            // It may have run on a thread that the pool has just made, and that would run the next one at once before it takes one
            // of the items that starve the pool
            Volatile.Write(ref s_nextProbe, now + s_probeTicks);
            Interlocked.Exchange(ref s_probeSent, 0); // a full fence, before it looks for a drainer that sleeps
            Wake(); // the pool starts what it is given: the drainer looks how fast, and leaves
        }
    }
}
