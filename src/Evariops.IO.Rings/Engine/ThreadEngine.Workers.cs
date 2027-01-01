using System.Diagnostics;
using System.Runtime.InteropServices;
using static Evariops.IO.Rings.Interop.Posix;

namespace Evariops.IO.Rings;

// The work of the fallback engine and the worker threads that run it: a queue per ring (one producer, any number of
// consumers) and a process-wide set of threads that block in the system calls.
internal sealed partial class ThreadEngine
{
    private enum Kind : byte { Read, Write, ReadV, WriteV, Flush, FlushAll, Allocate, Truncate }

    private const int Queued = 0, Running = 1, Cancelled = 2;

    private sealed class Work(ThreadEngine engine)
    {
        public int State;                 // Queued, then Running (a worker took it) or Cancelled (the ring did): one CAS decides
        public Kind Kind;
        public int Fd;
        public long Offset;
        public long End;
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
                    Kind.Read => Read(Fd, Address, (nuint)Length, Offset),
                    Kind.Write => Write(Fd, Address, (nuint)Length, Offset, DSync),
                    Kind.ReadV => ReadVectors(Fd, Address, Length, Offset),
                    Kind.WriteV => WriteVectors(Fd, Address, Length, Offset, DSync),
                    Kind.Allocate => Interop.Linux.fallocate(Fd, 0, Offset, End - Offset), // never on macOS, as the next one
                    Kind.Truncate => Interop.Linux.ftruncate(Fd, Offset),
                    _ => Flush(Fd, everything: Kind == Kind.FlushAll),
                };
            }
            while (r < 0 && Marshal.GetLastPInvokeError() == EINTR);

            if (r < 0)
                engine.Complete(this, StatusFromErrno(Marshal.GetLastPInvokeError()), 0);
            else
                engine.Complete(this, 0, Kind >= Kind.Flush ? 0 : (int)r);
        }

        /// <summary>The ring cancelled it before a worker took it: it completes, cancelled, without its system call.</summary>
        public void Leave() => engine.Complete(this, StatusFromErrno(ECANCELED), 0);
    }

    /// <summary>
    /// The work a ring submitted, in order: one producer (the ring thread), any number of consumers (the workers), in a
    /// ring buffer that holds every work item of the ring at once, so the producer never waits for room. An item is in it
    /// at most once: its id goes to another operation only once it has completed, and a cancelled item completes only
    /// when a worker takes it. A consumer reads the head, then takes it by CAS; the producer only fills a slot that every
    /// consumer has moved past.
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
    /// it stopped last time. A worker idle for 20 s ends, as the thread pool's do: a peak leaves no threads behind.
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
        private static long s_idleTicks = 20 * Stopwatch.Frequency;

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

        private static Work? TakeAny(ref int cursor)
        {
            int count = Volatile.Read(ref s_queueCount);
            int start = cursor;
            for (int k = 0; k < count; k++)
            {
                int i = (int)((uint)(start + k) % (uint)count);
                if (Volatile.Read(ref s_queues[i])?.TryTake() is { } work)
                {
                    cursor = i + 1; // the next search starts after this queue: every ring gets its turn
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

        /// <summary>
        /// A ring's batch: one change of the counts and one wake-up for all of it. One per operation, the workers woken for
        /// the first ones fought the ring for the counts while it queued the others.
        /// </summary>
        public static void Enqueue(Submissions queue, List<Work> batch)
        {
            foreach (Work work in batch)
                queue.Publish(work);
            long state = Interlocked.Add(ref State, batch.Count); // more unclaimed items, once they are published: a claim always finds one
            if (Volatile.Read(ref s_waiters) > 0)
                FutexWake(s_state, batch.Count);

            // A worker between two items (its result just handed over) takes the next one itself. Counting only the
            // waiting workers, the ring started a thread for nothing (and allocated it) whenever its caller issued
            // operations one after the other: each one found the worker on its way back.
            for (int missing = Unclaimed(state) - Free(state); missing > 0 && Volatile.Read(ref s_threads) < MaxThreads; missing--)
            {
                if (!Start())
                {
                    RunHere();
                    return;
                }
            }
        }

        /// <summary>Worker thread: its item is done (before the result is handed over: the ring may queue the next one at once).</summary>
        public static void Released() => Interlocked.Add(ref State, OneFree);

        public static int Threads => Volatile.Read(ref s_threads);

        private static long s_nextStart; // no thread could be created: not tried again before

        /// <summary>Adds a worker. False when none can be created and none is there: the caller runs what is queued.</summary>
        private static bool Start()
        {
            long next = Volatile.Read(ref s_nextStart);
            if (next != 0 && Stopwatch.GetTimestamp() < next)
                return Volatile.Read(ref s_threads) > 0; // an exception per operation costs more than the operation
            if (Interlocked.Increment(ref s_threads) > MaxThreads)
            {
                Interlocked.Decrement(ref s_threads);
                return true;
            }

            Interlocked.Add(ref State, OneFree); // free from now on: the items queued next count on it
            try
            {
                RaceWindow.At(RaceWindow.WorkerStarting);
                new Thread(Loop, 256 * 1024) { IsBackground = true, Name = "Evariops.IO worker" }.UnsafeStart(); // system calls only: a small stack
                if (next != 0)
                    Volatile.Write(ref s_nextStart, 0);
                return true;
            }
            catch (Exception)
            {
                // No thread (the process is at its limit of threads or of memory: the pids limit of a container). Counted
                // as free, it would take the items queued next, and once the workers there are had ended, nothing would
                // start one again. They take the item when they are free, and an item queued a second later tries again;
                // with no worker at all, the ring runs the items itself (RunHere): thrown on its thread, the failure ended
                // the process for want of a thread.
                Volatile.Write(ref s_nextStart, Stopwatch.GetTimestamp() + Stopwatch.Frequency);
                Interlocked.Add(ref State, -OneFree);
                return Interlocked.Decrement(ref s_threads) > 0;
            }
        }

        /// <summary>Ring thread, no worker in the process: runs what is queued, one call after the other. Slow, and nothing is lost.</summary>
        private static void RunHere()
        {
            Interlocked.Add(ref State, OneFree); // counted as a worker for as long as it claims as one
            int cursor = 0;
            while (true)
            {
                while (TryRunOne(ref cursor))
                {
                }

                // As a worker retires: not while an item waits. The ring that queued it saw a free worker, this one, and
                // counts on it: left there, its operation never completed.
                long state = Volatile.Read(ref State);
                RaceWindow.At(RaceWindow.RingLeavingWorkers);
                if (Unclaimed(state) == 0 && Interlocked.CompareExchange(ref State, state - OneFree, state) == state)
                    return;
            }
        }

        /// <summary>Claims an item, if there is one, and runs it. <paramref name="cursor"/>: the queue to look at first, which this thread keeps from one to the next.</summary>
        private static bool TryRunOne(ref int cursor)
        {
            while (true)
            {
                long state = Volatile.Read(ref State);
                if (Unclaimed(state) <= 0)
                    return false;
                // One item fewer, one free thread fewer, in one exchange
                if (Interlocked.CompareExchange(ref State, state - 1 - OneFree, state) != state)
                    continue;

                // Claimed: the count goes up once an item is published, and every taker holds a claim, so one is
                // there for us. Should the search still miss it, give the claim back and start over.
                RaceWindow.At(RaceWindow.WorkerTaking);
                if (TakeAny(ref cursor) is not { } work)
                {
                    Interlocked.Add(ref State, 1 + OneFree);
                    continue;
                }

                // Free again once it is handed over (Released). A work the ring cancelled before a worker took it is left:
                // it completes, cancelled
                if (Interlocked.CompareExchange(ref work.State, Running, Queued) != Queued)
                    work.Leave();
                else
                    work.Run();
                return true;
            }
        }

        public static TimeSpan IdleTimeout
        {
            get => Stopwatch.GetElapsedTime(0, Volatile.Read(ref s_idleTicks));
            set
            {
                Volatile.Write(ref s_idleTicks, (long)(value.TotalSeconds * Stopwatch.Frequency));
                FutexWake(s_state, int.MaxValue); // the workers that wait look again
            }
        }

        private static void Loop()
        {
            int cursor = 0;
            long idleSince = 0; // since when it found nothing to claim (0: it just ran something)
            while (true)
            {
                if (TryRunOne(ref cursor))
                {
                    idleSince = 0;
                    continue;
                }

                long now = Stopwatch.GetTimestamp();
                if (idleSince == 0)
                    idleSince = now;
                long left = idleSince + Volatile.Read(ref s_idleTicks) - now;
                if (left <= 0)
                {
                    if (TryRetire())
                        return;
                    continue; // an item came, or another worker changed the counts meanwhile
                }

                Interlocked.Increment(ref s_waiters);
                if (Unclaimed(Volatile.Read(ref State)) == 0)
                    FutexWait(s_state, 0, (long)(left * (1_000_000_000.0 / Stopwatch.Frequency)));
                Interlocked.Decrement(ref s_waiters);
            }
        }

        /// <summary>
        /// Idle for too long: the thread ends, no longer counted as free, unless an item came meanwhile (the thread
        /// that queued it may have counted on this one). After that, the next item queued starts a thread if it needs one.
        /// </summary>
        private static bool TryRetire()
        {
            long state = Volatile.Read(ref State);
            if (Unclaimed(state) != 0)
                return false;
            // Out of the threads first: a ring that finds no free worker, and no thread to be had, runs its items itself
            // unless a thread is there to take them. Counted a moment longer than it claims, this one was taken for that.
            Interlocked.Decrement(ref s_threads);
            if (Interlocked.CompareExchange(ref State, state - OneFree, state) == state)
                return true;
            Interlocked.Increment(ref s_threads);
            return false;
        }
    }
}
