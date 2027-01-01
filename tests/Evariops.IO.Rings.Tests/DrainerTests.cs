using System.Diagnostics;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// The drainers (PoolContinuations): threads of the library that run the continuations a starved thread pool does not start.
/// As few of them as serve, asleep while nothing comes, gone once the pool is fine.
/// </summary>
[Collection("Alone")]
public sealed class DrainerTests
{
    /// <summary>What a completed operation hands over: runs once, for whoever takes it first.</summary>
    private sealed class Piece(Action run) : IPoolCarrier
    {
        private IPoolCarrier? _next;
        private int _taken;
        private readonly long _queued = Stopwatch.GetTimestamp();
        public readonly ManualResetEventSlim Over = new();
        public string? Thread;
        public TimeSpan Waited;

        public ref IPoolCarrier? NextCaptive => ref _next;

        public static Piece Queue(Action run)
        {
            var piece = new Piece(run);
            PoolContinuations.Queue(piece);
            return piece;
        }

        public void Execute()
        {
            if (Interlocked.Exchange(ref _taken, 1) != 0)
                return;
            Waited = Stopwatch.GetElapsedTime(_queued);
            Thread = System.Threading.Thread.CurrentThread.Name;
            run();
            Over.Set();
        }

        public Piece Ends()
        {
            Assert.True(Over.Wait(Eventually.Guard), "never run");
            return this;
        }
    }

    private const string Drainer = "Evariops.IO continuations";

    private static void Nothing()
    {
    }

    /// <summary>A drainer that runs, the thread pool being starved.</summary>
    private static void Begin()
    {
        PoolContinuations.Capture(another: false);
        Assert.Equal(Drainer, Piece.Queue(Nothing).Ends().Thread);
    }

    // It polled for 2 ms, then ended: a continuation every 5 ms took a thread each, and 44 % of a processor
    [Fact]
    public void One_drainer_sleeps_between_the_continuations_of_a_sparse_flow()
    {
        const int Pieces = 100;
        using (new StarvedThreadPool())
        {
            Begin();
            long started = Volatile.Read(ref PoolContinuations.Captures), slept = Volatile.Read(ref PoolContinuations.Sleeps);
            long worked = 0;
            var clock = Stopwatch.StartNew();
            for (int i = 0; i < Pieces; i++)
            {
                Thread.Sleep(5);
                Piece.Queue(() => worked = i is 0 or Pieces - 1 ? OwnProcessorTime() - worked : worked).Ends();
            }

            double wall = clock.Elapsed.TotalNanoseconds;
            Assert.Equal(started, Volatile.Read(ref PoolContinuations.Captures));
            Assert.InRange(Volatile.Read(ref PoolContinuations.Sleeps) - slept, Pieces / 2, long.MaxValue);
            Assert.True(worked < wall / 10, $"{worked / 1e6:N1} ms of processor in {wall / 1e6:N0} ms");
        }
    }

    /// <summary>Linux: the nanoseconds this thread has run; 0 elsewhere.</summary>
    private static long OwnProcessorTime() =>
        OperatingSystem.IsLinux() ? long.Parse(File.ReadAllText("/proc/thread-self/schedstat").Split(' ')[0], System.Globalization.CultureInfo.InvariantCulture) : 0;

    // What ran was counted, and not what was free to run: with a drainer blocked by a caller's code, each continuation waited
    // for a ring to find that nothing started, 100 ms on
    [Fact]
    public void Behind_a_blocked_drainer_the_continuations_go_on_at_once()
    {
        using var gate = new ManualResetEventSlim();
        try
        {
            using (new StarvedThreadPool())
            {
                Begin();
                using var blocked = new ManualResetEventSlim();
                Piece blocks = Piece.Queue(() =>
                {
                    blocked.Set();
                    gate.Wait();
                });
                Assert.True(blocked.Wait(Eventually.Guard));
                Thread.Sleep(20);
                long started = Volatile.Read(ref PoolContinuations.Captures);
                double[] waited = [.. Enumerable.Range(0, 20).Select(_ =>
                {
                    Thread.Sleep(5);
                    return Piece.Queue(Nothing).Ends().Waited.TotalMilliseconds;
                }).Order()];
                Assert.True(waited[10] < 20, $"{waited[10]:N1} ms, and {waited[^1]:N1} at most");
                Assert.Equal(started + 1, Volatile.Read(ref PoolContinuations.Captures)); // one more thread, which then sleeps
                gate.Set();
                blocks.Ends();
            }
        }
        finally
        {
            gate.Set();
        }
    }

    // Those it had taken with the one that blocks it wait in its place: whoever has nothing else to run takes them
    [Fact]
    public void What_a_blocked_drainer_took_goes_to_another()
    {
        using var gate = new ManualResetEventSlim();
        try
        {
            using (new StarvedThreadPool())
            {
                Begin();
                using ManualResetEventSlim first = new(), blocked = new();
                Piece.Queue(first.Wait); // those that follow are taken together
                Piece blocks = Piece.Queue(() =>
                {
                    blocked.Set();
                    gate.Wait();
                });
                Piece[] behind = [.. Enumerable.Range(0, 8).Select(_ => Piece.Queue(Nothing))];
                first.Set();
                Assert.True(blocked.Wait(Eventually.Guard)); // on a busy machine, later than what it is given to be late
                Thread.Sleep(20);
                Piece.Queue(Nothing).Ends();
                foreach (Piece piece in behind)
                    piece.Ends();
                Assert.False(blocks.Over.IsSet);
                gate.Set();
                blocks.Ends();
            }
        }
        finally
        {
            gate.Set();
        }
    }

    // Between the moment it says that it sleeps and the last look at what is kept: one side has to see the other, or the
    // continuation waits for the drainer to wake by itself, a second later
    [Fact]
    public void A_continuation_that_comes_as_the_drainer_falls_asleep_is_not_left()
    {
        using (new StarvedThreadPool())
        {
            Begin();
            var kept = new List<Piece>();
            int times = 0;
            RaceWindow.Hook = site =>
            {
                if (site != RaceWindow.DrainerSleeping || times++ % 2 != 0)
                    return;
                var other = new Thread(() =>
                {
                    lock (kept)
                        kept.Add(Piece.Queue(Nothing));
                });
                other.Start();
                other.Join();
            };
            try
            {
                for (int i = 0; i < 50; i++)
                {
                    Thread.Sleep(1);
                    Piece.Queue(Nothing).Ends();
                }
            }
            finally
            {
                RaceWindow.Hook = null;
            }

            lock (kept)
            {
                Assert.NotEmpty(kept);
                Assert.All(kept, piece => Assert.True(piece.Ends().Waited < TimeSpan.FromMilliseconds(500), $"{piece.Waited.TotalMilliseconds:N0} ms"));
            }
        }
    }

    [Fact]
    public void No_continuation_is_lost_nor_late_however_they_come()
    {
        using (new StarvedThreadPool())
        {
            Begin();
            var slowest = new TimeSpan[4];
            Thread[] producers = [.. slowest.Select((_, n) => new Thread(() =>
            {
                var random = new Random(n);
                var clock = Stopwatch.StartNew();
                while (clock.Elapsed < TimeSpan.FromSeconds(2))
                {
                    Piece[] pieces = [.. Enumerable.Range(0, random.Next(1, 6)).Select(_ => Piece.Queue(Nothing))];
                    foreach (Piece piece in pieces)
                        slowest[n] = piece.Ends().Waited > slowest[n] ? piece.Waited : slowest[n];
                    if (random.Next(3) == 0)
                        Thread.Sleep(random.Next(3));
                }
            }))];
            foreach (Thread producer in producers)
                producer.Start();
            foreach (Thread producer in producers)
                producer.Join();
            Assert.True(slowest.Max() < TimeSpan.FromMilliseconds(500), string.Join(", ", slowest.Select(s => $"{s.TotalMilliseconds:N0} ms")));
        }
    }

    [Fact]
    public void Continuations_that_compute_for_long_get_more_than_one_drainer_and_give_them_back()
    {
        if (Environment.ProcessorCount < 2)
            return;
        using (new StarvedThreadPool())
        {
            Begin();
            var threads = new HashSet<int>();
            for (int round = 0; round < 3; round++)
            {
                Piece[] heavy = [.. Enumerable.Range(0, 200).Select(_ => Piece.Queue(() =>
                {
                    for (long end = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 5000; Stopwatch.GetTimestamp() < end;)
                    {
                    }

                    lock (threads)
                        threads.Add(Environment.CurrentManagedThreadId);
                }))];
                foreach (Piece piece in heavy)
                    piece.Ends();
            }

            Assert.InRange(threads.Count, 2, int.MaxValue);
            Eventually.Here(() => PoolContinuations.Drainers <= 1, "more than one drainer stayed with nothing to run");
        }
    }

    [Fact]
    public void Once_the_thread_pool_is_fine_no_drainer_is_left()
    {
        using (new StarvedThreadPool())
        {
            Begin();
            Assert.InRange(PoolContinuations.Drainers, 1, int.MaxValue);
        }

        Eventually.Here(() => PoolContinuations.Drainers == 0, "a drainer stayed");
        Assert.NotEqual(Drainer, Piece.Queue(Nothing).Ends().Thread);
    }

    // A starved pool makes a thread now and then. One that came by as the drainer asked answered at once, then took an item that blocks: the
    // drainer left, the pool being fine, and what followed waited for the next thread, half a second later
    [Fact]
    public void A_worker_that_only_comes_by_does_not_send_the_drainer_away()
    {
        Eventually.Here(() => PoolContinuations.Drainers == 0 && !PoolContinuations.StillStarved, "the drainer of another test stayed");
        using ManualResetEventSlim there = new(), asked = new();
        ThreadPool.UnsafeQueueUserWorkItem(_ =>
        {
            there.Set();
            for (var wait = new SpinWait(); !PoolContinuations.StillStarved;) // until it is asked: it answers at once, then blocks like the others
                wait.SpinOnce(sleep1Threshold: -1);
            asked.Set();
        }, null);
        Assert.True(there.Wait(Eventually.Guard));
        using (new StarvedThreadPool())
        {
            PoolContinuations.Capture(another: false);
            Assert.True(asked.Wait(Eventually.Guard), "the drainer asks nothing");
            Eventually.Here(() => !PoolContinuations.StillStarved || PoolContinuations.Drainers == 0, "nobody answered");
            Eventually.Here(() => PoolContinuations.StillStarved || PoolContinuations.Drainers == 0, "the drainer does not ask again");
            Assert.Equal(1, PoolContinuations.Drainers);
            Assert.Equal(Drainer, Piece.Queue(Nothing).Ends().Thread);
        }
    }

    // The next caller's code inherited them, on a drainer: its thread-local values, and a thread of the highest priority
    [Fact]
    public void What_a_continuation_leaves_on_a_drainer_does_not_reach_the_next()
    {
        var local = new AsyncLocal<string?>();
        using (new StarvedThreadPool())
        {
            Begin();
            Piece.Queue(() =>
            {
                local.Value = "the first one's";
                Thread.CurrentThread.Priority = ThreadPriority.Highest;
                Thread.CurrentThread.IsBackground = false;
                SynchronizationContext.SetSynchronizationContext(new SynchronizationContext());
            }).Ends();
            (string? Local, ThreadPriority Priority, bool Background, SynchronizationContext? Context) seen = default;
            Piece next = Piece.Queue(() => seen = (local.Value, Thread.CurrentThread.Priority, Thread.CurrentThread.IsBackground, SynchronizationContext.Current)).Ends();
            Assert.Equal(Drainer, next.Thread);
            Assert.Equal((null, ThreadPriority.Normal, true, null), seen);
        }
    }
}
