using System.Diagnostics;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// A ring serves while its code waits, on the same thread: what it serves may have to wait too, above that code on the stack. What wakes the code below cannot be used until
/// then, and is given back: kept, a lock that was free for good had its next owner asleep, and the ring never answered again.
/// </summary>
[Collection("Alone")] // it holds the threads that wait for any ring (RaceWindow)
public class WaitAboveAWaitTests
{
    private static readonly TimeSpan s_guard = TimeSpan.FromSeconds(10);

    // Of its own for each round: a ring whose code waited gives the next pieces to the thread pool for a while
    private static RingPool Pool() => new(new RingPoolOptions { Rings = 1 });

    private sealed class Does(Action what) : RingWorkItem
    {
        public override void Execute() => what();
    }

    /// <summary>As a request: the runtime tells the ring when it is about to wait.</summary>
    private static Task Serve(RingThread ring, Action code)
    {
        var over = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ring.Post(new Does(() => ring.RunSoon(
            (Action<object?>)(_ =>
            {
                try
                {
                    Assert.Same(ring, RingThread.Current);
                    code();
                    over.SetResult();
                }
                catch (Exception e)
                {
                    over.SetException(e);
                }
            }), null, ring.RequestContext, request: true)));
        return over.Task;
    }

    /// <summary>As the ring's own work.</summary>
    private static Task Do(RingThread ring, Action what)
    {
        var over = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ring.Post(new Does(() =>
        {
            what();
            over.SetResult();
        }));
        return over.Task;
    }

    /// <summary>A thread that has a lock until it is told to give it back.</summary>
    private sealed class Holder : IDisposable
    {
        private readonly ManualResetEventSlim _has = new(), _gives = new();
        private readonly Thread _thread;

        public Holder(object gate, Action? thenWaits = null)
        {
            _thread = new Thread(() =>
            {
                lock (gate)
                {
                    _has.Set();
                    if (thenWaits is null)
                        _gives.Wait();
                    else
                        thenWaits();
                }
            }) { IsBackground = true };
            _thread.Start();
            _has.Wait();
        }

        /// <summary>It sleeps, for the lock it waits for with the other one in hand.</summary>
        public void Sleeps() => Assert.True(SpinWait.SpinUntil(() => (_thread.ThreadState & System.Threading.ThreadState.WaitSleepJoin) != 0, s_guard));

        public void Gives() => _gives.Set();

        public void Dispose() => _gives.Set();
    }

    private static async Task Blocked(RingThread ring) => Assert.True(await Eventually.Until(() => ring.IsBlocked), "the code never waited");

    [Fact]
    public async Task For_the_same_lock()
    {
        if (!OperatingSystem.IsLinux())
            return; // no ring serves requests elsewhere
        for (int i = 0; i < 20; i++)
        {
            await using RingPool pool = Pool();
            RingThread ring = pool.CodeRing(0);
            object gate = new();
            using var holder = new Holder(gate);
            using var inside = new ManualResetEventSlim();
            int had = 0;
            Task below = Serve(ring, () =>
            {
                lock (gate)
                    had++;
            });
            await Blocked(ring);
            Task above = Do(ring, () =>
            {
                inside.Set();
                lock (gate)
                    had++;
            });
            Assert.True(inside.Wait(s_guard));
            await Task.Delay(10); // it sleeps by then, most often
            holder.Gives();
            await Task.WhenAll(below, above).WaitAsync(s_guard);
            Assert.Equal(2, had);
        }
    }

    /// <summary>What the ring waits for is held by a thread that sleeps until the lock of the code below comes: the one wake-up there is has to get to it.</summary>
    [Theory]
    [InlineData(false)] // it comes while the ring waits
    [InlineData(true)]  // it had come before
    public async Task For_a_lock_whose_owner_waits_for_that_of_the_code_below(bool cameBefore)
    {
        if (!OperatingSystem.IsLinux())
            return;
        for (int i = 0; i < 20; i++)
        {
            await using RingPool pool = Pool();
            RingThread ring = pool.CodeRing(0);
            object first = new(), second = new();
            using var holder = new Holder(first);
            Task below = Serve(ring, () =>
            {
                Assert.True(Monitor.TryEnter(first, s_guard), "it was told that its time was over");
                Monitor.Exit(first);
            });
            await Blocked(ring);
            await Task.Delay(5); // the wait of the code below is the oldest
            using var other = new Holder(second, () =>
            {
                lock (first)
                {
                }
            });
            other.Sleeps();
            using var inside = new ManualResetEventSlim();
            Task above = Do(ring, () =>
            {
                inside.Set();
                if (cameBefore)
                {
                    holder.Gives();
                    Thread.Sleep(20);
                }

                lock (second)
                {
                }
            });
            Assert.True(inside.Wait(s_guard));
            await Task.Delay(10);
            holder.Gives();
            await Task.WhenAll(below, above).WaitAsync(s_guard);
        }
    }

    /// <summary>The same, when the thread that waits for the code below is slow at the wrong moment: with what came in hand, or once it gave it back.</summary>
    [Theory]
    [InlineData(RaceWindow.AttendantWoken)]    // the ring begins to wait by then
    [InlineData(RaceWindow.AttendantGaveBack)] // the ring is done by then: nobody else would ask again
    public async Task While_the_other_thread_is_slow(int at)
    {
        if (!OperatingSystem.IsLinux())
            return;
        await using RingPool pool = Pool();
        RingThread ring = pool.CodeRing(0);
        object first = new(), second = new();
        using var holder = new Holder(first);
        using var inside = new ManualResetEventSlim();
        using var reached = new ManualResetEventSlim();
        using var goesOn = new ManualResetEventSlim();
        RaceWindow.Hook = site =>
        {
            if (site != at || reached.IsSet)
                return;
            reached.Set();
            goesOn.Wait(s_guard);
        };
        try
        {
            Task below = Serve(ring, () =>
            {
                lock (first)
                {
                }
            });
            await Blocked(ring);
            await Task.Delay(5);
            using var other = new Holder(second, () =>
            {
                lock (first)
                {
                }
            });
            other.Sleeps();
            if (at == RaceWindow.AttendantWoken)
            {
                holder.Gives();
                Assert.True(reached.Wait(s_guard));
            }

            Task above = Do(ring, () =>
            {
                inside.Set();
                lock (second)
                {
                }
            });
            Assert.True(inside.Wait(s_guard));
            await Task.Delay(20); // it sleeps by then, most often
            holder.Gives();
            Assert.True(reached.Wait(s_guard));
            if (at == RaceWindow.AttendantGaveBack)
                await above.WaitAsync(s_guard);
            goesOn.Set();
            await Task.WhenAll(below, above).WaitAsync(s_guard);
        }
        finally
        {
            goesOn.Set();
            RaceWindow.Hook = null;
        }
    }

    /// <summary>What the code below waits for comes, or its time is over, while the ring waits for something else: it has it once the ring is done.</summary>
    [Theory]
    [InlineData("task")]
    [InlineData("semaphore")]
    [InlineData("time")]
    [InlineData("time of the ring's")]
    public async Task For_something_else(string what)
    {
        if (!OperatingSystem.IsLinux())
            return;
        await using RingPool pool = Pool();
        RingThread ring = pool.CodeRing(0);
        object gate = new();
        using var holder = new Holder(gate);
        var comes = new TaskCompletionSource<int>();
        using var semaphore = new SemaphoreSlim(0);
        using var inside = new ManualResetEventSlim();
        long start = Stopwatch.GetTimestamp();
        Task below = Serve(ring, () =>
        {
            switch (what)
            {
                case "task":
                    Assert.Equal(5, comes.Task.Result);
                    break;
                case "semaphore":
                    semaphore.Wait();
                    break;
                default:
                    Assert.False(semaphore.Wait(100));
                    Assert.InRange(Stopwatch.GetElapsedTime(start).TotalMilliseconds, 90, 9_000);
                    break;
            }
        });
        await Blocked(ring);
        bool got = false;
        Task above = Do(ring, () =>
        {
            inside.Set();
            got = Monitor.TryEnter(gate, what == "time of the ring's" ? 50 : -1);
            if (got)
                Monitor.Exit(gate);
        });
        Assert.True(inside.Wait(s_guard));
        await Task.Delay(20);
        comes.SetResult(5);
        if (what == "semaphore")
            semaphore.Release();
        await Task.Delay(150); // it has come, and its time is over
        Assert.False(below.IsCompleted && what != "time of the ring's");
        holder.Gives();
        await Task.WhenAll(below, above).WaitAsync(s_guard);
        Assert.Equal(what != "time of the ring's", got);
        Assert.Equal(1, ring.Blocks);
    }
}
