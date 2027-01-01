// One test holds its ring on purpose, so that an alarm comes due while another thread cancels it
#pragma warning disable EVA1003

using System.Collections.Concurrent;
using System.Diagnostics;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// Ring alarms (<see cref="RingAlarm"/>): set on a ring, they run there at their time, in the order of their times, a ring
/// asleep woken for them; one cancelled never runs, from the ring or from another thread.
/// </summary>
public sealed class RingAlarmTests
{
    static RingPool Pool() => new(new RingPoolOptions { Rings = 1 });

    static TimeSpan Guard => Eventually.Guard;

    [Fact]
    public void Off_a_ring_no_alarm_is_set() => Assert.Null(RingAlarm.TrySet(TimeSpan.Zero, _ => { }));

    [Fact]
    public async Task An_alarm_runs_on_its_ring_at_its_time_and_wakes_the_ring_asleep()
    {
        await using var pool = Pool();
        var ran = new TaskCompletionSource<(SynchronizationContext? Ring, long At)>(TaskCreationOptions.RunContinuationsAsynchronously);
        // The ring has nothing else to do: it sleeps, and only the alarm's time ends that sleep before the second it lasts.
        (SynchronizationContext? ring, long setAt) = await pool.Run(() =>
        {
            long at = Stopwatch.GetTimestamp();
            Assert.NotNull(RingAlarm.TrySet(TimeSpan.FromMilliseconds(30),
                s => ((TaskCompletionSource<(SynchronizationContext?, long)>)s!).SetResult((SynchronizationContext.Current, Stopwatch.GetTimestamp())), ran));
            return ValueTask.FromResult((SynchronizationContext.Current, at));
        });
        (SynchronizationContext? firedOn, long firedAt) = await ran.Task.WaitAsync(Guard);
        Assert.NotNull(ring);
        Assert.Same(ring, firedOn);
        Assert.InRange(Stopwatch.GetElapsedTime(setAt, firedAt).TotalMilliseconds, 30, 900); // its time, not a sleep's end
        Assert.Equal(0, pool.GetStatistics().WaitTimeouts); // a sleep its alarm ended is no lost wake-up
    }

    [Fact]
    public async Task Alarms_run_in_the_order_of_their_times_and_one_cancelled_on_the_ring_never()
    {
        await using var pool = Pool();
        const int Count = 200;
        int[] times = [.. Enumerable.Range(0, Count).OrderBy(_ => Random.Shared.Next())];
        // The order of their deadlines, not of their durations: each counts from the instant it is set, and a ring that
        // waited for a processor between two of them set the longer one first by more than their millisecond
        int[] expected = [];
        int kept = times.Count(t => t % 3 != 0);
        var order = new ConcurrentQueue<int>();
        var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await pool.Run(() =>
        {
            var alarms = new RingAlarm[Count];
            for (int i = 0; i < Count; i++)
            {
                alarms[i] = RingAlarm.TrySet(TimeSpan.FromMilliseconds(times[i]), s =>
                {
                    order.Enqueue((int)s!);
                    if (order.Count == kept)
                        all.SetResult();
                }, times[i])!;
            }

            // One in three cancelled as soon as all are set: out of the heap from anywhere in it
            for (int i = 0; i < Count; i++)
            {
                if (times[i] % 3 == 0)
                {
                    Assert.True(alarms[i].Cancel());
                    Assert.False(alarms[i].Cancel());
                }
            }

            expected = [.. Enumerable.Range(0, Count).Where(i => times[i] % 3 != 0).OrderBy(i => alarms[i].Deadline).Select(i => times[i])];
            return ValueTask.CompletedTask;
        });
        await all.Task.WaitAsync(Guard);
        Assert.Equal(expected, order); // the last one ran after every cancelled one's time: none ran
    }

    [Fact]
    public async Task An_alarm_cancelled_from_another_thread_once_due_never_runs_and_the_ring_goes_on()
    {
        await using var pool = Pool();
        int ran = 0;
        RingAlarm? alarm = null;
        using var release = new ManualResetEventSlim();
        var set = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // The ring is held while the alarm comes due and this thread cancels it: it is still in the ring's heap, and the
        // ring drops it at its next look instead of running it
        Task held = pool.Run(() =>
        {
            alarm = RingAlarm.TrySet(TimeSpan.FromMilliseconds(1), _ => Interlocked.Increment(ref ran));
            set.SetResult();
            release.Wait(Guard);
            return ValueTask.CompletedTask;
        });
        await set.Task.WaitAsync(Guard);
        await Task.Delay(5); // past its time
        Assert.True(alarm!.Cancel());
        release.Set();
        await held.WaitAsync(Guard);

        var later = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await pool.Run(() =>
        {
            RingAlarm.TrySet(TimeSpan.FromMilliseconds(1), _ => later.SetResult());
            return ValueTask.CompletedTask;
        });
        await later.Task.WaitAsync(Guard);
        Assert.Equal(0, Volatile.Read(ref ran));
        Assert.False(alarm.Cancel());
    }

    [Fact]
    public async Task An_alarm_sets_the_next_from_its_action()
    {
        await using var pool = Pool();
        var rings = new ConcurrentQueue<SynchronizationContext?>();
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Next(object? left)
        {
            rings.Enqueue(SynchronizationContext.Current);
            if ((int)left! == 0)
                done.SetResult();
            else
                Assert.NotNull(RingAlarm.TrySet(TimeSpan.FromMilliseconds(2), Next, (int)left - 1));
        }

        SynchronizationContext? ring = await pool.Run(() =>
        {
            RingAlarm.TrySet(TimeSpan.Zero, Next, 5);
            return ValueTask.FromResult(SynchronizationContext.Current);
        });
        await done.Task.WaitAsync(Guard);
        Assert.Equal(6, rings.Count);
        Assert.All(rings, r => Assert.Same(ring, r));
    }

    // Resumed on a ring that serves everybody, ordinary code could set one, and hold that ring with it. Resumed on the thread pool,
    // where the same await sends it under load, it could not
    [Fact]
    public async Task Ordinary_code_sets_no_alarm_wherever_it_was_resumed()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 }.With(ExternalContinuations.Inline));
        string path = Path.GetTempFileName();
        try
        {
            await File.WriteAllBytesAsync(path, new byte[4096]);
            using RingFile file = RingFile.Open(path, buffered: true, pool: pool);
            using var token = new CancellationTokenSource();
            using RingMemory memory = RingMemory.Allocate(4096);
            (bool resumedOnRing, RingAlarm? alarm) = await Task.Run(async () =>
            {
                for (int i = 0; i < 1000 && RingThread.Current is null; i++)
                    await file.ReadAsync(0, memory.Memory, token.Token);
                return (RingThread.Current is not null, RingAlarm.TrySet(TimeSpan.Zero, _ => { }));
            }).WaitAsync(Guard);
            Assert.True(resumedOnRing);
            Assert.Null(alarm);
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>One alarm, whatever became of it: put off, brought forward, run, cancelled on its ring. It runs once each time it is set, at the last time it was given.</summary>
    [Fact]
    public async Task An_alarm_is_set_again_whether_it_waits_ran_or_was_cancelled()
    {
        await using var pool = Pool();
        foreach (string then in new[] { "later", "sooner", "ran", "cancelled", "from itself" })
        {
            var ran = new ConcurrentQueue<long>();
            RingAlarm? alarm = null;
            long setAt = 0;
            await pool.Run(async () =>
            {
                alarm = RingAlarm.TrySet(TimeSpan.FromMilliseconds(then == "sooner" ? 60_000 : then is "ran" or "from itself" ? 0 : 20), _ =>
                {
                    ran.Enqueue(Stopwatch.GetTimestamp());
                    if (then == "from itself" && ran.Count < 3)
                        Assert.True(alarm!.TrySetAgain(TimeSpan.FromMilliseconds(10)));
                })!;
                if (then == "from itself")
                    return;
                while (then == "ran" && ran.IsEmpty)
                    await Task.Yield();
                if (then == "cancelled")
                    Assert.True(alarm.Cancel());
                setAt = Stopwatch.GetTimestamp();
                Assert.True(alarm.TrySetAgain(TimeSpan.FromMilliseconds(60)));
            });
            int expected = then switch { "ran" => 2, "from itself" => 3, _ => 1 };
            Assert.True(await Eventually.Until(() => ran.Count >= expected), $"{then}: it did not run");
            await Task.Delay(50);
            Assert.Equal(expected, ran.Count);
            if (setAt != 0)
                Assert.InRange(Stopwatch.GetElapsedTime(setAt, ran.Last()).TotalMilliseconds, 60, 900);
        }
    }

    [Fact]
    public async Task An_alarm_is_set_again_on_its_ring_alone_and_not_once_another_thread_gave_it_up()
    {
        await using var pool = Pool();
        int ran = 0;
        RingAlarm alarm = null!;
        await pool.Run(() =>
        {
            alarm = RingAlarm.TrySet(TimeSpan.FromMinutes(1), _ => ran++)!;
            return ValueTask.CompletedTask;
        });
        Assert.False(alarm.TrySetAgain(TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(() => alarm.TrySetAgain(TimeSpan.FromTicks(-1)));
        Assert.True(alarm.Cancel());
        Assert.False(await pool.Run(() => ValueTask.FromResult(alarm.TrySetAgain(TimeSpan.Zero))));
        await Task.Delay(100);
        Assert.Equal(0, ran);
    }

    /// <summary>Whatever the order of what is asked of hundreds of them, each runs when it was last told to, and no other does.</summary>
    [Fact]
    public async Task Alarms_set_again_and_again_run_at_the_last_time_they_were_given()
    {
        await using var pool = Pool();
        for (int seed = 0; seed < 20; seed++)
        {
            var random = new Random(seed);
            const int Count = 300;
            var alarms = new RingAlarm[Count];
            var due = new long[Count]; // 0: not armed
            var wrong = new ConcurrentQueue<string>();
            int armed = 0;
            await pool.Run(async () =>
            {
                TimeSpan Some() => TimeSpan.FromMicroseconds(random.Next(30_000));
                for (int i = 0; i < Count; i++)
                {
                    due[i] = -1;
                    alarms[i] = RingAlarm.TrySet(Some(), static s => ((Action)s!)(), Ran(i))!;
                    due[i] = alarms[i].Deadline;
                }

                for (int step = 0; step < 3000; step++)
                {
                    int i = random.Next(Count);
                    if (random.Next(4) == 0)
                    {
                        if (alarms[i].Cancel() != (due[i] != 0))
                            wrong.Enqueue($"{i}: cancelled, and it was not armed, or the contrary");
                        due[i] = 0;
                    }
                    else
                    {
                        Assert.True(alarms[i].TrySetAgain(Some()));
                        due[i] = alarms[i].Deadline;
                    }

                    if (step % 50 == 0)
                        await Task.Yield(); // and some run meanwhile
                }

                armed = due.Count(d => d != 0);
            });
            for (long end = Environment.TickCount64 + 20_000; await pool.Run(() => ValueTask.FromResult(due.Any(d => d != 0))); await Task.Delay(5))
                Assert.True(Environment.TickCount64 < end, $"Seed {seed}: some of the {armed} last never ran");
            Assert.True(wrong.IsEmpty, $"Seed {seed}: {string.Join(", ", wrong.Take(5))}");

            Action Ran(int i) => () =>
            {
                if (due[i] == 0)
                    wrong.Enqueue($"{i} ran, and was not armed");
                else if (Stopwatch.GetTimestamp() < due[i])
                    wrong.Enqueue($"{i} ran too soon");
                due[i] = 0;
            };
        }
    }

    [Fact]
    public async Task An_alarm_that_is_put_off_allocates_nothing()
    {
        await using var pool = Pool();
        long allocated = await pool.Run(() =>
        {
            RingAlarm alarm = RingAlarm.TrySet(TimeSpan.FromSeconds(30), static _ => { })!;
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 1000; i++)
                alarm.TrySetAgain(TimeSpan.FromSeconds(30));
            long after = GC.GetAllocatedBytesForCurrentThread();
            alarm.Cancel();
            return ValueTask.FromResult(after - before);
        });
        Assert.Equal(0, allocated);
    }

    // Ten thousand that were due together all ran before anything else of the ring
    [Fact]
    public async Task Alarms_that_are_due_together_leave_their_turn_to_the_rest()
    {
        await using var pool = Pool();
        const int Count = 10_000;
        int ran = 0;
        int before = await pool.Run(async () =>
        {
            for (int i = 0; i < Count; i++)
                RingAlarm.TrySet(TimeSpan.Zero, _ => ran++);
            await Task.Yield();
            return ran;
        });
        Assert.InRange(before, 0, 1000);
        Assert.True(await Eventually.Until(() => Volatile.Read(ref ran) == Count), "They did not all run");
    }

    /// <summary>Another thread gives it up as it runs: it does not set itself again, on a state that is disposed of by then.</summary>
    [Fact]
    public async Task An_alarm_that_is_given_up_as_it_runs_is_not_set_again()
    {
        await using var pool = Pool();
        int ran = 0;
        bool? again = null;
        bool gaveUp = true;
        await pool.Run(() =>
        {
            RingAlarm alarm = null!;
            alarm = RingAlarm.TrySet(TimeSpan.Zero, _ =>
            {
                ran++;
                var other = new Thread(() => gaveUp = alarm.Cancel());
                other.Start();
                other.Join();
                again = alarm.TrySetAgain(TimeSpan.Zero);
            })!;
            return ValueTask.CompletedTask;
        });
        Assert.True(await Eventually.Until(() => pool.CodeRings.Any() && Volatile.Read(ref ran) > 0), "It never ran");
        await Task.Delay(50);
        Assert.False(gaveUp); // it ran
        Assert.False(again);
        Assert.Equal(1, ran);
    }
}
