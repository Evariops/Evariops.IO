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
}
