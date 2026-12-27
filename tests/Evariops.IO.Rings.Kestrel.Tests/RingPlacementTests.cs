using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>Where the scheduler puts the rings when every processor is busy. Alone: it keeps them all busy.</summary>
[Collection("Alone")]
public sealed class RingPlacementTests
{
    // Two rings on one processor wait for each other until the kernel's next tick (4 ms), and it leaves them there while the other
    // processors are as busy: a p99 of 4.2 ms with SignalR, not 2.4. The one that runs sends the other to one that has no ring
    [RingsTheory]
    [InlineData(false)]
    [InlineData(true)] // limited by a mask, as with taskset
    public async Task A_ring_that_waits_behind_another_goes_to_a_processor_without_one(bool masked)
    {
        ulong[] all = Affinity(0);
        int[] processors = [.. Enumerable.Range(0, all.Length * 64).Where(p => (all[p / 64] >> (p % 64) & 1) != 0)];
        if (processors.Length < 2)
            return; // there is nowhere to go
        if (masked)
            processors = processors[..2];
        ulong[] allowed = Mask(all.Length, processors), one = Mask(all.Length, processors[0]);

        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        RingThread[] rings = [pool.CodeRing(0), pool.CodeRing(1)];
        BusyRingTests.Endless[] endless = [.. rings.Select(r => new BusyRingTests.Endless(r))];
        bool over = false;
        Thread[] others = [.. processors.Skip(1).SelectMany(p => new[] { p, p }).Select(p => new Thread(() =>
        {
            SetAffinity(0, Mask(all.Length, p)); // the scheduler finds each processor as busy as the one of the rings
            while (!Volatile.Read(ref over))
                Thread.SpinWait(100);
        }))];
        try
        {
            for (int i = 0; i < 2; i++)
                rings[i].Post(new BusyRingTests.Item(endless[i].Start));
            await Task.WhenAll(endless.Select(e => e.Running)).WaitAsync(TimeSpan.FromSeconds(10));
            Array.ForEach(others, t => t.Start());

            Together(one);
            await Task.Delay(20); // a ring may be sending the other away as they are put together
            long before = SentAway();
            await Task.Delay(50);
            Assert.Equal(before, SentAway()); // it may use no other processor

            for (long end = Environment.TickCount64 + 20_000; SentAway() == before;)
            {
                Assert.True(Environment.TickCount64 < end, "The rings stay on one processor");
                Together(one);
                await Task.Delay(20);
                Together(allowed);
                await Task.Delay(50);
            }
        }
        finally
        {
            Volatile.Write(ref over, true);
            foreach (Thread t in others.Where(t => t.ThreadState != ThreadState.Unstarted))
                t.Join();
            await Task.WhenAll(endless.Select(e => e.Stop())).WaitAsync(TimeSpan.FromSeconds(10));
            Array.ForEach(endless, e => e.Dispose());
        }

        Assert.All(rings, r => Assert.Equal(allowed, Affinity(r.ThreadId))); // it may go where it could before

        long SentAway() => rings.Sum(r => Volatile.Read(ref r.SentAway));

        void Together(ulong[] mask) => Array.ForEach(rings, r => Assert.Equal(0, SetAffinity(r.ThreadId, mask)));
    }

    private static ulong[] Mask(int words, params int[] processors)
    {
        var mask = new ulong[words];
        foreach (int p in processors)
            mask[p / 64] |= 1UL << (p % 64);
        return mask;
    }

    private static unsafe ulong[] Affinity(int thread)
    {
        var mask = new ulong[128];
        fixed (ulong* words = mask)
            return mask[..Linux.GetAffinity(thread, words, mask.Length)];
    }

    private static unsafe int SetAffinity(int thread, ulong[] mask)
    {
        fixed (ulong* words = mask)
            return Linux.SetAffinity(thread, words, mask.Length);
    }
}
