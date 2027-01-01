namespace Evariops.IO.Rings.Tests;

/// <summary>What each ring has of its own: one object, that no other thread is given.</summary>
public sealed class RingLocalTests
{
    private sealed class Mine
    {
        public readonly int Thread = Environment.CurrentManagedThreadId;
        public int Count; // that nothing synchronizes
    }

    [Fact]
    public void A_thread_that_is_no_ring_has_none()
    {
        int made = 0;
        var local = new RingLocal<Mine>(() =>
        {
            made++;
            return new Mine();
        });
        Assert.Null(local.Current);
        Assert.Equal(0, made);
        Assert.Throws<ArgumentNullException>(() => new RingLocal<Mine>(null!));
    }

    [Fact]
    public async Task Each_ring_has_one_and_no_other_thread_does()
    {
        const int Flows = 64, Turns = 200;
        var made = new System.Collections.Concurrent.ConcurrentBag<Mine>();
        var local = new RingLocal<Mine>(() =>
        {
            var mine = new Mine();
            made.Add(mine);
            return mine;
        });
        var other = new RingLocal<object>(static () => new object()); // it has a place of its own
        await using var pool = new RingPool(new RingPoolOptions { Rings = 3 });
        await Task.WhenAll(Enumerable.Range(0, Flows).Select(_ => pool.Run(async () =>
        {
            for (int i = 0; i < Turns; i++)
            {
                Mine mine = local.Current!;
                Assert.Equal(Environment.CurrentManagedThreadId, mine.Thread);
                mine.Count++;
                Assert.Same(other.Current, other.Current);
                Assert.NotSame(mine, other.Current);
                await Task.Yield();
            }
        })));
        Assert.Equal(Flows * Turns, made.Sum(static m => m.Count));
        Assert.Equal(made.Count, made.Select(static m => m.Thread).Distinct().Count());
        Assert.Null(local.Current);
    }

    [Fact]
    public async Task One_that_cannot_be_made_is_asked_for_again()
    {
        int asked = 0;
        var local = new RingLocal<Mine>(() => ++asked switch
        {
            1 => throw new InvalidOperationException("not yet"),
            2 => null!,
            _ => new Mine(),
        });
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await pool.Run(() =>
        {
            Assert.Throws<InvalidOperationException>(() => local.Current);
            Assert.Throws<InvalidOperationException>(() => local.Current);
            Assert.Same(local.Current, local.Current);
            return default;
        });
        Assert.Equal(3, asked);
    }
}
