namespace Evariops.IO.Rings.Tests;

/// <summary>The library takes no lock (docs/rings/design.md), and its lock-free building blocks hold under stress.</summary>
public class LockFreeTests
{
    [Fact]
    public void The_library_references_no_lock_and_no_blocking_wait()
    {
        // A ring asked for performance looks for work before it sleeps (RingPoolOptions.MaxPerformance): for work, not for a thread
        IEnumerable<string> found = NoLocks.LocksIn(typeof(RingPool).Assembly, "Evariops.IO.Rings.RingThread.LookForWork");
        Assert.True(!found.Any(), "Evariops.IO.Rings must not lock: " + string.Join(", ", found));
    }

    // A ring keeps every operation it created (the registry behind its lock-free stack): the ones a thread held in
    // its cache when it ended must come back, or each thread that ends would leak them for good.
    private sealed class Item(int id)
    {
        public readonly int Id = id;
        public int Owner; // 1 while a thread holds it
    }

    [Fact]
    public async Task An_index_stack_never_hands_an_item_to_two_threads()
    {
        var registry = new IndexRegistry<Item>();
        var stack = new StackBox();
        const int items = 200, threads = 8, rounds = 200_000;
        for (int i = 0; i < items; i++)
            stack.Stack.Push(registry, registry.Register(new Item(i)));

        long popped = 0;
        await Task.WhenAll(Enumerable.Range(0, threads).Select(_ => Task.Run(() =>
        {
            var held = new Stack<int>();
            var random = new Random(Environment.CurrentManagedThreadId);
            for (int r = 0; r < rounds; r++)
            {
                if (held.Count < 8 && random.Next(2) == 0 && stack.Stack.TryPop(registry, out int index))
                {
                    Item item = registry[index];
                    Assert.Equal(0, Interlocked.Exchange(ref item.Owner, 1)); // nobody else holds it
                    held.Push(index);
                    Interlocked.Increment(ref popped);
                }
                else if (held.TryPop(out int back))
                {
                    Volatile.Write(ref registry[back].Owner, 0);
                    stack.Stack.Push(registry, back);
                }
            }

            while (held.TryPop(out int back))
            {
                Volatile.Write(ref registry[back].Owner, 0);
                stack.Stack.Push(registry, back);
            }
        })));

        Assert.True(popped > rounds, $"only {popped} pops");
        var seen = new HashSet<int>();
        while (stack.Stack.TryPop(registry, out int index))
            Assert.True(seen.Add(registry[index].Id));
        Assert.Equal(items, seen.Count);
    }

    private sealed class StackBox
    {
        public IndexStack Stack;
    }
}
