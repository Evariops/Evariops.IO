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

    // What IoRing can do was a nullable structure, filled by whoever asked first: another thread that asked meanwhile read a version 0, and
    // Windows had no I/O ring for it
    [Fact]
    public void No_field_is_read_while_half_of_it_is_written()
    {
        const string Core = "its continuation, exchanged at once, publishes the rest", Ring = "the thread of its ring alone",
            OneByOne = "each of its members is one value, read and written by itself", Kernel = "a local variable, that the kernel fills";
        IEnumerable<string> found = TornFields.In(typeof(RingPool).Assembly,
            ("BlockEnumerator._core", Core), ("IoOp.Core", Core), ("RingWriter._core", Core), ("RingMethodBox.Core", Core),
            ("IoOp.Pin", "whoever issues the operation until it is posted, then its ring"),
            ("RingPool.RegulationState.Memory", "read, then dropped if its Seq moved meanwhile"),
            ("RingStream._block", "the one caller that a stream has at a time"), ("RingStream._rest", "the same"),
            ("RingThread._shared", OneByOne), ("RingThread._view", OneByOne),
            ("RingThread._slotWaits", "the thread of its ring; the others read its count, one value"), ("RingThread._bufferWaits", "the same"),
            ("RingThread._doubts", Ring), ("RingThread._lookedAt", Ring), ("RingThread.TokenWatch.Registration", Ring),
            ("RingThread.Gift.Piece", "whichever ring took the gift, by an exchange"),
            ("io_uring_params.sq_off", Kernel), ("io_uring_params.cq_off", Kernel), ("IORING_INFO.Flags", Kernel),
            ("RingMethodBuilder._inner", "the method that it builds"));
        Assert.True(!found.Any(), string.Join(Environment.NewLine, found));
    }

    [Fact]
    public void Threads_that_ask_at_once_get_one_value_and_all_of_it()
    {
        // Two threads ask for each value at the same moment, as often as a second allows: the nullable structure failed within milliseconds
        var clock = System.Diagnostics.Stopwatch.StartNew();
        while (clock.Elapsed < TimeSpan.FromSeconds(1))
        {
            int made = 0;
            Once<(long First, long Second, long Third)>[] values = [.. Enumerable.Range(0, 5000).Select(_ => new Once<(long, long, long)>(() =>
            {
                long one = Interlocked.Increment(ref made);
                return (one, one, one);
            }))];
            var got = new (long First, long Second, long Third)[2][];
            int[] at = [-1, -1];
            Thread[] threads = [.. Enumerable.Range(0, 2).Select(me => new Thread(() =>
            {
                got[me] = new (long, long, long)[values.Length];
                for (int i = 0; i < values.Length; i++)
                {
                    Volatile.Write(ref at[me], i);
                    var wait = new SpinWait(); // which lets the other one run where there is one processor
                    while (Volatile.Read(ref at[1 - me]) < i)
                        wait.SpinOnce(sleep1Threshold: -1);
                    got[me][i] = values[i].Value;
                }
            }))];
            Array.ForEach(threads, t => t.Start());
            Array.ForEach(threads, t => t.Join());
            Assert.All(got[0], v => Assert.True(v.First > 0 && v.First == v.Second && v.Second == v.Third, $"half written: {v}"));
            Assert.Equal(got[0], got[1]);
        }
    }

    [Fact]
    public void A_value_that_could_not_be_computed_is_computed_again()
    {
        int asked = 0;
        var value = new Once<int>(() => ++asked == 1 ? throw new IOException("not now") : asked);
        Assert.Throws<IOException>(() => value.Value);
        Assert.Equal(2, value.Value);
        Assert.Equal(2, value.Value); // and no more once it is there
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
