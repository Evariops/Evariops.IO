using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings.Tests;

/// <summary>Ring code's async methods (<see cref="RingTask"/>, built by <see cref="RingMethodBuilder"/>): results, failures, context, and boxes kept per thread.</summary>
public sealed class RingMethodBuilderTests
{
    /// <summary>An awaitable the test completes: its continuation runs in line, on the completing thread.</summary>
    private sealed class Gate : IValueTaskSource<int>
    {
        private ManualResetValueTaskSourceCore<int> _core;

        public ValueTask<int> Wait() => new(this, _core.Version);

        public void Open(int value) => _core.SetResult(value);

        public void Fail(Exception e) => _core.SetException(e);

        public int GetResult(short token)
        {
            try
            {
                return _core.GetResult(token);
            }
            finally
            {
                _core.Reset();
            }
        }

        public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            _core.OnCompleted(continuation, state, token, flags);
    }

    // Awaited twice, by mistake: the second caller is refused, and the first goes on
#pragma warning disable EVA1001
    [Fact]
    public async Task A_second_await_of_a_RingTask_is_refused_and_leaves_the_first_alone()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        int first = await pool.Run(async () =>
        {
            var gate = new Gate();
            RingTask<int> task = Twice(gate, 1);
            Task<int> awaited = Await(task);
            bool second = false;
            Assert.Throws<InvalidOperationException>(() => task.GetAwaiter().UnsafeOnCompleted(() => second = true));
            gate.Open(20);
            int result = await awaited.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.False(second);
            return result;
        });
        Assert.Equal(40, first);

        static async Task<int> Await(RingTask<int> task) => await task;
    }
#pragma warning restore EVA1001

    private static async RingTask<int> Twice(Gate? gate, int value)
    {
        int v = gate is null ? value : await gate.Wait().ConfigureAwait(false);
        return v * 2;
    }

    private static async RingTask Throws(Gate? gate)
    {
        if (gate is not null)
            await gate.Wait().ConfigureAwait(false);
        throw new InvalidOperationException("thrown");
    }

    private static readonly AsyncLocal<string?> Local = new();

    private static async RingTask<string?> LocalAfter(Gate gate)
    {
        Local.Value = "set before the await";
        await gate.Wait().ConfigureAwait(false);
        return Local.Value;
    }

    // On the thread pool: no synchronization context of the test runner's, which an await would post its continuation to
    [Fact]
    public Task A_method_completes_with_its_result_or_its_failure_whether_it_awaited_or_not() => Task.Run(Completes);

    private static async Task Completes()
    {
        Assert.Equal(6, await Twice(null, 3)); // done without a box
        var gate = new Gate();
        var pending = Twice(gate, 0);
        Assert.False(pending.IsCompleted);
        gate.Open(21);
        Assert.True(pending.IsCompleted);
        Assert.Equal(42, await pending);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await Throws(null));
        var failing = Throws(gate);
        gate.Open(0);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await failing);

        var cancelled = Twice(gate, 0);
        gate.Fail(new OperationCanceledException());
        Assert.True(cancelled.IsCanceled);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await cancelled);
    }

    [Fact]
    public async Task The_flow_s_execution_context_goes_on_across_its_awaits()
    {
        var gate = new Gate();
        var pending = LocalAfter(gate);
        Local.Value = null; // the test's own flow: not the method's
        gate.Open(0);
        Assert.Equal("set before the await", await pending);
    }

    [Fact]
    public async Task A_ring_takes_back_the_boxes_it_gave_back_even_with_many_flows_in_flight()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await pool.Run(static () =>
        {
            TakesBack(50);
            return ValueTask.CompletedTask;
        });
    }

    /// <summary>Another thread keeps a few: enough for what it has in flight, most often.</summary>
    [Fact]
    public Task A_thread_that_is_no_ring_takes_back_a_few() => Task.Run(static () => TakesBack(8));

    private static async RingTask<int> ReadElsewhere(Gate gate) => await gate.Wait().ConfigureAwait(false); // of this test alone: the boxes are kept by method

    /// <summary>
    /// A box goes to the thread that reads the result, and there may be hundreds of those: with as many boxes as a ring keeps, each held 256 of each method that it had read results of.
    /// </summary>
    [Fact]
    public void Threads_that_are_no_rings_keep_a_few_boxes_each()
    {
        const int Threads = 20, Results = 256;
        using var over = new ManualResetEventSlim();
        using var read = new CountdownEvent(Threads);
        var boxes = new System.Collections.Concurrent.ConcurrentBag<WeakReference>();
        Thread[] threads = [.. Enumerable.Range(0, Threads).Select(_ => new Thread(() =>
        {
            Read(boxes);
            read.Signal();
            over.Wait(); // it lives on, as a worker of the thread pool does
        }))];
        Array.ForEach(threads, static t => t.Start());
        Assert.True(read.Wait(Eventually.Guard));
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        int kept = boxes.Count(static b => b.IsAlive);
        over.Set();
        Array.ForEach(threads, static t => t.Join());
        Assert.Equal(Threads * Results, boxes.Count);
        Assert.InRange(kept, 1, Threads * 8);

        [MethodImpl(MethodImplOptions.NoInlining)] // nothing of it is on the stack once it returned
        static void Read(System.Collections.Concurrent.ConcurrentBag<WeakReference> boxes)
        {
            FieldInfo box = typeof(ValueTask<int>).GetField("_obj", BindingFlags.NonPublic | BindingFlags.Instance)!;
            Gate[] gates = [.. Enumerable.Range(0, Results).Select(static _ => new Gate())];
            RingTask<int>[] flows = [.. gates.Select(ReadElsewhere)];
            for (int i = 0; i < Results; i++)
            {
                boxes.Add(new WeakReference(box.GetValue(flows[i].AsValueTask())));
                gates[i].Open(i);
            }

            for (int i = 0; i < Results; i++)
#pragma warning disable EVA1001 // completed: read once, as an await would
                Assert.Equal(i, flows[i].GetAwaiter().GetResult());
#pragma warning restore EVA1001
        }
    }

    // What each round allocates is in each of the five measures. A few KB that came once (3,000 bytes, on a thread of the pool)
    // are in one
    private static long LeastAllocatedByTwenty(Action round)
    {
        round();
        round();
        long least = long.MaxValue;
        for (int measure = 0; measure < 5; measure++)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int r = 0; r < 20; r++)
                round();
            least = Math.Min(least, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return least;
    }

    private static void TakesBack(int many)
    {
        // That many flows of one method in flight on this thread, then their results read: their boxes kept by the thread, and
        // the next ones allocate none (the runtime's pooled builder keeps one a thread and one a core)
        var gates = Enumerable.Range(0, many).Select(_ => new Gate()).ToArray();
        var flows = new RingTask<int>[gates.Length];
        void Round()
        {
            for (int i = 0; i < gates.Length; i++)
                flows[i] = Twice(gates[i], 0);
            for (int i = 0; i < gates.Length; i++)
                gates[i].Open(i);
            for (int i = 0; i < gates.Length; i++)
            {
#pragma warning disable EVA1001 // completed: read once, as an await would (an assertion of the runner's allocates)
                int result = flows[i].GetAwaiter().GetResult();
#pragma warning restore EVA1001
                if (result != 2 * i)
                    throw new InvalidOperationException($"flow {i}: {result}");
            }
        }

        long allocated = LeastAllocatedByTwenty(Round);
        Assert.True(allocated < 1024, $"{allocated} bytes allocated by {20 * many} suspensions whose boxes the thread had kept");
    }

    // ---- Callers that live on a ring ---------------------------------------------------------------------

    private static async RingTask<int> OneMore(RingTask<int> inner) => await inner + 1;

    private static async RingTask<int> OneMoreOff(RingTask<int> inner) => await inner.ConfigureAwait(false) + 1;

    // A caller with its ring's context was posted to that context by the runtime's core, even on that very ring: 208 bytes
    // and a turn of the loop for each method awaited.
    [Fact]
    public async Task A_caller_on_the_ring_where_its_method_completes_goes_on_in_line_and_allocates_nothing()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        (long allocated, int inLine) = await pool.Run(() =>
        {
            var gate = new Gate();
            int goneOn = 0;
            void Round()
            {
                RingTask<int> outer = OneMore(OneMore(Twice(gate, 0)));
                gate.Open(3);
                if (outer.IsCompleted) // two callers and the method itself, in the call that opened the gate
                    goneOn++;
                else
                    return;
#pragma warning disable EVA1001 // completed: read once, as an await would
                if (outer.GetAwaiter().GetResult() != 8)
                    throw new InvalidOperationException("a wrong result");
#pragma warning restore EVA1001
            }

            Round();
            Round();
            long least = long.MaxValue;
            for (int round = 0; round < 5; round++) // the least of them: the ring allocates a few KB now and then, for itself
            {
                long before = GC.GetAllocatedBytesForCurrentThread();
                for (int i = 0; i < 1000; i++)
                    Round();
                least = Math.Min(least, GC.GetAllocatedBytesForCurrentThread() - before);
            }

            return ValueTask.FromResult((least, goneOn));
        });
        Assert.Equal(5002, inLine);
        Assert.True(allocated < 1024, $"{allocated} bytes allocated by 1,000 rounds");
    }

    [Fact]
    public async Task A_caller_goes_back_to_its_ring_when_its_method_completes_on_another_thread()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        var gate = new Gate();
        var waits = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<(bool Same, bool OnThread, int Result)> flow = pool.Run(async () =>
        {
            SynchronizationContext ring = SynchronizationContext.Current!;
            Thread thread = Thread.CurrentThread;
            RingTask<int> method = Twice(gate, 0);
            waits.SetResult();
            int result = await method;
            return (ReferenceEquals(SynchronizationContext.Current, ring), Thread.CurrentThread == thread, result);
        });
        await waits.Task;
        await Task.Delay(20); // the flow awaits its method
        await Task.Run(() => gate.Open(21)); // Twice goes on there: ConfigureAwait(false)
        (bool same, bool onThread, int answer) = await flow.WaitAsync(Eventually.Guard);
        Assert.True(same && onThread, "the caller did not go back to its ring");
        Assert.Equal(42, answer);
    }

    // Each method of a chain resumes its caller from its own frame: a chain of 20,000 ran out of stack, which ends the
    // process. Near the end of the stack a caller is queued, as the runtime's own tasks do.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_long_chain_of_methods_ends_without_running_out_of_stack(bool withContext)
    {
        const int Depth = 100_000;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        var gate = new Gate();
        int result = await pool.Run(async () =>
        {
            RingTask<int> chain = Twice(gate, 0);
            for (int i = 0; i < Depth; i++)
                chain = withContext ? OneMore(chain) : OneMoreOff(chain);
            gate.Open(1);
            return await chain;
        }).WaitAsync(Eventually.Guard);
        Assert.Equal(Depth + 2, result);
    }

    // Read too early, the result threw, and the box went back to the stock while its method still ran: two flows then
    // shared it.
    [Fact]
    public Task A_result_read_before_its_method_completed_is_refused_and_the_method_goes_on() => Task.Run(async () =>
    {
        Gate first = new(), second = new();
        RingTask<int> early = Twice(first, 0);
#pragma warning disable EVA1001 // the misuse this test is about
        Assert.Throws<InvalidOperationException>(() => early.GetAwaiter().GetResult());
#pragma warning restore EVA1001
        RingTask<int> other = Twice(second, 0);
        first.Open(1);
        second.Open(2);
        Assert.Equal(2, await early);
        Assert.Equal(4, await other);
    });

    private static int s_flowSum;

    [Fact]
    public void A_RingTask_or_RingFlow_method_is_built_by_its_builder_with_or_without_runtime_async()
    {
        // Runtime async (.NET 11) leaves a method that returns a Task or a ValueTask to the runtime, whatever builder the
        // method names; a task type of the library keeps the builder it names, which is why ring code returns RingTask
        foreach (string name in new[] { nameof(Twice), nameof(Throws), nameof(LocalAfter), nameof(Detached) })
        {
            MethodInfo method = typeof(RingMethodBuilderTests).GetMethod(name, BindingFlags.NonPublic | BindingFlags.Static)!;
            Assert.True(method.GetCustomAttribute<AsyncStateMachineAttribute>() is not null, $"{name} is the runtime's, not built by its builder");
        }
    }

    private static async RingFlow Detached(Gate gate)
    {
        int got = await gate.Wait().ConfigureAwait(false); // read the sum after the await, not before it
        s_flowSum += got;
    }

    [Fact]
    public async Task A_detached_flow_gives_its_box_back_when_it_ends()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await pool.Run(static () =>
        {
            Detaches();
            return ValueTask.CompletedTask;
        });
    }

    private static void Detaches()
    {
        // Nobody awaits a RingFlow: its box goes back as it ends, and the next flows of the ring allocate none
        var gates = Enumerable.Range(0, 50).Select(_ => new Gate()).ToArray();
        void Round()
        {
            foreach (var g in gates)
                _ = Detached(g);
            for (int i = 0; i < gates.Length; i++)
                gates[i].Open(1);
        }

        s_flowSum = 0;
        long allocated = LeastAllocatedByTwenty(Round);
        if (s_flowSum != 102 * 50)
            throw new InvalidOperationException($"{s_flowSum} flows ended");
        Assert.True(allocated < 1024, $"{allocated} bytes allocated by 1,000 detached flows whose boxes the ring had kept");
    }

    private static async RingTask CancelledAtOnce(CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        await Task.Yield();
    }

    private static async RingTask<int> CancelledAtOnceWithResult(CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        await Task.Yield();
        return 1;
    }

    // It said that it had failed: whoever tells a cancellation from a failure by the task's state logged an error
    [Fact]
    public async Task A_method_cancelled_before_its_first_await_is_cancelled()
    {
        var token = new CancellationToken(canceled: true);
        RingTask task = CancelledAtOnce(token);
        Assert.Equal((true, true, false), (task.IsCompleted, task.IsCanceled, task.IsFaulted));
        Assert.Equal(token, (await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await task)).CancellationToken);

        RingTask<int> withResult = CancelledAtOnceWithResult(token);
        Assert.Equal((true, true, false), (withResult.IsCompleted, withResult.IsCanceled, withResult.IsFaulted));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await withResult);

        RingTask failed = Throws(null);
        Assert.Equal((true, false, true), (failed.IsCompleted, failed.IsCanceled, failed.IsFaulted));
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await failed);
    }
}
