using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings.Tests;

/// <summary>The builder of ring code's async methods (<see cref="RingMethodBuilder"/>): results, failures, context, and boxes kept per thread.</summary>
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

    [AsyncMethodBuilder(typeof(RingMethodBuilder<>))]
    private static async ValueTask<int> Twice(Gate? gate, int value)
    {
        int v = gate is null ? value : await gate.Wait().ConfigureAwait(false);
        return v * 2;
    }

    [AsyncMethodBuilder(typeof(RingMethodBuilder))]
    private static async ValueTask Throws(Gate? gate)
    {
        if (gate is not null)
            await gate.Wait().ConfigureAwait(false);
        throw new InvalidOperationException("thrown");
    }

    private static readonly AsyncLocal<string?> Local = new();

    [AsyncMethodBuilder(typeof(RingMethodBuilder<>))]
    private static async ValueTask<string?> LocalAfter(Gate gate)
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

    [Fact(Skip = RuntimeAsync.NoBuilder)]
    public Task A_thread_takes_back_the_boxes_it_gave_back_even_with_many_flows_in_flight() => Task.Run(TakesBack);

    private static void TakesBack()
    {
        // Fifty flows of one method in flight on this thread, then their results read: their boxes kept by the thread, and
        // the next fifty allocate none (the runtime's pooled builder keeps one a thread and one a core)
        var gates = Enumerable.Range(0, 50).Select(_ => new Gate()).ToArray();
        var flows = new ValueTask<int>[gates.Length];
        void Round()
        {
            for (int i = 0; i < gates.Length; i++)
                flows[i] = Twice(gates[i], 0);
            for (int i = 0; i < gates.Length; i++)
                gates[i].Open(i);
            for (int i = 0; i < gates.Length; i++)
            {
                if (flows[i].Result != 2 * i) // completed: read once, as an await would (an assertion of the runner's allocates)
                    throw new InvalidOperationException($"flow {i}: {flows[i]}");
            }
        }

        Round();
        Round();
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int r = 0; r < 20; r++)
            Round();
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.True(allocated < 1024, $"{allocated} bytes allocated by 1,000 suspensions whose boxes the thread had kept");
    }

    private static int s_flowSum;

    [Fact]
    public void Under_runtime_async_a_ValueTask_method_is_the_runtimes_and_a_RingFlow_keeps_its_builder()
    {
        MethodInfo twice = typeof(RingMethodBuilderTests).GetMethod(nameof(Twice), BindingFlags.NonPublic | BindingFlags.Static)!;
        MethodInfo detached = typeof(RingMethodBuilderTests).GetMethod(nameof(Detached), BindingFlags.NonPublic | BindingFlags.Static)!;
        // A RingFlow is a task type of the library: the compiler always builds its method with RingFlowBuilder
        Assert.NotNull(detached.GetCustomAttribute<AsyncStateMachineAttribute>());
#if RUNTIME_ASYNC && NET11_0_OR_GREATER
        // Runtime async (.NET 11, opt-in): the compiler leaves a ValueTask method to the runtime despite its
        // [AsyncMethodBuilder], so no RingMethodBuilder box and no completion in line (the guard flips the day it honors it)
        Assert.True(twice.GetCustomAttribute<AsyncStateMachineAttribute>() is null, "a state machine under runtime async: the builder is honored now");
#else
        Assert.NotNull(twice.GetCustomAttribute<AsyncStateMachineAttribute>());
#endif
    }

    private static async RingFlow Detached(Gate gate)
    {
        int got = await gate.Wait().ConfigureAwait(false); // read the sum after the await, not before it
        s_flowSum += got;
    }

    [Fact]
    public Task A_detached_flow_gives_its_box_back_when_it_ends() => Task.Run(() =>
    {
        // Nobody awaits a RingFlow: its box goes back as it ends, and the next flows of the thread allocate none
        var gates = Enumerable.Range(0, 50).Select(_ => new Gate()).ToArray();
        void Round()
        {
            foreach (var g in gates)
                _ = Detached(g);
            for (int i = 0; i < gates.Length; i++)
                gates[i].Open(1);
        }

        s_flowSum = 0;
        Round();
        Round();
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int r = 0; r < 20; r++)
            Round();
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        if (s_flowSum != 22 * 50)
            throw new InvalidOperationException($"{s_flowSum} flows ended");
        Assert.True(allocated < 1024, $"{allocated} bytes allocated by 1,000 detached flows whose boxes the thread had kept");
    });
}
