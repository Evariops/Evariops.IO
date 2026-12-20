using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings;

/// <summary>
/// The builder of an async method that returns a <see cref="ValueTask"/> and runs as ring code, many flows of it in flight on
/// one thread: its box (the method's state, once it awaited something not done) is taken from the thread's own stock and
/// given back to the stock of the thread that reads its result, last given first, up to 256 a method and a thread. The
/// method completes its caller in line, as <see cref="PoolingAsyncValueTaskMethodBuilder"/> does; the runtime's pool keeps
/// one box a thread and one a core for each method, which a ring that carries dozens of flows of the same method empties at
/// once: nearly every suspension of a request's methods allocated its box. Name it on the method:
/// <c>[AsyncMethodBuilder(typeof(RingMethodBuilder))]</c>. Under runtime async (.NET 11,
/// <c>&lt;Features&gt;runtime-async=on&lt;/Features&gt;</c>) the compiler leaves such a method to the runtime and never
/// calls this builder: no box from the thread's stock, no completion in line. A <see cref="RingFlow"/> method keeps its
/// builder.
/// </summary>
public struct RingMethodBuilder
{
    private RingMethodBuilder<VoidResult> _inner;

    /// <summary>For the compiler.</summary>
    public static RingMethodBuilder Create() => default;

    /// <summary>The method's task: done already if it completed without awaiting.</summary>
    public ValueTask Task => _inner.Box is { } box ? new ValueTask(box, box.Version) : _inner.Exception is { } e ? ValueTask.FromException(e) : default;

    /// <summary>For the compiler.</summary>
    public void Start<TStateMachine>(ref TStateMachine stateMachine) where TStateMachine : IAsyncStateMachine =>
        _inner.Start(ref stateMachine);

    /// <summary>For the compiler.</summary>
    public void SetStateMachine(IAsyncStateMachine stateMachine)
    {
    }

    /// <summary>For the compiler.</summary>
    public void SetResult() => _inner.SetResult(default);

    /// <summary>For the compiler.</summary>
    public void SetException(Exception exception) => _inner.SetException(exception);

    /// <summary>For the compiler.</summary>
    public void AwaitOnCompleted<TAwaiter, TStateMachine>(ref TAwaiter awaiter, ref TStateMachine stateMachine)
        where TAwaiter : INotifyCompletion where TStateMachine : IAsyncStateMachine =>
        _inner.AwaitOnCompleted(ref awaiter, ref stateMachine);

    /// <summary>For the compiler.</summary>
    public void AwaitUnsafeOnCompleted<TAwaiter, TStateMachine>(ref TAwaiter awaiter, ref TStateMachine stateMachine)
        where TAwaiter : ICriticalNotifyCompletion where TStateMachine : IAsyncStateMachine =>
        _inner.AwaitUnsafeOnCompleted(ref awaiter, ref stateMachine);
}

/// <summary>
/// The builder of an async method that returns a <see cref="ValueTask{TResult}"/> and runs as ring code: see
/// <see cref="RingMethodBuilder"/>. <c>[AsyncMethodBuilder(typeof(RingMethodBuilder&lt;&gt;))]</c>.
/// </summary>
public struct RingMethodBuilder<TResult>
{
    internal RingMethodBox<TResult>? Box;
    internal Exception? Exception;
    private TResult _result;

    /// <summary>For the compiler.</summary>
    public static RingMethodBuilder<TResult> Create() => default;

    /// <summary>The method's task: done already if it completed without awaiting.</summary>
    public ValueTask<TResult> Task => Box is { } box ? new ValueTask<TResult>(box, box.Version)
        : Exception is { } e ? ValueTask.FromException<TResult>(e) : new ValueTask<TResult>(_result);

    /// <summary>For the compiler: the method runs until its first await that is not done, as any async method's does.</summary>
    public void Start<TStateMachine>(ref TStateMachine stateMachine) where TStateMachine : IAsyncStateMachine =>
        AsyncValueTaskMethodBuilder<TResult>.Create().Start(ref stateMachine); // the runtime's start: its contexts restored

    /// <summary>For the compiler.</summary>
    public void SetStateMachine(IAsyncStateMachine stateMachine)
    {
    }

    /// <summary>For the compiler.</summary>
    public void SetResult(TResult result)
    {
        if (Box is { } box)
            box.SetResult(result);
        else
            _result = result;
    }

    /// <summary>For the compiler.</summary>
    public void SetException(Exception exception)
    {
        if (Box is { } box)
            box.SetException(exception);
        else
            Exception = exception;
    }

    /// <summary>For the compiler.</summary>
    public void AwaitOnCompleted<TAwaiter, TStateMachine>(ref TAwaiter awaiter, ref TStateMachine stateMachine)
        where TAwaiter : INotifyCompletion where TStateMachine : IAsyncStateMachine =>
        awaiter.OnCompleted(BoxOf(ref stateMachine).MoveNextAction);

    /// <summary>For the compiler.</summary>
    public void AwaitUnsafeOnCompleted<TAwaiter, TStateMachine>(ref TAwaiter awaiter, ref TStateMachine stateMachine)
        where TAwaiter : ICriticalNotifyCompletion where TStateMachine : IAsyncStateMachine =>
        awaiter.UnsafeOnCompleted(BoxOf(ref stateMachine).MoveNextAction);

    // The box, taken at the first await that is not done: set in the method's own builder before the state machine is copied
    // into it, so that the copy and the caller's task both name it. Each await carries the flow's execution context.
    private RingMethodBox<TResult, TStateMachine> BoxOf<TStateMachine>(ref TStateMachine stateMachine) where TStateMachine : IAsyncStateMachine
    {
        ExecutionContext? context = ExecutionContext.Capture();
        if (Box is RingMethodBox<TResult, TStateMachine> box)
        {
            box.Context = context;
            return box;
        }

        box = RingMethodBox<TResult, TStateMachine>.Take();
        Box = box;
        box.StateMachine = stateMachine;
        box.Context = context;
        return box;
    }
}

/// <summary>What a method that returns a <see cref="ValueTask"/> completes with: nothing.</summary>
internal readonly struct VoidResult;

/// <summary>A method's box: its result, read once by its caller, after which it goes back to the stock of the thread that read it.</summary>
internal abstract class RingMethodBox<TResult> : IValueTaskSource<TResult>, IValueTaskSource
{
    protected ManualResetValueTaskSourceCore<TResult> Core; // its continuation run in line where the method completes

    public short Version => Core.Version;

    public void SetResult(TResult result) => Core.SetResult(result);

    public void SetException(Exception exception) => Core.SetException(exception);

    public TResult GetResult(short token)
    {
        try
        {
            return Core.GetResult(token);
        }
        finally
        {
            GiveBack();
        }
    }

    void IValueTaskSource.GetResult(short token)
    {
        try
        {
            Core.GetResult(token);
        }
        finally
        {
            GiveBack();
        }
    }

    public ValueTaskSourceStatus GetStatus(short token) => Core.GetStatus(token);

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        Core.OnCompleted(continuation, state, token, flags);

    protected abstract void GiveBack();
}

/// <summary>
/// A box whose state machine runs under a captured <see cref="ExecutionContext"/>: one callback for every box. A static
/// callback of each generic box was a static constructor and a closure class per async method, which ReadyToRun leaves
/// to the JIT: 24 methods compiled at the first read of an object's data, in the middle of its first requests (a node's
/// first GETs, 7 to 16 ms).
/// </summary>
internal interface IRingBox
{
    void RunStateMachine();
}

internal static class RingBoxes
{
    public static readonly ContextCallback RunStateMachine = static box => ((IRingBox)box!).RunStateMachine();
}

internal sealed class RingMethodBox<TResult, TStateMachine> : RingMethodBox<TResult>, IRingBox where TStateMachine : IAsyncStateMachine
{
    private const int Kept = 256; // a thread's boxes of one method: as many as its flows of it in flight, at most

    [ThreadStatic]
    private static RingMethodBox<TResult, TStateMachine>?[]? t_kept;

    [ThreadStatic]
    private static int t_count;

    public TStateMachine StateMachine = default!;
    public ExecutionContext? Context;
    public readonly Action MoveNextAction;

    private RingMethodBox() => MoveNextAction = MoveNext;

    void IRingBox.RunStateMachine() => StateMachine.MoveNext();

    /// <summary>The thread's last box given back, or a new one.</summary>
    public static RingMethodBox<TResult, TStateMachine> Take()
    {
        if (t_kept is { } kept && t_count > 0)
        {
            int last = --t_count;
            RingMethodBox<TResult, TStateMachine> box = kept[last]!;
            kept[last] = null;
            return box;
        }

        return new RingMethodBox<TResult, TStateMachine>();
    }

    private void MoveNext()
    {
        ExecutionContext? context = Context;
        if (context is null)
            StateMachine.MoveNext();
        else
            ExecutionContext.Run(context, RingBoxes.RunStateMachine, this);
    }

    // Its result read: cleared (nothing of the flow kept alive by the stock), its version moved on, kept by this thread
    protected override void GiveBack()
    {
        StateMachine = default!;
        Context = null;
        Core.Reset();
        RingMethodBox<TResult, TStateMachine>?[] kept = t_kept ??= new RingMethodBox<TResult, TStateMachine>?[Kept];
        if (t_count < kept.Length)
            kept[t_count++] = this;
    }
}

/// <summary>
/// What an async method of ring code returns when nobody awaits it (a flow started and left to itself: a read that answers
/// its request when it ends): its box goes back to its thread's stock as soon as it ends, where a <see cref="ValueTask"/>
/// nobody reads kept it for the collector. Such a method handles its failures itself: one that escapes stops the process,
/// as from an <c>async void</c> method.
/// </summary>
[AsyncMethodBuilder(typeof(RingFlowBuilder))]
public readonly struct RingFlow;

/// <summary>The builder of <see cref="RingFlow"/> methods: <see cref="RingMethodBuilder"/>'s, the box given back at the end.</summary>
public struct RingFlowBuilder
{
    private RingFlowBox? _box;

    /// <summary>For the compiler.</summary>
    public static RingFlowBuilder Create() => default;

    /// <summary>For the compiler: nothing to wait for.</summary>
    public RingFlow Task => default;

    /// <summary>For the compiler.</summary>
    public void Start<TStateMachine>(ref TStateMachine stateMachine) where TStateMachine : IAsyncStateMachine =>
        AsyncValueTaskMethodBuilder.Create().Start(ref stateMachine);

    /// <summary>For the compiler.</summary>
    public void SetStateMachine(IAsyncStateMachine stateMachine)
    {
    }

    /// <summary>For the compiler: the flow ended; its box, if it took one, goes back.</summary>
    public void SetResult() => _box?.End();

    /// <summary>For the compiler: a failure the flow did not handle stops the process, as an async void method's does.</summary>
    public void SetException(Exception exception)
    {
        _box?.End();
        var failure = System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(exception);
        ThreadPool.UnsafeQueueUserWorkItem(static f => f.Throw(), failure, preferLocal: false);
    }

    /// <summary>For the compiler.</summary>
    public void AwaitOnCompleted<TAwaiter, TStateMachine>(ref TAwaiter awaiter, ref TStateMachine stateMachine)
        where TAwaiter : INotifyCompletion where TStateMachine : IAsyncStateMachine =>
        awaiter.OnCompleted(BoxOf(ref stateMachine).MoveNextAction);

    /// <summary>For the compiler.</summary>
    public void AwaitUnsafeOnCompleted<TAwaiter, TStateMachine>(ref TAwaiter awaiter, ref TStateMachine stateMachine)
        where TAwaiter : ICriticalNotifyCompletion where TStateMachine : IAsyncStateMachine =>
        awaiter.UnsafeOnCompleted(BoxOf(ref stateMachine).MoveNextAction);

    private RingFlowBox<TStateMachine> BoxOf<TStateMachine>(ref TStateMachine stateMachine) where TStateMachine : IAsyncStateMachine
    {
        ExecutionContext? context = ExecutionContext.Capture();
        if (_box is RingFlowBox<TStateMachine> box)
        {
            box.Context = context;
            return box;
        }

        box = RingFlowBox<TStateMachine>.Take();
        _box = box;
        box.StateMachine = stateMachine;
        box.Context = context;
        return box;
    }
}

internal abstract class RingFlowBox
{
    /// <summary>The flow ended, in its box's own MoveNext: the box goes back once that call returns.</summary>
    public abstract void End();
}

internal sealed class RingFlowBox<TStateMachine> : RingFlowBox, IRingBox where TStateMachine : IAsyncStateMachine
{
    private const int Kept = 256;

    [ThreadStatic]
    private static RingFlowBox<TStateMachine>?[]? t_kept;

    [ThreadStatic]
    private static int t_count;

    public TStateMachine StateMachine = default!;
    public ExecutionContext? Context;
    public readonly Action MoveNextAction;
    private bool _ended;

    private RingFlowBox() => MoveNextAction = MoveNext;

    void IRingBox.RunStateMachine() => StateMachine.MoveNext();

    public static RingFlowBox<TStateMachine> Take()
    {
        if (t_kept is { } kept && t_count > 0)
        {
            int last = --t_count;
            RingFlowBox<TStateMachine> box = kept[last]!;
            kept[last] = null;
            return box;
        }

        return new RingFlowBox<TStateMachine>();
    }

    // The state machine still runs when it ends (SetResult is its last call): the box goes back after MoveNext returns
    public override void End() => _ended = true;

    private void MoveNext()
    {
        ExecutionContext? context = Context;
        if (context is null)
            StateMachine.MoveNext();
        else
            ExecutionContext.Run(context, RingBoxes.RunStateMachine, this);
        if (!_ended)
            return;
        _ended = false;
        StateMachine = default!;
        Context = null;
        RingFlowBox<TStateMachine>?[] kept = t_kept ??= new RingFlowBox<TStateMachine>?[Kept];
        if (t_count < kept.Length)
            kept[t_count++] = this;
    }
}
