using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings;

/// <summary>
/// The builder of an async method of ring code that returns a <see cref="RingTask"/>, many flows of it in flight on one
/// thread: its box (the method's state, once it awaited something not done) is taken from the thread's own stock and given
/// back to the stock of the thread that reads its result, last given first, up to 256 a method and a ring (8 on another thread). The method
/// completes its caller in line, as <see cref="PoolingAsyncValueTaskMethodBuilder"/> does; the runtime's pool keeps one box
/// a thread and one a core for each method, which a ring that carries dozens of flows of the same method empties at once:
/// nearly every suspension of a request's methods allocated its box. <see cref="RingTask"/> names it: the compiler uses it
/// for every method that returns one, runtime async included.
/// </summary>
public struct RingMethodBuilder
{
    private RingMethodBuilder<VoidResult> _inner;

    /// <summary>For the compiler.</summary>
    public static RingMethodBuilder Create() => default;

    /// <summary>The method's task: done already if it completed without awaiting.</summary>
    public RingTask Task => new(_inner.Box is { } box ? new ValueTask(box, box.Version) : _inner.Exception is { } e ? EndedOn(e) : default);

    // The runtime's builder tells a cancellation from a failure: a method cancelled before its first await said that it had failed
    private static ValueTask EndedOn(Exception exception)
    {
        var ended = AsyncValueTaskMethodBuilder.Create();
        ended.SetException(exception);
        return ended.Task;
    }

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
/// The builder of an async method of ring code that returns a <see cref="RingTask{TResult}"/>: see
/// <see cref="RingMethodBuilder"/>.
/// </summary>
public struct RingMethodBuilder<TResult>
{
    internal RingMethodBox<TResult>? Box;
    internal Exception? Exception;
    private TResult _result;

    /// <summary>For the compiler.</summary>
    public static RingMethodBuilder<TResult> Create() => default;

    /// <summary>The method's task: done already if it completed without awaiting.</summary>
    public RingTask<TResult> Task => new(Box is { } box ? new ValueTask<TResult>(box, box.Version)
        : Exception is { } e ? EndedOn(e) : new ValueTask<TResult>(_result));

    private static ValueTask<TResult> EndedOn(Exception exception)
    {
        var ended = AsyncValueTaskMethodBuilder<TResult>.Create();
        ended.SetException(exception);
        return ended.Task;
    }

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

    public void SetResult(TResult result)
    {
        KeepStack();
        Core.SetResult(result);
    }

    public void SetException(Exception exception)
    {
        KeepStack();
        Core.SetException(exception);
    }

    // The caller goes on in line, from here: a long chain of methods that await each other ends in one stack. Near its end,
    // the caller is queued instead, as the runtime's own tasks do.
    private void KeepStack() => Core.RunContinuationsAsynchronously = !RuntimeHelpers.TryEnsureSufficientExecutionStack();

    // Read before the method completed, or a second time: the box is not given back, it is (or may be) in use
    private void ThrowUnlessCompleted(short token)
    {
        if (Core.GetStatus(token) == ValueTaskSourceStatus.Pending)
            throw new InvalidOperationException("The result of a RingTask is read once it has completed: await it.");
    }

    public TResult GetResult(short token)
    {
        ThrowUnlessCompleted(token);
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
        ThrowUnlessCompleted(token);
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

    // A caller that lives on a ring and awaits with its context: the runtime's core posts to that context, whatever thread
    // completes the method, and a post is an allocation and a turn of the loop. Kept here instead: the caller goes on in
    // line where the method completes on its own ring, with its context, and is posted to it otherwise.
    private Action<object?>? _continuation;
    private object? _state;
    private RingSynchronizationContext? _home;

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        if ((flags & ValueTaskSourceOnCompletedFlags.UseSchedulingContext) == 0
            || SynchronizationContext.Current is not RingSynchronizationContext home)
        {
            Core.OnCompleted(continuation, state, token, flags);
            return;
        }

        _ = Core.GetStatus(token); // a caller of before is refused here, before it takes the place of the one that waits
        if (_continuation is not null)
            throw new InvalidOperationException("A RingTask is awaited once.");
        _continuation = continuation;
        _state = state;
        _home = home;
        Core.OnCompleted(static s => ((RingMethodBox<TResult>)s!).ResumeHome(), this, token, flags & ~ValueTaskSourceOnCompletedFlags.UseSchedulingContext);
    }

    private void ResumeHome()
    {
        Action<object?> continuation = _continuation!;
        object? state = _state;
        RingSynchronizationContext home = _home!;
        _continuation = null; // first: the caller reads the result, and the box is another method's
        _state = null;
        _home = null;
        if (home.Ring.IsCurrent && ReferenceEquals(SynchronizationContext.Current, home))
            continuation(state);
        else
            home.Post(new SendOrPostCallback(continuation), state);
    }

    // Left by a caller that the runtime's core refused: another awaited without the context
    protected void ForgetCaller()
    {
        if (_continuation is not null)
            (_continuation, _state, _home) = (null, null, null);
    }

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

    /// <summary>
    /// Whose continuation it is: the box of the method, for one that returns a <see cref="RingTask"/> or a <see cref="RingFlow"/>. An awaiter is
    /// given its delegate, the same type for all of them: reports named the library, and the method that held a ring held the others too.
    /// </summary>
    public static object Of(object state) => state is Action { Target: IRingBox box } ? box : state;
}

/// <summary>
/// The boxes of one method that a thread keeps for its next calls: the last one given back first, whose memory the processor still has.
/// A ring keeps as many as its flows of that method in flight, <see cref="KeptByRing"/> at most. Another thread keeps a few: they may be hundreds, and a box goes to the one that reads the
/// result, whoever took it. With as many as a ring's, a hundred threads that had each read 256 results of one small method held 5.6 MB for as long as they lived. Flows that go from thread to thread
/// of the pool allocate no more than before.
/// </summary>
internal sealed class BoxStock<TBox>(int places) where TBox : class, IRingBox
{
    private const int KeptByRing = 256, KeptElsewhere = 8;

    [ThreadStatic]
    private static BoxStock<TBox>? t_own;

    private readonly TBox?[] _kept = new TBox?[places];
    private int _count;

    /// <summary>Null when this thread keeps none.</summary>
    public static TBox? Take()
    {
        if (t_own is not { _count: > 0 } own)
            return null;
        int last = --own._count;
        TBox? box = own._kept[last];
        own._kept[last] = null;
        return box;
    }

    /// <summary>One that nothing refers to any more, and that refers to nothing of its flow.</summary>
    public static void GiveBack(TBox box)
    {
        BoxStock<TBox> own = t_own ??= new BoxStock<TBox>(RingThread.Current is null ? KeptElsewhere : KeptByRing);
        if (own._count < own._kept.Length)
            own._kept[own._count++] = box;
    }
}

internal sealed class RingMethodBox<TResult, TStateMachine> : RingMethodBox<TResult>, IRingBox where TStateMachine : IAsyncStateMachine
{
    public TStateMachine StateMachine = default!;
    public ExecutionContext? Context;
    public readonly Action MoveNextAction;

    private RingMethodBox() => MoveNextAction = MoveNext;

    void IRingBox.RunStateMachine() => StateMachine.MoveNext();

    /// <summary>The thread's last box given back, or a new one.</summary>
    public static RingMethodBox<TResult, TStateMachine> Take() => BoxStock<RingMethodBox<TResult, TStateMachine>>.Take() ?? new();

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
        ForgetCaller();
        StateMachine = default!;
        Context = null;
        Core.Reset();
        BoxStock<RingMethodBox<TResult, TStateMachine>>.GiveBack(this);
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
    public TStateMachine StateMachine = default!;
    public ExecutionContext? Context;
    public readonly Action MoveNextAction;
    private int _endedOn; // the thread on which the flow ended, until its box went back (0: it has not)

    private RingFlowBox() => MoveNextAction = MoveNext;

    void IRingBox.RunStateMachine() => StateMachine.MoveNext();

    /// <summary>The thread's last box given back, or a new one.</summary>
    public static RingFlowBox<TStateMachine> Take() => BoxStock<RingFlowBox<TStateMachine>>.Take() ?? new();

    // The state machine still runs when it ends (SetResult is its last call): the box goes back after MoveNext returns
    public override void End() => _endedOn = Environment.CurrentManagedThreadId;

    private void MoveNext()
    {
        ExecutionContext? context = Context;
        if (context is null)
            StateMachine.MoveNext();
        else
            ExecutionContext.Run(context, RingBoxes.RunStateMachine, this);
        // Ended in this call, not in one that another thread runs already for the same box (the flow resumed there before
        // this call returned): both would give the box back, and two flows would share it
        if (_endedOn != Environment.CurrentManagedThreadId)
            return;
        _endedOn = 0;
        StateMachine = default!;
        Context = null;
        BoxStock<RingFlowBox<TStateMachine>>.GiveBack(this);
    }
}
