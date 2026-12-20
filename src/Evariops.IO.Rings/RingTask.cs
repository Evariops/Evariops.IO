using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// What an async method of ring code returns, awaited by its caller: <c>async RingTask Method()</c>. Its builder,
/// <see cref="RingMethodBuilder"/>, is named on this type, so the compiler builds every such method with it, runtime async
/// included (.NET 11: the runtime implements a method that returns a <see cref="ValueTask"/> and ignores a builder named on
/// it): the method's box comes from its thread's stock and it completes its caller in line. Await it once, as a
/// <see cref="ValueTask"/>; <see cref="AsValueTask"/> gives one to code that needs it. A method nobody awaits returns a
/// <see cref="RingFlow"/>.
/// </summary>
[AsyncMethodBuilder(typeof(RingMethodBuilder))]
public readonly struct RingTask
{
    private readonly ValueTask _task;

    internal RingTask(ValueTask task) => _task = task;

    /// <summary>Whether the method has ended, whatever the way.</summary>
    public bool IsCompleted => _task.IsCompleted;

    /// <summary>Whether the method has ended without a failure.</summary>
    public bool IsCompletedSuccessfully => _task.IsCompletedSuccessfully;

    /// <summary>Whether the method has ended on an exception other than a cancellation.</summary>
    public bool IsFaulted => _task.IsFaulted;

    /// <summary>Whether the method has ended on a cancellation.</summary>
    public bool IsCanceled => _task.IsCanceled;

    /// <summary>For <c>await</c>.</summary>
    public ValueTaskAwaiter GetAwaiter() => _task.GetAwaiter();

    /// <summary>An awaitable whose continuation resumes on the captured context or not, as <see cref="ValueTask.ConfigureAwait"/>.</summary>
    /// <param name="continueOnCapturedContext">Whether to resume on the context captured at the await.</param>
    public ConfiguredValueTaskAwaitable ConfigureAwait(bool continueOnCapturedContext) => _task.ConfigureAwait(continueOnCapturedContext);

    /// <summary>The method's task as a <see cref="ValueTask"/>, to await or pass on once, in place of this one.</summary>
    public ValueTask AsValueTask() => _task;
}

/// <summary>
/// What an async method of ring code returns with a result, awaited by its caller: <c>async RingTask&lt;int&gt; Method()</c>.
/// See <see cref="RingTask"/>; its builder is <see cref="RingMethodBuilder{TResult}"/>.
/// </summary>
/// <typeparam name="TResult">The method's result.</typeparam>
[AsyncMethodBuilder(typeof(RingMethodBuilder<>))]
public readonly struct RingTask<TResult>
{
    private readonly ValueTask<TResult> _task;

    internal RingTask(ValueTask<TResult> task) => _task = task;

    /// <summary>Whether the method has ended, whatever the way.</summary>
    public bool IsCompleted => _task.IsCompleted;

    /// <summary>Whether the method has ended with its result.</summary>
    public bool IsCompletedSuccessfully => _task.IsCompletedSuccessfully;

    /// <summary>Whether the method has ended on an exception other than a cancellation.</summary>
    public bool IsFaulted => _task.IsFaulted;

    /// <summary>Whether the method has ended on a cancellation.</summary>
    public bool IsCanceled => _task.IsCanceled;

    /// <summary>For <c>await</c>.</summary>
    public ValueTaskAwaiter<TResult> GetAwaiter() => _task.GetAwaiter();

    /// <summary>An awaitable whose continuation resumes on the captured context or not, as <see cref="ValueTask{TResult}.ConfigureAwait"/>.</summary>
    /// <param name="continueOnCapturedContext">Whether to resume on the context captured at the await.</param>
    public ConfiguredValueTaskAwaitable<TResult> ConfigureAwait(bool continueOnCapturedContext) => _task.ConfigureAwait(continueOnCapturedContext);

    /// <summary>The method's task as a <see cref="ValueTask{TResult}"/>, to await or pass on once, in place of this one.</summary>
    public ValueTask<TResult> AsValueTask() => _task;
}
