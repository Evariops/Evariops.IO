using System.Runtime.Versioning;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// Who waits for a connection's bytes, for room to write, or for the next connection, and how it goes on: right here on the ring that
/// has it, or on the thread pool. One at a time; whoever took the mark of the wait calls, and no one else.
/// </summary>
[SupportedOSPlatform("linux")]
internal struct RingAwaiter
{
    private Action<object?>? _continuation;
    private object? _state;
    private ExecutionContext? _context;

    public readonly bool IsSet => _continuation is not null;

    public void Set(Action<object?> continuation, object? state, ValueTaskSourceOnCompletedFlags flags)
    {
        _state = state;
        _context = (flags & ValueTaskSourceOnCompletedFlags.FlowExecutionContext) != 0 ? ExecutionContext.Capture() : null;
        _continuation = continuation;
    }

    /// <summary>Whether it may go on here: on the ring's thread, while the ring takes such code, and without a context to flow.</summary>
    public readonly bool MayRunOn(RingThread ring) => _context is null && ring.IsCurrent && ring.TakesStreamCode;

    /// <summary>Ring thread: it goes on once the ring has handled its batch.</summary>
    public void RunOn(RingThread ring, RingRequestContext? requests, bool request)
    {
        Action<object?> continuation = _continuation!;
        object? state = _state;
        _continuation = null;
        _state = null;
        ring.RunSoon(continuation, state, requests, request);
    }

    [ThreadStatic]
    private static object? t_refused;
    private static bool s_refused; // whether any was

    /// <summary>
    /// A second wait, where there is room for one: two flushes or two reads at once, which are a mistake. Nobody can catch an exception where a wait begins: it would be thrown on the thread pool, and end the process. So
    /// whoever waits goes on, on a thread of the pool, and is told as they ask for the result.
    /// </summary>
    /// <param name="source">What is waited for, which asks <see cref="IsRefused"/>.</param>
    /// <param name="continuation">Of that second wait.</param>
    /// <param name="state">Its state.</param>
    public static void Refuse(object source, Action<object?> continuation, object? state)
    {
        Volatile.Write(ref s_refused, true);
        System.Threading.ThreadPool.UnsafeQueueUserWorkItem(static r =>
        {
            RaceWindow.At(RaceWindow.WaitRefused);
            t_refused = r.source;
            try
            {
                r.continuation(r.state);
            }
            finally
            {
                t_refused = null;
            }
        }, (source, continuation, state), preferLocal: false);
    }

    /// <summary>Whether the wait whose result is asked for, on this thread, is one that was refused. Said once.</summary>
    public static bool IsRefused(object source)
    {
        if (!s_refused || t_refused != source)
            return false;
        t_refused = null;
        return true;
    }

    /// <summary>A thread of the pool: it goes on here, in the context it flows if it flows one.</summary>
    public void RunOnPool()
    {
        Action<object?> continuation = _continuation!;
        object? state = _state;
        ExecutionContext? context = _context;
        _continuation = null;
        _state = null;
        _context = null;
        if (context is null)
            continuation(state);
        else
            ExecutionContext.Run(context, static s =>
            {
                var (continuation, state) = ((Action<object?>, object?))s!;
                continuation(state);
            }, (continuation, state));
    }
}
