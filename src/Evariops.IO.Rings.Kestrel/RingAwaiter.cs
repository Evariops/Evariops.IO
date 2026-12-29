using System.Runtime.Versioning;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings.Kestrel;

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
        ring.RunStreamCode(continuation, state, requests, request);
    }

    /// <summary>A thread of the pool: it goes on here, in the context it flows if it flows one, and the turn of its connection begins.</summary>
    public void RunOnPool()
    {
        Action<object?> continuation = _continuation!;
        object? state = _state;
        ExecutionContext? context = _context;
        _continuation = null;
        _state = null;
        _context = null;
        PoolTurn.Begin();
        if (context is null)
            continuation(state);
        else
            ExecutionContext.Run(context, static s =>
            {
                var (continuation, state) = ((Action<object?>, object?))s!;
                continuation(state);
            }, (continuation, state));
        PoolTurn.End();
    }
}
