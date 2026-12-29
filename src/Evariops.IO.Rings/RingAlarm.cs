using System.Diagnostics;

namespace Evariops.IO.Rings;

/// <summary>
/// A one-shot alarm on a ring: its action runs once, on the ring's thread and as the ring's code, when its time has come,
/// unless it was cancelled first. Made for the timers a request arms and nearly always drops, such as a hedge that starts one
/// more read when the others are late: set on the calling thread's ring, it costs the alarm and its place in the ring's heap,
/// without a lock, a system call, a task or a thread woken, and a ring asleep wakes at its time. Cancelled on its ring, it
/// leaves the heap at once; cancelled from another thread, it stays there until its time, when the ring drops it (a ring
/// asleep then wakes for nothing). Its action runs without the setter's <see cref="ExecutionContext"/>, as a callback posted
/// to the ring's context does; an exception that escapes it stops the process, as one that escapes such a callback does. An
/// alarm of a ring that stops never runs.
/// </summary>
public sealed class RingAlarm : IDisposable
{
    private const int Armed = 0, Fired = 1, Cancelled = 2;

    private readonly RingThread _ring;
    private Action<object?>? _action;
    private object? _state;
    private int _status;

    /// <summary>Its action is the library's own: it runs even while a piece of the application's code blocks on the ring.</summary>
    internal bool OfTheLibrary;

    /// <summary>Its time, in <see cref="Stopwatch"/> ticks.</summary>
    internal readonly long Deadline;

    /// <summary>Its place in its ring's heap, -1 out of it: the ring thread's alone.</summary>
    internal int HeapIndex = -1;

    private RingAlarm(RingThread ring, long deadline, Action<object?> action, object? state)
    {
        _ring = ring;
        Deadline = deadline;
        _action = action;
        _state = state;
    }

    private static readonly double s_ticksPerTimeSpanTick = (double)Stopwatch.Frequency / TimeSpan.TicksPerSecond;

    /// <summary>
    /// Sets an alarm on the ring where the calling code lives (<see cref="RingPool.Run(Func{ValueTask})"/>, a request that a ring serves):
    /// <paramref name="action"/> runs there with <paramref name="state"/> once <paramref name="after"/> has passed. Null anywhere
    /// else, for the caller to arm a timer of its own. Ordinary code gets null always, on whatever thread it was resumed: a ring
    /// that serves everybody runs no code that it cannot hand over.
    /// </summary>
    public static RingAlarm? TrySet(TimeSpan after, Action<object?> action, object? state = null) =>
        RingThread.Current is { IsCodeRing: false } ? null : TrySetHere(after, action, state);

    /// <summary>As <see cref="TrySet"/>, for the library: on any ring.</summary>
    internal static RingAlarm? TrySetHere(TimeSpan after, Action<object?> action, object? state)
    {
        ArgumentNullException.ThrowIfNull(action);
        ArgumentOutOfRangeException.ThrowIfLessThan(after, TimeSpan.Zero);
        RingThread? ring = RingThread.Current;
        if (ring is null)
            return null;
        long ticks = (long)Math.Min(after.Ticks * s_ticksPerTimeSpanTick, long.MaxValue / 4); // TimeSpan.MaxValue: never, in effect
        var alarm = new RingAlarm(ring, Stopwatch.GetTimestamp() + ticks, action, state);
        ring.Arm(alarm);
        return alarm;
    }

    /// <summary>
    /// Any thread: cancels the alarm. True when it will not run; false when it ran or runs already, or was cancelled before.
    /// </summary>
    public bool Cancel()
    {
        if (Interlocked.CompareExchange(ref _status, Cancelled, Armed) != Armed)
            return false;
        _action = null; // the ring reads them only once it has taken the alarm, which it no longer can
        _state = null;
        if (_ring.IsCurrent)
            _ring.Disarm(this);
        return true;
    }

    /// <summary>Cancels the alarm (<see cref="Cancel"/>).</summary>
    public void Dispose() => Cancel();

    internal bool IsCancelled => Volatile.Read(ref _status) == Cancelled;

    /// <summary>Ring thread, its time come and the alarm out of the heap: runs it unless it was cancelled; whether it ran.</summary>
    internal bool Fire(RingThread ring)
    {
        if (Interlocked.CompareExchange(ref _status, Fired, Armed) != Armed)
            return false;
        Action<object?> action = _action!;
        object? state = _state;
        _action = null;
        _state = null;
        RingThread.OuterPiece outer = ring.EnterCode(action); // a code ring times the application's code (RingThread.Held)
        action(state);
        ring.LeaveCode(outer);
        return true;
    }

    /// <summary>As <see cref="Fire"/>, for the library's own, from inside a piece of the application's code: that one is timed.</summary>
    internal void FireBare()
    {
        if (Interlocked.CompareExchange(ref _status, Fired, Armed) == Armed)
            _action!(_state);
    }
}
