using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// A thread of the library that runs the application's code (a ring, a drainer), and what it is between two pieces of that
/// code: its name, its priority, its background state, its ExecutionContext and its SynchronizationContext. A piece that
/// changed them must not hand them to the next caller's: <see cref="AfterCode"/> is the one way out of the application's
/// code. Used by that thread only.
/// </summary>
/// <remarks>
/// The runtime raises a flag on a thread when any of the first three is set, for the thread pool, which resets its workers after
/// each work item the same way (Thread.ResetThreadPoolThread): reading it is one load per piece of code. A runtime without
/// that field: a ring compares the three at its regulation instead (every 64 turns and after each sleep).
/// </remarks>
internal sealed class OwnThread
{
    private static readonly bool s_seesChanges = SeesChanges();

    private readonly Thread _thread = Thread.CurrentThread;
    private readonly string? _name;
    private readonly ThreadPriority _priority;
    private readonly SynchronizationContext? _synchronization;
    private readonly ExecutionContext _context = ExecutionContext.Capture()!; // the default one: these threads start without their creator's

    /// <summary>The thread that calls, as it is now, and as it will be put back.</summary>
    public OwnThread(SynchronizationContext? synchronization)
    {
        _name = _thread.Name;
        _priority = _thread.Priority;
        _synchronization = synchronization;
        SynchronizationContext.SetSynchronizationContext(synchronization);
    }

    /// <summary>After a piece of the application's code: puts back what it changed on the thread.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void AfterCode()
    {
        if (s_seesChanges && MayNeedReset(_thread))
            Reset();
        ExecutionContext.Restore(_context);
        SynchronizationContext.SetSynchronizationContext(_synchronization);
    }

    /// <summary>A piece of code inside another one returned: the contexts are those the outer one had.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    public static void AfterInnerCode(ExecutionContext? context, SynchronizationContext? synchronization)
    {
        if (context is not null) // null: its flow is suppressed there, and cannot be put back whole
            ExecutionContext.Restore(context);
        SynchronizationContext.SetSynchronizationContext(synchronization);
    }

    /// <summary>On a runtime whose flag it cannot read: compares what code could have changed.</summary>
    public void Check()
    {
        if (!s_seesChanges && (!ReferenceEquals(_thread.Name, _name) || !_thread.IsBackground || _thread.Priority != _priority))
            Reset();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Reset()
    {
        if (!ReferenceEquals(_thread.Name, _name))
            _thread.Name = _name;
        if (!_thread.IsBackground)
            _thread.IsBackground = true;
        if (_thread.Priority != _priority)
            _thread.Priority = _priority;
        if (s_seesChanges)
            MayNeedReset(_thread) = false; // last: the setters raise it again
    }

    /// <summary>Tests: whether this runtime has the flag (otherwise the slower check at each regulation applies).</summary>
    internal static bool ReadsChangeFlag => s_seesChanges;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_mayNeedResetForThreadPool")]
    private static extern ref bool MayNeedReset(Thread thread);

    private static bool SeesChanges()
    {
        try
        {
            _ = MayNeedReset(Thread.CurrentThread);
            return true;
        }
        catch (MissingFieldException)
        {
            return false;
        }
    }
}
