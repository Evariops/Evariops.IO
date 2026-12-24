using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// The context of the application's code that a socket's ring runs for it (Evariops.IO.Rings.Kestrel: a request). What the
/// code awaits brings it back to its ring, with the connection it answers and the caches it filled. It promises nothing
/// more: the code goes on on the thread pool, as without this context, when its ring takes none now (code held it lately, or
/// waits on it) or sleeps with few connections to serve, for waking it costs more than what the code would gain there (one
/// connection whose requests call another server: 138 us each, and not 123).
/// </summary>
/// <remarks>
/// The runtime tells this context when its code is about to block (a task's Result, a contended lock, a semaphore): the
/// ring then goes on serving its sockets, and the code that is waited for goes elsewhere (RingThread.ServeWhileBlocked).
/// </remarks>
internal sealed class RingRequestContext : SynchronizationContext
{
    public RingRequestContext(RingThread ring)
    {
        Ring = ring;
        SetWaitNotificationRequired();
    }

    public RingThread Ring { get; }

    public override void Post(SendOrPostCallback d, object? state)
    {
        if (Ring.IsCurrent)
            Ring.RunSoon(d, state, request: true);
        else if (!Ring.MayTakeCode || !Ring.ShouldServeOthers || !Ring.TryPost(new Posted(Ring, d, state)))
            ThreadPool.UnsafeQueueUserWorkItem(static s => s.d(s.state), (d, state), preferLocal: false);
    }

    /// <summary>Here: this context keeps nobody from running at the same time.</summary>
    public override void Send(SendOrPostCallback d, object? state) => d(state);

    public override SynchronizationContext CreateCopy() => this;

    public override int Wait(nint[] waitHandles, bool waitAll, int millisecondsTimeout)
    {
        SetSynchronizationContext(null); // the ring's own work below tells nobody
        try
        {
            bool any = !waitAll || waitHandles.Length == 1;
            return any && Ring.IsCurrent
                ? Ring.ServeWhileBlocked(waitHandles, millisecondsTimeout)
                : WaitHelper(waitHandles, waitAll, millisecondsTimeout);
        }
        finally
        {
            SetSynchronizationContext(this);
        }
    }

    /// <summary>
    /// Whether another thread may do the wait this one was just asked for: yes for the runtime's own locks and conditions (a
    /// lock, a task's Result, a SemaphoreSlim), which wait for a mere event. Not for a handle the application waits for
    /// itself: it may be a mutex, which belongs to the thread that got it, and a handle does not say what it is.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    public static bool WaitMayMove()
    {
        foreach (StackFrame frame in new StackTrace(fNeedFileInfo: false).GetFrames())
        {
            switch (DiagnosticMethodInfo.Create(frame)?.DeclaringTypeName)
            {
                case "Evariops.IO.Rings.RingRequestContext" or "Evariops.IO.Rings.RingThread" or "System.Threading.SynchronizationContext" or "System.Threading.WaitHandle":
                    continue;
                case "System.Threading.Monitor" or "System.Threading.Lock" or "System.Threading.Condition":
                    return true;
                default:
                    return false;
            }
        }

        return false;
    }

    /// <summary>The application's own wait, as the runtime would have done it: the index of what was signaled, or <see cref="TimedOut"/>.</summary>
    public static int WaitForAny(nint[] handles, int milliseconds) => WaitHelper(handles, waitAll: false, milliseconds);

    public const int TimedOut = 258; // WaitHandle.WaitTimeout

    private sealed class Posted(RingThread ring, SendOrPostCallback d, object? state) : RingWorkItem
    {
        public override void Execute() => ring.RunSoon(d, state, request: true);
    }
}
