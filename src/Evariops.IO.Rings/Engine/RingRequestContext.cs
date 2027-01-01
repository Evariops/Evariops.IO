using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// The context of the application's code that a socket's ring runs for it (Evariops.IO.Rings.Kestrel: the requests of a
/// connection). What the code awaits brings it back to its ring, with the connection it answers and the caches it filled. It
/// promises nothing more: the code goes on on the thread pool, as without this context, when its ring takes none now (code held it
/// lately, or waits on it) or sleeps with few connections to serve, for waking it costs more than what the code would gain
/// there (one connection whose requests call another server: 138 us each, and not 123); and when it comes back again and again.
/// </summary>
/// <remarks>
/// The runtime tells this context when its code is about to block (a task's Result, a contended lock, a semaphore): the
/// ring then goes on serving its sockets, and the code that is waited for goes elsewhere (RingThread.ServeWhileBlocked).
/// </remarks>
internal sealed class RingRequestContext : SynchronizationContext
{
    // Each return from another thread costs a post, and a wake-up when the ring sleeps. The first one is worth it: a timer's 256
    // requests took 32 % less of the processors than on the sockets, and 20 % less without. The next ones are not: a response in fifty
    // pieces that come from the thread pool was three times slower than on the sockets. Code that came back once stays there, until
    // its connection has something for it: the next request, or message of a WebSocket, or piece of a body.
    private const int Returns = 1;

    // And code that will not stay on the ring had better not begin there. What the connection brought last tells: when two of three
    // left it, the next sixteen go to the thread pool, then one shows whether it is still so. A single one tells nothing: where one
    // request in fifty is of that kind, the other forty-nine would lose half of what the ring gives them.
    private const int Suspect = 2, Convicted = 3; // what one of them adds, up to where; each of the others takes one back
    private const int Away = 16;

    private static readonly Task s_begun = new TaskCompletionSource().Task; // of a request that did not return its task yet

    private volatile RingThread _ring;

    // Counts of what is likely, for one connection: the pieces of a request that run side by side may lose one
    private readonly int _returns; // how often its code may come back; 0 for code whose connection is not known
    private int _returned;         // since the connection last had something for it
    private int _suspicion;
    private int _away;             // how much of what the connection brings goes to the thread pool
    private Task? _request;        // what is being served, or was

    /// <param name="ring">Where the code runs.</param>
    /// <param name="ofConnection">Whether it is the context of one connection, or of the code of any.</param>
    public RingRequestContext(RingThread ring, bool ofConnection)
    {
        _ring = ring;
        _returns = ofConnection ? Returns : 0;
        SetWaitNotificationRequired();
    }

    /// <summary>Where the connection lives, and its code comes back to: another ring once it moved. Read once for each use.</summary>
    public RingThread Ring
    {
        get => _ring;
        set => _ring = value;
    }

    /// <summary>The connection, if it may go to live on another ring.</summary>
    public IMovesBetweenRings? Connection { get; init; }

    // ---- The requests of a connection, one after the other -------------------------------------------------

    /// <summary>What the server serves the connection with: tells it from the others for less than a look at the features of a request.</summary>
    public object? Server { get; set; }

    /// <summary>The same if what the connection waits for is its next request; null while it serves one, whose code has other things to look at.</summary>
    public object? ServerOfNext => _request is null ? Server : null;

    /// <summary>The same while it serves a request (any thread: approximate).</summary>
    public object? ServerOfRequest => _request is null ? null : Server;

    /// <summary>A request begins, on any thread. Said before it does: it may already wait for the connection, elsewhere, when it returns its task.</summary>
    public void Begin() => _request = s_begun;

    /// <summary>What the request that began returned; null once it is over.</summary>
    public void Follow(Task? request)
    {
        _request = request;
        if (request is null)
            _marked = null; // nothing keeps the values of a request that is over
    }

    /// <summary>Whoever is about to wait for the connection: whether it is a request, rather than its server.</summary>
    public bool IsServing()
    {
        if (_request is not { } request)
            return false;
        if (!request.IsCompleted)
            return true;
        _request = null; // nothing keeps it while the connection waits
        _marked = null;
        return false;
    }

    /// <summary>
    /// Ring thread: the connection has something for the code that waited for it. Whether it goes on here: always when it has this
    /// context, which would bring it back from the thread pool.
    /// </summary>
    public bool Resumes(bool hasContext)
    {
        if (_away > 0 && !hasContext)
        {
            _away--;
            return false;
        }

        if (_returned <= _returns && _suspicion > 0)
            _suspicion--;
        _returned = 0;
        return true;
    }

    /// <summary>Another thread resumes the code: whether it comes back here, from what it did lately.</summary>
    public bool MayReturn()
    {
        int returned = _returned;
        if (returned > _returns || _returns == 0)
            return false;
        _returned = returned + 1;
        if (returned < _returns)
            return true;
        _suspicion = Math.Min(_suspicion + Suspect, Convicted);
        if (_suspicion == Convicted)
            _away = Away;
        return false;
    }

    // ---- .NET's own code, of a call to another server --------------------------------------------------------
    // Where a thread has a context, .NET hands to the thread pool each await that wants none, and HttpClient is made of those: with
    // it, a gateway served 29 to 46 % fewer requests. That code waits for nothing but its connection, and goes without. The
    // application's may block, whether it asked to come back to its context or not (ConfigureAwait(false)): it always has one. The
    // flow of the code tells one from the other: that of a call has a mark, and .NET says so on the very thread that goes from a
    // flow that has it to one that has not, before the code runs.

    private static readonly AsyncLocal<RingRequestContext?> s_call = new(FlowChanged);

    private sealed record MarkedFlow(ExecutionContext Of, ExecutionContext Flow);

    /// <summary>The flow that carries no value: the same object for all code. Said by the first ring, as its thread starts.</summary>
    private static ExecutionContext? s_noValues;

    private MarkedFlow? _empty;  // the mark, and nothing else
    private MarkedFlow? _marked; // the mark and the values of the request at hand, which often calls more than once

    /// <summary>A ring's thread, as it starts: nothing flows there yet.</summary>
    public static void FindEmptyFlow() => s_noValues ??= ExecutionContext.Capture();

    /// <summary>The context of the request in whose call this code of .NET's runs; null outside of a call.</summary>
    public static RingRequestContext? OfCall => s_call.Value;

    /// <summary>
    /// Ring thread, in code that has this context: the method that calls this is .NET's own. It goes on without a context on a ring,
    /// and so does all that it calls. Its caller finds its own flow and context again when it returns, as after any async method.
    /// </summary>
    public void EnterDotNet()
    {
        if (!ExecutionContext.IsFlowSuppressed()) // no mark would follow the code: it keeps the context
            Mark(ExecutionContext.Capture()!);
    }

    /// <summary>The same for what <paramref name="call"/> does, and not for whoever calls this.</summary>
    public T InDotNet<T, TState>(Func<TState, T> call, TState state)
    {
        if (ExecutionContext.IsFlowSuppressed())
            return call(state);
        ExecutionContext outer = ExecutionContext.Capture()!;
        Mark(outer);
        try
        {
            return call(state);
        }
        finally
        {
            ExecutionContext.Restore(outer);
        }
    }

    private void Mark(ExecutionContext outer)
    {
        ref MarkedFlow? place = ref outer == s_noValues ? ref _empty : ref _marked;
        if (place is { } known && known.Of == outer)
        {
            ExecutionContext.Restore(known.Flow);
            return;
        }

        s_call.Value = this;
        if (_returns > 0 || outer == s_noValues) // the context of a ring, for requests of any connection, would keep the values of one for as long as the ring lives
            place = new MarkedFlow(outer, ExecutionContext.Capture()!);
        SetSynchronizationContext(null);
    }

    /// <summary>Any thread, in .NET's code of a call or out of it: <paramref name="code"/> is the application's, and has its context if on a ring.</summary>
    public static T InTheApplication<T, TState>(Func<TState, T> code, TState state)
    {
        if (s_call.Value is not { } context)
            return code(state);
        ExecutionContext? marked = ExecutionContext.Capture(); // null: its flow is suppressed, and only the mark can be put back
        SynchronizationContext? outer = Current;
        if (context._empty is { } empty && empty.Flow == marked)
            ExecutionContext.Restore(empty.Of);
        else if (context._marked is { } known && known.Flow == marked)
            ExecutionContext.Restore(known.Of);
        else
            s_call.Value = null;
        if (RingThread.Current is { } ring)
            SetSynchronizationContext(ring.ContextFor(context));
        try
        {
            return code(state);
        }
        finally
        {
            if (marked is not null)
                ExecutionContext.Restore(marked);
            else
                s_call.Value = context;
            SetSynchronizationContext(outer);
        }
    }

    /// <summary>A thread goes from one flow to another: before the code there runs, or once it has.</summary>
    private static void FlowChanged(AsyncLocalValueChangedArgs<RingRequestContext?> change)
    {
        if (!change.ThreadContextChanged)
            return; // set by the methods above, which see to the context
        SynchronizationContext? current = Current;
        if (change.CurrentValue is not null)
        {
            if (current is RingRequestContext)
                SetSynchronizationContext(null);
        }
        else if (current is null && RingThread.Current is { } ring)
        {
            SetSynchronizationContext(ring.ContextFor(change.PreviousValue));
        }
    }

    // ---- The context --------------------------------------------------------------------------------------

    public override void Post(SendOrPostCallback d, object? state)
    {
        RingThread ring = Ring;
        if (ring.IsCurrent)
            ring.RunSoon(d, state, this, request: true);
        else if (!ring.MayTakeCode || !ring.ShouldServeOthers || !MayReturn() || !ring.TryPost(new Posted(this, d, state)))
            ThreadPool.UnsafeQueueUserWorkItem(static s => s.d(s.state), (d, state), preferLocal: false);
    }

    /// <summary>Here: this context keeps nobody from running at the same time.</summary>
    public override void Send(SendOrPostCallback d, object? state) => d(state);

    public override SynchronizationContext CreateCopy() => this;

    public override int Wait(nint[] waitHandles, bool waitAll, int millisecondsTimeout)
    {
        RingThread ring = Ring;
        if ((waitAll && waitHandles.Length > 1) || !ring.IsCurrent)
            return WaitHelper(waitHandles, waitAll, millisecondsTimeout);
        SetSynchronizationContext(ring.AboveAWait); // the ring's own work, from inside the wait
        try
        {
            return ring.ServeWhileBlocked(waitHandles, millisecondsTimeout);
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
    /// The application's method right above says nothing: hot code may hold its wait, or the runtime's.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    public static bool WaitMayMove()
    {
        foreach (StackFrame frame in new StackTrace(fNeedFileInfo: false).GetFrames())
        {
            var method = DiagnosticMethodInfo.Create(frame);
            switch (method?.DeclaringTypeName)
            {
                case "Evariops.IO.Rings.RingRequestContext" or "Evariops.IO.Rings.RingThread" or "System.Threading.SynchronizationContext" or "System.Threading.WaitHandle":
                    continue;
                case "System.Threading.Monitor" or "System.Threading.Lock" or "System.Threading.Condition":
                case "System.Threading.SemaphoreSlim" or "System.Threading.ManualResetEventSlim" or "System.Threading.ReaderWriterLockSlim": // the compiler puts those into them once they are hot
                    return true;
                case "System.Threading.Tasks.Task": // the same, by its methods that wait: others run the application's code, which may wait for a mutex
                    return method.Name is "InternalWait" or "InternalWaitCore" or "SpinThenBlockingWait";
                default:
                    return false;
            }
        }

        return false;
    }

    /// <summary>The application's own wait, as the runtime would have done it: the index of what was signaled, or <see cref="TimedOut"/>.</summary>
    public static int WaitForAny(nint[] handles, int milliseconds) => WaitHelper(handles, waitAll: false, milliseconds);

    /// <summary>The same, for one of them or for all.</summary>
    public static int WaitFor(nint[] handles, bool waitAll, int milliseconds) => WaitHelper(handles, waitAll, milliseconds);

    public const int TimedOut = 258; // WaitHandle.WaitTimeout

    private sealed class Posted(RingRequestContext context, SendOrPostCallback d, object? state) : RingWorkItem
    {
        public override void Execute() => RingThread.Current!.RunSoon(d, state, context, request: true); // the ring it was posted to: the connection may live on another since
    }
}

/// <summary>
/// The context of a ring that serves from inside a wait of its code: the runtime tells it when what is served is about to wait as well (<see cref="RingThread.WaitAbove"/>). What
/// awaits there goes on on the thread pool, as without a context.
/// </summary>
internal sealed class RingWaitContext : SynchronizationContext
{
    private readonly RingThread _ring;

    public RingWaitContext(RingThread ring)
    {
        _ring = ring;
        SetWaitNotificationRequired();
    }

    public override SynchronizationContext CreateCopy() => this;

    public override int Wait(nint[] waitHandles, bool waitAll, int millisecondsTimeout) =>
        _ring.IsCurrent ? _ring.WaitAbove(waitHandles, waitAll, millisecondsTimeout) : WaitHelper(waitHandles, waitAll, millisecondsTimeout);
}
