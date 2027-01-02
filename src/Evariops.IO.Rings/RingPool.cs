using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings;

/// <summary>
/// The executor behind every <see cref="RingFile"/>: a few dedicated threads, each owning one kernel I/O ring (the
/// Windows I/O ring, or io_uring on Linux). Code meets it in one of three modes. Ordinary code resumes after an await on
/// the ring that completed its operation while it is short (<see cref="ResumeMode.Ring"/>, the default), or always on
/// the thread pool (<see cref="ResumeMode.ThreadPool"/>, <see cref="RingPoolOptions.Resume"/>). Ring code, started with
/// <see cref="Run{T}(Func{ValueTask{T}})"/>, lives on a ring of its own, issues its I/O straight into it and resumes
/// there: no thread hop, no allocation, and the duty never to block.
/// </summary>
public sealed partial class RingPool : IAsyncDisposable
{
    private static RingPool? s_shared;

    // A ring serves callers or hosts code, never both (docs/rings/spec-ring-code.md). Service rings carry the operations of
    // ordinary code and resume it inline while it is short. Code rings host the code started with Run, and carry only
    // its operations; one is created the first time Run needs it, up to as many as there are service rings.
    private readonly RingThread[] _rings;
    private readonly RingThread?[] _codeRings;
    private readonly string? _threadsReason; // Linux: why every ring runs on worker threads, or null
    private Cursor _nextCodeRing;
    private int _disposed;

    // Callers outside the pool are routed to the first _active rings; the rings themselves adjust it every 20 ms,
    // from the operations in flight and waiting (RingFlows per ring), and from whether the active rings are saturated
    // or hand their callers' continuations over to the thread pool.
    private int _active;
    private readonly bool _adaptiveRings;
    private int _contended;

    // The round-robin cursor: every operation from outside the rings changes it. Alone on its line: next to it, the
    // count of active rings and the time of the next regulation, read by the rings, moved between processors with it.
    private Cursor _nextRing;

    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct Cursor
    {
        [FieldOffset(64)] public int Value;
    }

    /// <summary>Starts a pool: one I/O ring per <see cref="RingPoolOptions.Rings"/>, each with its thread once the load needs it. Dispose it with <see cref="DisposeAsync"/>.</summary>
    public RingPool(RingPoolOptions? options = null)
    {
        RingEngine.ThrowIfUnsupported();
        Options = (options ?? new RingPoolOptions()).Validated();
        Faulty = new FaultyCode();
        _nextRing.Value = -1;
        _nextCodeRing.Value = -1;
        _rings = new RingThread[Options.Rings];
        _codeRings = new RingThread?[Options.Rings + 1];
        _refusedUntil = new long[_codeRings.Length];
        Idle = new IdleRings(this);
        _scanWindows = new ScanWindow?[Math.Max(32, Options.Rings)];
        _watchTurns = new long[_rings.Length];
        _watchSince = new long[_rings.Length];
        _watchPaused = new long[_rings.Length];
        _watchReported = new bool[_rings.Length];
        _adaptiveRings = Options.AdaptiveRings && _rings.Length > 1;
        _active = _adaptiveRings ? 1 : _rings.Length;
        _regulationSettings = RegulationSettings.From(Options);
        _regulationPeriod = Tuning.Ticks(Tuning.RegulationPeriodMilliseconds);
        _regulation = new RegulationState(_rings.Length) { Time = Stopwatch.GetTimestamp() };
        _regulationSnapshots = new RegulationState[_rings.Length];
        for (int i = 0; i < _rings.Length; i++)
            _regulationSnapshots[i] = new RegulationState(_rings.Length);
        _nextRegulation = _regulation.Time + _regulationPeriod;
        try
        {
            for (int i = 0; i < _rings.Length; i++)
            {
                _rings[i] = new RingThread(this, i, Options);
                RaceWindow.At(RaceWindow.PoolRingCreated);
            }

            // Linux: io_uring for some rings and not for others (the locked-memory limit reached on the way): the round
            // robin would load them alike, and the slowest would set the pace. Every ring goes to worker threads.
            if (_rings.Any(r => r.OnThreads) && !_rings.All(r => r.OnThreads))
            {
                RingThread fallen = _rings.First(r => r.OnThreads);
                string reason = $"not every ring could have it (ring {fallen.Index}: {fallen.Backend})";
                for (int i = 0; i < _rings.Length; i++)
                {
                    _rings[i].DisposeUnstarted();
                    _rings[i] = null!;
                    _rings[i] = new RingThread(this, i, Options, reason);
                }

                _threadsReason = reason;
            }
            else if (_rings[0].OnThreads)
            {
                _threadsReason = "the service rings of the pool run on worker threads"; // code rings run where they run
            }
        }
        catch
        {
            // Their threads never started: nobody else would release their engines (kernel rings, events, slabs)
            foreach (RingThread? ring in _rings)
                ring?.DisposeUnstarted();
            throw;
        }

        Start();
        Id = RingMetrics.Register(this);
    }

    /// <summary>
    /// Starts the threads of the active rings, and of the one after them, which takes no callers: asleep, it sees the others
    /// held by what they run (<see cref="WatchServiceRing"/>), even all at once, and takes their callers then. The others get
    /// theirs when the regulation routes callers to them (<see cref="WithThreads"/>), or when a writer asks for them
    /// (<see cref="ServiceRing"/>): on 32 processors, a server whose connections all live on code rings kept 32 threads that
    /// never served, each waking once per second. One that cannot start (the process at its limit of threads or of memory)
    /// fails the constructor: every ring stops, those without a thread release their engines at once.
    /// </summary>
    private void Start()
    {
        try
        {
            for (int i = 0; i < Math.Min(_active + 1, _rings.Length); i++)
                _rings[i].Start();
        }
        catch
        {
            foreach (RingThread ring in _rings)
                ring.Stop();
            throw;
        }
    }

    /// <summary>
    /// Starts the threads missing for <paramref name="wanted"/> rings to take callers, <paramref name="active"/> of them having
    /// theirs, and for one more that watches. How many can take callers: fewer when the process cannot have more threads.
    /// </summary>
    private int WithThreads(int active, int wanted)
    {
        int started = active;
        while (started < _rings.Length && started <= wanted && _rings[started].TryStart())
            started++;
        return started == _rings.Length ? wanted : Math.Max(active, started - 1);
    }

    /// <summary>Service ring <paramref name="index"/>, its thread started if need be; the first one if it cannot have one, and another one if it is held.</summary>
    internal RingThread ServiceRing(int index)
    {
        long held = Volatile.Read(ref _heldServiceRings);
        if ((held & (1L << index)) != 0)
            return AroundHeld(index, Volatile.Read(ref _active), held);
        RingThread ring = _rings[index];
        return ring.TryStart() ? ring : _rings[0];
    }

    /// <summary>The number of this pool in the process (the <c>evariops.io.rings.pool</c> tag of its metrics).</summary>
    internal int Id { get; }

    /// <summary>
    /// What drives the rings: <c>IoRing</c> on Windows; on Linux <c>io_uring (...)</c> with its setup, or
    /// <c>threads (io_uring unavailable: why)</c> when this process cannot use io_uring.
    /// </summary>
    public string Backend => string.Join("; ", _rings.GroupBy(r => r.Backend).Select(g => g.Count() == _rings.Length ? g.Key : $"{g.Count()} rings: {g.Key}"));

    /// <summary>A process-wide pool with default options, created on first use.</summary>
    public static RingPool Shared
    {
        get
        {
            RingPool? pool = Volatile.Read(ref s_shared);
            if (pool is not null)
                return pool;
            pool = new RingPool();
            RingPool? existing = Interlocked.CompareExchange(ref s_shared, pool, null);
            if (existing is not null)
            {
                _ = pool.DisposeAsync();
                return existing;
            }

            return pool;
        }
    }

    /// <summary>The options, defaults resolved.</summary>
    internal RingPoolOptions Options { get; }

    /// <summary>Number of rings that serve ordinary callers (and of their threads). Code started with <see cref="Run{T}(Func{ValueTask{T}})"/> gets rings of its own, up to as many.</summary>
    public int RingCount => _rings.Length;

    /// <summary>Indexes a ring can have: service rings from 0, code rings from <see cref="RingCount"/> (tables per ring).</summary>
    internal int RingSlots => _rings.Length + _codeRings.Length;

    /// <summary>The ring of index <paramref name="slot"/> (<see cref="RingThread.Index"/>), or null for a code ring not created.</summary>
    internal RingThread? RingAtSlot(int slot) =>
        slot < _rings.Length ? _rings[slot] : Volatile.Read(ref _codeRings[slot - _rings.Length]);

    /// <summary>Whether this machine can run a pool: Windows 11 24H2 or Windows Server 2025 (I/O ring version 4) and later, or Linux; 64-bit. True on macOS too (14.4 and later, Apple silicon), where a pool runs in a compatibility mode, on worker threads: for development, not for production.</summary>
    public static bool IsSupported => RingEngine.IsSupported;

    /// <summary>True when the calling code runs on a ring thread (of any pool).</summary>
    internal static bool IsOnRingThread => RingThread.Current is not null;

    /// <summary>The service rings.</summary>
    internal RingThread[] Rings => _rings;

    /// <summary>Every ring: the service rings, then the code rings created so far (allocates: diagnostics and tests).</summary>
    internal IEnumerable<RingThread> AllRings
    {
        get
        {
            foreach (RingThread ring in _rings)
                yield return ring;
            for (int i = 0; i < _codeRings.Length; i++)
            {
                if (Volatile.Read(ref _codeRings[i]) is { } created)
                    yield return created;
            }
        }
    }

    /// <summary>The code rings created so far (diagnostics and tests).</summary>
    internal IEnumerable<RingThread> CodeRings => AllRings.Where(r => r.IsCodeRing);

    internal string DebugState => string.Join(Environment.NewLine, AllRings.Select(r => r.DebugState));

    /// <summary>
    /// Runs <paramref name="body"/> as ring code, the third mode (with <see cref="ResumeMode.Ring"/> and
    /// <see cref="ResumeMode.ThreadPool"/> for ordinary code): on a ring of its own, a code ring, which hosts code started
    /// this way and carries only its operations. The body's I/O is issued straight into that ring, and its awaits resume
    /// there inline, whatever the pool's <see cref="RingPoolOptions.Resume"/>. The body must not block nor compute for
    /// long between two awaits: it would hold its ring (counted and reported, never moved).
    /// </summary>
    public Task<T> Run<T>(Func<ValueTask<T>> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        var item = new RunItem<T>(body, anywhere: true);
        RunOnCodeRing(item);
        return item.Task;
    }

    /// <inheritdoc cref="Run{T}(Func{ValueTask{T}})"/>
    public Task Run(Func<ValueTask> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        var item = new PlainRunItem(body, anywhere: true);
        RunOnCodeRing(item);
        return item.Task;
    }

    private void RunOnCodeRing(RunItem item)
    {
        // Not on the ring of the request that calls: it may be about to wait synchronously for the body, whose awaits would then
        // resume on the very thread that it blocks
        RingThread? caller = RingThread.Current;
        NextCodeRing(besides: caller is { HostsRequests: true } ? caller : null).Post(item);
    }

    /// <summary>Runs one body per code ring, concurrently, each on its own ring (index = the code ring's number).</summary>
    internal Task ForEachRing(Func<int, ValueTask> body)
    {
        ArgumentNullException.ThrowIfNull(body);
        var tasks = new Task[CodeRingCount];
        for (int i = 0; i < tasks.Length; i++)
        {
            int index = i;
            var item = new PlainRunItem(() => body(index), anywhere: false);
            CodeRing(i).Post(item);
            tasks[i] = item.Task;
        }

        return Task.WhenAll(tasks);
    }

    /// <summary>
    /// The next code ring, round robin (created the first time it is needed), passing over the rings that their code holds
    /// or blocks now, and over <paramref name="besides"/>: new code does not wait behind it. If there is no other, the next one all the same.
    /// </summary>
    internal RingThread NextCodeRing(RingThread? besides = null)
    {
        int count = CodeRingCount;
        int first = (int)((uint)Interlocked.Increment(ref _nextCodeRing.Value) % (uint)count);
        RingThread? ring = TryCodeRing(first);
        for (int k = 1; k < count && (ring is null || !StartsCode(ring)); k++)
        {
            if (TryCodeRing((first + k) % count) is not { } other)
                continue;
            if (StartsCode(other))
                return other;
            ring ??= other;
        }

        return ring ?? CodeRing(first); // none has its io_uring: on worker threads, rather than not at all

        bool StartsCode(RingThread one) => one != besides && !one.IsHeld && !one.IsBlocked;
    }

    /// <summary>
    /// The next code ring for a socket, once <see cref="TryCarryStreams"/> said yes: as <see cref="NextCodeRing"/>, among those that run on
    /// io_uring. If their code holds or blocks them all, one of them all the same.
    /// </summary>
    internal RingThread NextStreamRing()
    {
        int count = CodeRingCount;
        int first = (int)((uint)Interlocked.Increment(ref _nextCodeRing.Value) % (uint)count);
        RingThread? held = null;
        for (int k = 0; k < count; k++)
        {
            if (TryCodeRing((first + k) % count) is not { OnThreads: false } ring)
                continue;
            if (!ring.IsHeld && !ring.IsBlocked)
                return ring;
            held ??= ring;
        }

        return held ?? throw new InvalidOperationException("No code ring of the pool runs on io_uring: none carries a socket.");
    }

    /// <summary>
    /// Thread of a code ring that a request blocks: a body that has not started runs on the spare ring, for the request may be waiting for that
    /// very body. That ring carries no connection, and <see cref="Run{T}(Func{ValueTask{T}})"/> never chooses it: no request ever blocks it, however
    /// many rings are blocked. Created the first time. False when it cannot be: the pool stops, or the process has no thread left.
    /// </summary>
    internal bool TryRunOnSpare(RingWorkItem body)
    {
        try
        {
            return CodeRing(CodeRingCount).TryPost(body);
        }
        catch (Exception)
        {
            return false;
        }
    }

    // The watch of the rings (RingThread.Held, RingPool.Held): once per period, one of them looks at the others
    private static readonly long s_watchPeriod = Stopwatch.Frequency / 100;
    private long _nextWatch; // long.MaxValue while one looks at the service rings: no other does then

    /// <summary>
    /// Any ring, at its regulation (every 64 turns, and after each sleep: at least once a second): every 10 ms one of them
    /// reports the rings that their code holds for long. True when this ring watched.
    /// </summary>
    /// <remarks>
    /// A collection stops every thread: a ring that made no progress during its pause is not held. The collector's pause
    /// time since a ring was first seen without progress is taken off how long it looks held. Before, the watch skipped
    /// its turn after any collection: under frequent collections (other code allocating) it never ran, and a service ring
    /// held for 5 s went unreported.
    /// </remarks>
    internal bool WatchCodeRings(long now)
    {
        long next = Volatile.Read(ref _nextWatch);
        if (now < next || Interlocked.CompareExchange(ref _nextWatch, long.MaxValue, next) != next)
            return false;
        WatchServiceRings(now); // and gives the watch back, before anything of the application's runs
        IWatched[] watchers = Volatile.Read(ref _watched);
        for (int i = 0; i < _codeRings.Length; i++)
        {
            if (Volatile.Read(ref _codeRings[i]) is not { } ring)
                continue;
            ring.ReportIfHeld();
            if (watchers.Length > 0 && ring.HasNewsOfAHold(now, out TimeSpan held, out object? what))
                SayHeld(ring.Index, held, what, ring.Serving?.ServerOfRequest, isOver: false);
        }

        foreach (IWatched watched in watchers)
            watched.Watch(now);
        TrimScanWindows(now);
        return true;
    }

    /// <summary>Any ring: code held one of them for long, or still does. Whoever serves connections there tells the application.</summary>
    internal void SayHeld(int ring, TimeSpan held, object? what, object? request, bool isOver)
    {
        string? code = RingEvents.NameOfApplications(what);
        foreach (IWatched watcher in Volatile.Read(ref _watched))
        {
            if (watcher.SayHeld(ring, held, code, request, isOver))
                return;
        }
    }

    private IWatched[] _watched = [];

    /// <summary>Any thread: <paramref name="watched"/> is told of each watch, by the ring that watches, until it is removed.</summary>
    internal void AddWatched(IWatched watched)
    {
        IWatched[] seen = Volatile.Read(ref _watched);
        while (Interlocked.CompareExchange(ref _watched, [.. seen, watched], seen) is var now && now != seen)
            seen = now;
    }

    internal void RemoveWatched(IWatched watched)
    {
        IWatched[] seen = Volatile.Read(ref _watched);
        while (Interlocked.CompareExchange(ref _watched, Array.FindAll(seen, w => w != watched), seen) is var now && now != seen)
            seen = now;
    }

    /// <summary>The collector's total pause time so far, in <see cref="Stopwatch"/> ticks.</summary>
    internal static long PausedTicks() => (long)(GC.GetTotalPauseDuration().Ticks * ((double)Stopwatch.Frequency / TimeSpan.TicksPerSecond));

    /// <summary>Code rings that their code holds right now, for more than 400 µs (any thread: approximate).</summary>
    internal int HeldCodeRings
    {
        get
        {
            int held = 0;
            for (int i = 0; i < _codeRings.Length; i++)
            {
                if (Volatile.Read(ref _codeRings[i]) is { IsHeld: true })
                    held++;
            }

            return held;
        }
    }

    /// <summary>
    /// Code ring <paramref name="index"/>, created and started if it does not exist yet. Lock-free: whoever installs its
    /// ring first wins; a ring that lost, or that was installed after the pool was disposed, is stopped (it ends on
    /// its own). <see cref="ObjectDisposedException"/> once the pool is disposed.
    /// </summary>
    internal RingThread CodeRing(int index)
    {
        RingThread? ring = Volatile.Read(ref _codeRings[index]);
        return ring ?? CreateCodeRing(index);
    }

    // A ring that was refused its io_uring for want of descriptors, or of memory, ran on worker threads from then on: it carried no connection until the process ended, for a shortage of a moment
    private readonly long[] _refusedUntil;
    internal static long RefusedFor = 5 * Stopwatch.Frequency; // tests shorten it
    private string? _whyRefused;

    /// <summary>The same for what needs io_uring, or may do with another ring: null if the kernel refuses it for now. It is not made then, and is asked for again a few seconds later.</summary>
    internal RingThread? TryCodeRing(int index) => Volatile.Read(ref _codeRings[index]) ?? (IsRefused(index) ? null : CreateCodeRing(index, orNone: true));

    /// <summary>Whether <see cref="TryCodeRing"/> would say no without asking.</summary>
    internal bool IsRefused(int index) => Volatile.Read(ref _refusedUntil[index]) is not 0 and var until && Stopwatch.GetTimestamp() < until;

    private RingThread CreateCodeRing(int index) => CreateCodeRing(index, orNone: false)!;

    [MethodImpl(MethodImplOptions.NoInlining)]
    private RingThread? CreateCodeRing(int index, bool orNone)
    {
        if (Volatile.Read(ref _disposed) != 0)
            ThrowDisposed();
        var ring = new RingThread(this, _rings.Length + index, Options, _threadsReason, codeRing: true, streams: Volatile.Read(ref _carriesStreams));
        if (orNone && ring.OnThreadsForNow)
        {
            _whyRefused = ring.Backend;
            ring.DisposeUnstarted();
            Volatile.Write(ref _refusedUntil[index], Stopwatch.GetTimestamp() + Volatile.Read(ref RefusedFor));
            return null;
        }

        try
        {
            ring.Start();
        }
        catch
        {
            ring.DisposeUnstarted();
            throw;
        }

        RingThread? installed = Interlocked.CompareExchange(ref _codeRings[index], ring, null);
        if (installed is not null)
        {
            ring.Stop(); // another thread created this one first
            return installed;
        }

        // Against DisposeAsync taking the rings out meanwhile: it marks the pool disposed (a full fence) before it takes
        // them, and the ring was installed (a full fence) before this reads the mark. One of the two sees the other.
        if (Volatile.Read(ref _disposed) != 0 && Interlocked.CompareExchange(ref _codeRings[index], null, ring) == ring)
        {
            ring.Stop();
            ThrowDisposed();
        }

        return ring;
    }

    /// <summary>The code rings the pool can have (<see cref="CodeRing"/>), besides the spare one (<see cref="TryRunOnSpare"/>).</summary>
    internal int CodeRingCount => _rings.Length;

    /// <summary>The code ring of that number, if it was created and the pool is not disposed.</summary>
    internal RingThread? CodeRingAt(int index) => Volatile.Read(ref _codeRings[index]);

    internal IdleRings Idle { get; }

    private bool _carriesStreams;

    /// <summary>
    /// Any thread: sockets are about to live on the pool's code rings, which are made for them from now on (a ring made
    /// before carries them too, its queues are only shorter). False when the pool does not run on io_uring.
    /// </summary>
    /// <remarks>
    /// Each code ring asks for its io_uring when it is created, and may be refused one that the service rings had (the locked-memory
    /// limit): it then runs on worker threads, and carries no socket. True says that one carries them, which is created for that if need be;
    /// the others may not (<see cref="RingThread.OnThreads"/>). It said yes for the service rings alone, and the first socket given to a
    /// ring on worker threads ended the process.
    /// </remarks>
    internal bool TryCarryStreams()
    {
        if (!OperatingSystem.IsLinux() || _threadsReason is not null)
            return false;
        Volatile.Write(ref _carriesStreams, true);
        for (int i = 0; i < CodeRingCount; i++)
        {
            if (CodeRingAt(i) is { OnThreads: false })
                return true;
        }

        for (int i = 0; i < CodeRingCount; i++)
        {
            if (CodeRingAt(i) is null && !IsRefused(i))
                return TryCodeRing(i) is { OnThreads: false }; // refused now, the next ones would be too
        }

        return false;
    }

    /// <summary>What runs in the place of io_uring, when <see cref="TryCarryStreams"/> says no: of the code ring that was refused, when the others were not.</summary>
    internal string BackendWithoutStreams => _threadsReason is not null ? Backend : CodeRings.FirstOrDefault(r => r.OnThreads)?.Backend ?? _whyRefused ?? Backend;

    [System.Diagnostics.CodeAnalysis.DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowDisposed() => throw new ObjectDisposedException(nameof(RingPool), "The pool was disposed.");

    /// <summary>
    /// The ring an operation goes to: the current ring when called from one (code that lives on a code ring, or the
    /// library's own work on a service ring), otherwise the next active service ring, round robin. Thread-pool
    /// continuations land unevenly on threads, so binding each calling thread to a ring (or to the ring of its processor)
    /// loaded the rings unequally: round robin had 1.7 to 3.7 times their throughput. A flow that resumed inline on a
    /// service ring the pool no longer routes to (the internal inline modes: no ring context) moves to an active ring
    /// with its next operation.
    /// <para>A flow whose continuation a penalty of its ring handed over (a debt, an overrun, a faulty method) stays on
    /// that ring, unless it is held or no longer active. Through the round robin, a ring's penalty sent its flows away for
    /// good, since a ring that keeps up hands nothing over: under a quota of two processors, 256 flows that one debt at
    /// the start had sent over to the other ring read 0.82M to 0.93M blocks/s instead of 1.52M. A continuation handed
    /// over beyond the turn's budget still goes to the round robin: kept on its ring as well, 128 callers on 16 rings
    /// read 3 % less, and 16 flows on adaptive rings spread over idle rings for a third more CPU per read.</para>
    /// </summary>
    internal RingThread RingForCaller()
    {
        RingThread? current = RingThread.Current;
        if (current is not null && current.Pool == this
            && (current.IsCodeRing || current.Index < Volatile.Read(ref _active) || SynchronizationContext.Current is RingSynchronizationContext))
            return current.SpreadRoom == 0 ? current : current.RingForFlow();
        if (RingThread.HandedBy is { } handedBy && handedBy.Pool == this && Serves(handedBy.Index))
            return handedBy;
        return NextRing();
    }

    /// <summary>Whether service ring <paramref name="index"/> takes callers: active and not held.</summary>
    private bool Serves(int index) =>
        index < Volatile.Read(ref _active) && (Volatile.Read(ref _heldServiceRings) & (1L << index)) == 0;

    /// <summary>Whether the last regulation found the processors contended (the meter, the benchmark).</summary>
    internal bool Contended => Volatile.Read(ref _contended) != 0;

    /// <summary>The service rings outside callers are routed to now (any thread).</summary>
    internal int ActiveRings => Volatile.Read(ref _active);

    /// <summary>The async methods this pool's rings hand over after they held a ring for long (RingThread.NoteOverrun).</summary>
    internal readonly FaultyCode Faulty;

    // Native memory of this pool besides its rings' slabs: scan windows, writers' and logs' buffers (RingMetrics)
    private long _nativeBytes;
    private int _refusalReported; // the first refused registration of the pool was said (RingEvents)
    private long _fileHandles;    // handles the rings opened for the pool's files, beyond each file's own (Windows)

    /// <summary>Any thread: <paramref name="count"/> handles opened (or closed, negative) for this pool's files by its rings.</summary>
    internal void AddFileHandles(int count) => Interlocked.Add(ref _fileHandles, count);

    /// <summary>Handles the rings opened for the pool's files beyond each file's own, open now (Windows; 0 on Linux).</summary>
    internal long FileHandles => Volatile.Read(ref _fileHandles);

    /// <summary>Ring thread: the kernel refused to register memory of ring <paramref name="ring"/>; the pool's first refusal is said.</summary>
    internal void RegistrationRefused(int ring, string? reason)
    {
        if (Interlocked.Exchange(ref _refusalReported, 1) == 0)
            RingEvents.Log.MemoryRegistrationRefused(Id, ring, reason ?? "unknown");
    }

    /// <summary>Any thread: <paramref name="bytes"/> of native memory allocated (or freed, negative) for this pool's files.</summary>
    internal void AddNativeBytes(long bytes) => Interlocked.Add(ref _nativeBytes, bytes);

    /// <summary>Native memory of this pool: its rings' slabs, its scan windows, its writers' and logs' buffers (any thread).</summary>
    internal long NativeBytes
    {
        get
        {
            long bytes = Volatile.Read(ref _nativeBytes);
            foreach (RingThread ring in AllRings)
                bytes += ring.SlabBytes;
            return bytes;
        }
    }

    /// <summary>
    /// The next active ring, round robin over every caller. A cursor per calling thread (no shared counter) was
    /// measured and dropped: each thread spreads its own operations evenly, but flows started by a few threads land
    /// unevenly on the rings, and the busiest ring sets the pace.
    /// </summary>
    internal RingThread NextRing()
    {
        int active = Volatile.Read(ref _active);
        int k = (int)((uint)Interlocked.Increment(ref _nextRing.Value) % (uint)active);
        long held = Volatile.Read(ref _heldServiceRings); // a line nobody writes while every ring serves
        if (held != 0 && (held & (1L << k)) != 0)
            return AroundHeld(k, active, held);
        RingThread ring = _rings[k];
        return active == _rings.Length || ring.Waiting < ring.Depth ? ring : AddRings(active, ring);
    }

    /// <summary>
    /// A ring has as many operations that wait as it gives to the kernel at once: others take what comes from now on, twice as many as there are. The regulation adds them too, but looks every 20 ms, and an operation never
    /// leaves the ring it was given to: of 100,000 reads that began at once in a quiet pool, 35,000 waited for the first ring, the last of them for 1.4 s, when the others had time to serve them.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private RingThread AddRings(int active, RingThread crowded)
    {
        int next = WithThreads(active, Math.Min(_rings.Length, active * 2));
        if (next == active)
            return crowded; // the process cannot have one more thread, or another caller is starting it
        if (Interlocked.CompareExchange(ref _active, next, active) == active)
            Interlocked.Increment(ref ActiveRingChanges);
        return IsServiceRingHeld(active) ? crowded : _rings[active]; // it took callers before, and was held then
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private RingThread AroundHeld(int k, int active, long held)
    {
        int other = NextUnheld(k, active, _rings.Length, held);
        if (other >= active)
            WithThreads(other, other + 1); // it takes callers from now on: the next one watches
        return other >= 0 && _rings[other].IsStarted ? _rings[other] : LastToServe();
    }

    /// <summary>
    /// The next active ring that its resumed code does not hold; if every active ring is held, a ring the adaptive rings
    /// left aside (idle, it serves at once); -1 if every ring is held.
    /// </summary>
    private static int NextUnheld(int k, int active, int rings, long held)
    {
        for (int step = 1; step <= active; step++)
        {
            int j = (k + step) % active;
            if ((held & (1L << j)) == 0)
                return j;
        }

        for (int j = active; j < rings; j++)
        {
            if ((held & (1L << j)) == 0)
                return j;
        }

        return -1;
    }

    /// <summary>
    /// Operations waiting for a ring right now, beyond what the rings keep in the kernel: 0 when the pool keeps
    /// up. Cheap enough to read before every request: an application that sheds load when this grows never
    /// pays for a <see cref="RingOverloadedException"/>. It also grows when code holds a ring (the operations posted to
    /// that ring before the pool stopped sending it new ones wait there): the events of the library tell which.
    /// </summary>
    public int Waiting
    {
        get
        {
            int waiting = 0;
            foreach (RingThread ring in _rings)
                waiting += ring.Waiting;
            for (int i = 0; i < _codeRings.Length; i++)
                waiting += Volatile.Read(ref _codeRings[i])?.Waiting ?? 0;
            return waiting;
        }
    }

    /// <summary>
    /// Counters since the pool started, summed over its rings. Reading them costs nothing to the rings. Applications
    /// read them through the meter (<see cref="RingMetrics"/>); the tests and the benchmark read them all here.
    /// </summary>
    internal RingPoolStatistics GetStatistics()
    {
        long operations = 0, direct = 0, inline = 0, handedOver = 0, overruns = 0, stalls = 0, submissions = 0, sleeps = 0, refused = 0;
        long kernelCalls = 0, wakeups = 0, timeouts = 0, holds = 0, heldTicks = 0, reports = 0;
        int inFlight = 0, waiting = 0, held = 0;
        foreach (RingThread ring in AllRings)
        {
            holds += Volatile.Read(ref ring.Holds);
            heldTicks += Volatile.Read(ref ring.HeldTicks);
            reports += ring.HoldReports;
            held += ring.IsHeld ? 1 : 0;
            operations += Volatile.Read(ref ring.Completions);
            direct += Volatile.Read(ref ring.DirectOps);
            inline += Volatile.Read(ref ring.Inlined);
            handedOver += ring.HandedOver;
            overruns += Volatile.Read(ref ring.InlineOverruns);
            stalls += Volatile.Read(ref ring.PoolStalls);
            submissions += Volatile.Read(ref ring.Submits);
            sleeps += Volatile.Read(ref ring.Sleeps);
            refused += ring.Refused;
            kernelCalls += ring.KernelCalls;
            wakeups += ring.WakesSent;
            timeouts += ring.WaitTimeouts;
            inFlight += ring.InFlight;
            waiting += ring.Waiting;
        }

        return new RingPoolStatistics(operations, direct, inline, handedOver, overruns, stalls, submissions, sleeps, refused, inFlight, waiting,
            kernelCalls, wakeups, timeouts, Volatile.Read(ref _active), holds, heldTicks * 1000.0 / Stopwatch.Frequency, reports, held);
    }

    /// <summary>Total cycles consumed by the ring threads (kernel time on their behalf included). Linux: nanoseconds of CPU time.</summary>
    internal ulong RingCycles
    {
        get
        {
            ulong total = 0;
            foreach (RingThread ring in AllRings)
                total += ring.CycleTime;
            return total;
        }
    }

    private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Stops the rings once their pending work has completed. A lease still out stays readable until it is disposed, and keeps its ring's buffers until then. Called again, it ends when the first call does, and as it does.</summary>
    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
            _ = StopAsync();
        return new ValueTask(_stopped.Task);
    }

    private async Task StopAsync()
    {
        try
        {
            await StopRingsAsync().ConfigureAwait(false);
            _stopped.SetResult();
        }
        catch (Exception e)
        {
            _stopped.SetException(e);
        }
    }

    private async Task StopRingsAsync()
    {
        if (s_shared == this) // first: a file opened from now on is another pool's, not one that would refuse it for good
            Interlocked.CompareExchange(ref s_shared, null, this);
        RingMetrics.Unregister(this);
        var rings = new List<RingThread>(_rings);
        for (int i = 0; i < _codeRings.Length; i++)
        {
            if (Interlocked.Exchange(ref _codeRings[i], null) is { } code) // one being created now sees the mark (CreateCodeRing)
                rings.Add(code);
        }

        foreach (RingThread ring in rings)
            ring.Stop();
        foreach (RingThread ring in rings)
        {
            if (ring.IsCodeRing)
                ring.ReportIfHeld(); // the disposal waits for code that holds its ring: said, not hidden
        }

        // A ring held by code that never returns (a synchronous wait for an operation of that very ring) never exits.
        // The disposal waits for it a while, then frees what it can and says which code holds which ring, rather than
        // never returning (a test suite that hung on it needed a dump to find why). Nothing can end that code: its ring's
        // thread stays blocked, with its engine.
        Task exited = Task.WhenAll(rings.Select(r => r.Exited));
        await exited.WaitAsync(HeldRingDisposeLimit).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        for (int i = 0; i < _scanWindows.Length; i++)
            Interlocked.Exchange(ref _scanWindows[i], null)?.Free();
        // Asked of the rings themselves: their end is told through the thread pool, which may have had no thread for it until now
        rings.RemoveAll(static r => r.Exited.IsCompleted);
        if (rings.Count > 0)
            throw new InvalidOperationException(DescribeRingsThatDidNotStop(rings));
    }

    /// <summary>How long the disposal waits for a ring that does not stop before it gives up and says why.</summary>
    private static readonly TimeSpan HeldRingDisposeLimit = TimeSpan.FromSeconds(5);

    private string DescribeRingsThatDidNotStop(List<RingThread> rings)
    {
        var held = rings.Select(r =>
        {
            object? what = r.IsCodeRing ? r.HeldByNow : r.RunningNow;
            string code = r.InDirectCall ? "a direct call of the ring (a device that does not answer)"
                : what is null ? "no code of the application (the library's own work)" : RingEvents.Describe(what);
            return $"ring {r.Index} runs {code}";
        });
        return $"Pool {Id} could not stop within {HeldRingDisposeLimit.TotalSeconds:N0} s: {string.Join("; ", held)}, which has not returned. "
            + "Code that waits synchronously (.Wait(), .Result, GetAwaiter().GetResult()), even through methods of its own, for an operation "
            + "of the ring it runs on is the usual cause: only that ring could complete it. The pool's other resources were released; "
            + "that ring's thread stays blocked.";
    }
}
