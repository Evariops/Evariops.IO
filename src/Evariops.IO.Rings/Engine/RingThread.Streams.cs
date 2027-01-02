using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>What the kernel answers about, in the id of a stream's completion (<see cref="UringEngine.StreamData"/>).</summary>
internal enum StreamOp
{
    Receive,
    Send,
    Room,
    Bytes,
    Accept,
    Connect,
}

/// <summary>
/// A socket that lives on a code ring (Evariops.IO.Rings.Kestrel: a connection, one being made, a listener). Everything here is called on
/// the ring's thread. Its operations end when the peer wants, perhaps never: they take neither a slot of the ring's depth,
/// which bounds what the device is asked, nor a buffer of its slab.
/// </summary>
internal interface IRingStream
{
    /// <summary>The kernel's answer, as it gives it: a count, a descriptor, or -errno, and the completion's flags.</summary>
    void Completed(StreamOp op, int result, uint flags);

    /// <summary>The ring stops: the stream ends its operations, then leaves the ring (<see cref="RingThread.RemoveStream"/>).</summary>
    void RingStopping();

    /// <summary>Its socket hung up, and may have done so without a completion (<see cref="RingThread.MayHaveHungUp"/>). Told for nothing at times.</summary>
    void HungUp()
    {
    }

    /// <summary>One of its completions comes a few places further in the batch: it asks for the memory that will take (<see cref="Prefetch"/>).</summary>
    void Approaching()
    {
    }
}

/// <summary>Something to do once the completions of a batch have all been handled (<see cref="RingThread.Defer"/>).</summary>
internal interface IRingDeferred
{
    void RunDeferred();
}

/// <summary>Something long to send, that leaves in turns (<see cref="RingThread.DeferLong"/>).</summary>
internal interface IRingLong
{
    /// <summary>Sends some <paramref name="share"/> bytes, and says how many left. What is left of it asks for its next turn by itself.</summary>
    long SendShare(int share);
}

// The sockets of a ring: a table of their own beside the operations of its files, as large as the connections need.
internal sealed partial class RingThread
{
    private IRingStream?[] _streams = [];
    private int[] _freeStreams = []; // a stack of free places
    private int _freeStreamCount;
    private int _streamCount;
    private bool _streamsStopped;    // the ring stops, and told its streams
    private bool _receiveBuffersRefused;

    private IRingDeferred[] _deferred = new IRingDeferred[64];
    private int _deferredCount;

    /// <summary>The ring's io_uring; null on another engine, which carries no stream.</summary>
    internal UringEngine? Uring => _engine as UringEngine;

    /// <summary>Ring thread: the buffers its sockets receive into, made for the first of them; null when the kernel has none to offer.</summary>
    internal ReceiveBuffers? ReceiveBuffers { get; private set; }

    /// <summary>The size of each, 0 for the usual one. A test sets it, before the ring's first socket: few bytes then come in many pieces.</summary>
    internal int ReceiveBufferSize { get; set; }

    /// <summary>The sockets that live on this ring (any thread: approximate).</summary>
    internal int StreamCount => Volatile.Read(ref _streamCount);

    /// <summary>
    /// Ring thread: takes a stream in, and gives it the id its operations are built with. One that comes once
    /// <see cref="StreamsStopped"/> is told nothing more: it leaves by itself. Never on a ring that runs on worker threads
    /// (<see cref="OnThreads"/>): who chooses the ring of a socket looks at that first.
    /// </summary>
    internal int AddStream(IRingStream stream)
    {
        if (_freeStreamCount == 0)
            GrowStreams();
        int id = _freeStreams[--_freeStreamCount];
        _streams[id] = stream;
        Volatile.Write(ref _streamCount, _streamCount + 1);
        var uring = (UringEngine)_engine;
        uring.CarriesStreams = true;
        if (ReceiveBuffers is null && !_receiveBuffersRefused)
            LendReceiveBuffers(uring);
        return id;
    }

    /// <summary>For the first of its sockets. A kernel that refuses is asked once: the answer would be the same for each connection.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void LendReceiveBuffers(UringEngine uring)
    {
        ReceiveBuffers = ReceiveBuffers.Create(this, uring, out string? refusal, ReceiveBufferSize);
        if (refusal is null)
            return;
        _receiveBuffersRefused = true;
        RingEvents.Log.ReceiveBuffersRefused(Pool.Id, Index, refusal);
    }

    private void GrowStreams()
    {
        int count = _streams.Length, larger = Math.Max(64, count * 2);
        var free = new int[larger]; // every place is taken: the stack is empty. Before the places: both grow, or none
        Array.Resize(ref _streams, larger);
        _freeStreams = free;
        for (int i = larger - 1; i >= count; i--)
            _freeStreams[_freeStreamCount++] = i;
    }

    /// <summary>Ring thread: another stream has this place from here on, and what the kernel says of its operations.</summary>
    internal void ReplaceStream(int id, IRingStream stream) => _streams[id] = stream;

    /// <summary>Ring thread: the stream left. The kernel holds none of its operations any more: its id may be another's.</summary>
    internal void RemoveStream(int id)
    {
        _streams[id] = null;
        _freeStreams[_freeStreamCount++] = id;
        Volatile.Write(ref _streamCount, _streamCount - 1);
        if (_streamCount == 0)
        {
            ((UringEngine)_engine).CarriesStreams = false;
            Volatile.Write(ref _processor, -1); // it looks no more (RingThread.Placement): no other ring is to take it for one behind it
        }
    }

    /// <summary>Ring thread: the ring stops, and has told its streams (<see cref="IRingStream.RingStopping"/>).</summary>
    internal bool StreamsStopped => _streamsStopped;

    private void StreamCompleted(ulong userData, int result, uint flags)
    {
        _completedSinceSleep++;
        IRingStream? stream = _streams[(int)(uint)userData];
        if (stream is null)
            ThrowUnexpectedCompletion((int)(uint)userData, null);
        StreamOp op = UringEngine.OpOf(userData);
        stream.Completed(op, RaceWindow.Answer(op, result, flags), flags);
    }

    private const int Far = 6, Near = 3; // completions ahead: each takes 0.1 us or so, and a line of memory 0.1 to 0.2

    /// <summary>
    /// Ring thread: completion <paramref name="i"/> of the batch is next. Of those behind it, asks for the memory of one stream, then of what
    /// it refers to, once that one is there.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void LookAhead(Span<RingCompletion> batch, int i)
    {
        if (i + Near >= batch.Length)
            return;
        if (i + Far < batch.Length && (ulong)batch[i + Far].UserData is var far && far >= UringEngine.StreamBase)
            Prefetch.Lines(_streams[(int)(uint)far], 0, 4);
        if ((ulong)batch[i + Near].UserData is var near && near >= UringEngine.StreamBase)
            _streams[(int)(uint)near]?.Approaching();
    }

    /// <summary>Ring thread, stopping: every stream is told, once. False when they were already.</summary>
    private bool StopStreams()
    {
        if (_streamsStopped)
            return false;
        _streamsStopped = true;
        foreach (IRingStream? stream in _streams)
            stream?.RingStopping();
        return true;
    }

    // ---- What waits for the end of a batch --------------------------------------------------------------

    /// <summary>
    /// Ring thread: <paramref name="item"/> runs once the completions of the batch being handled all were. What a
    /// connection flushes several times in one piece of code leaves in one send that way.
    /// </summary>
    internal void Defer(IRingDeferred item)
    {
        if (_deferredCount == _deferred.Length)
            Array.Resize(ref _deferred, _deferredCount * 2);
        _deferred[_deferredCount++] = item;
    }

    /// <summary>Ring thread, for an item that runs: whether nothing else of its batch was deferred.</summary>
    internal bool DefersNothingElse => _deferredCount == 1;

    /// <summary>
    /// Runs what was deferred so far. What these items defer in turn waits for the next batch: one that always defers again
    /// does not keep the ring from its completions.
    /// </summary>
    private void RunDeferred()
    {
        int count = _deferredCount;
        for (int i = 0; i < count; i++)
        {
            IRingDeferred item = _deferred[i];
            _deferred[i] = null!;
            item.RunDeferred();
        }

        int left = _deferredCount - count;
        if (left > 0)
            Array.Copy(_deferred, count, _deferred, 0, left);
        _deferredCount = left;
    }

    // ---- What is long to send -----------------------------------------------------------------------------
    // The kernel copies what it is given to send, and the ring does nothing else meanwhile: 100 to 200 us for 1 MiB. Sent from the middle of a batch, the long answers leave before the short ones that are ready, and
    // before the ring has looked at what came while it sent: beside 8 downloads of 1 MiB, short answers waited for 0.8 ms (the median). So where there are short ones, they leave first, then one long one, then the ring
    // looks again: 0.05 ms. Where there are none, nobody gains by that, and answers of 16 to 64 KiB lose about a tenth of their throughput, most likely because what was just written has left the
    // processor's cache by the time it is sent. They leave at once there.

    /// <summary>
    /// What one connection sends in a turn of its ring, and half of that beside short answers. What ends within twice that leaves whole: an answer of 1 MiB from a file, in two parts, cost 20 % more. Tests have less.
    /// </summary>
    internal static int Share = 512 * 1024;

    /// <summary>The turns after a short answer during which others are expected: some milliseconds, beside long ones.</summary>
    private const int TurnsBesideShort = 64;

    private readonly Queue<IRingLong> _long = new();
    private long _shortTurn = long.MinValue / 2;
    private long _sentAtOnce; // in this turn, of what is long

    /// <summary>Ring thread: <paramref name="item"/> has a share of its own to send in this turn, once what is short left, or in a later one: each in its turn.</summary>
    internal void DeferLong(IRingLong item) => _long.Enqueue(item);

    /// <summary>Ring thread: something short leaves, whose peer waits for it.</summary>
    internal void SendsShort() => _shortTurn = Turns;

    private bool IsBesideShort => Turns - _shortTurn <= TurnsBesideShort;

    /// <summary>
    /// Ring thread: whether <paramref name="length"/> bytes may leave from the middle of the batch. Beside short answers, a quarter of a share in a turn, some 30 us: one of 16 KiB, whole, is hardly long.
    /// </summary>
    internal bool MaySendAtOnce(long length)
    {
        if (!IsBesideShort)
            return true;
        if (_sentAtOnce + length > Share / 4)
            return false;
        _sentAtOnce += length;
        return true;
    }

    /// <summary>The long ones, once a turn: each its share or, beside short ones, one of them.</summary>
    private bool SendLong()
    {
        int count = _long.Count;
        _sentAtOnce = 0;
        if (count == 0)
            return false;
        if (_engine.Unsubmitted > 0)
            Submit(); // the short ones
        bool besideShort = IsBesideShort;
        int share = besideShort ? Share / 2 : Share;
        for (long left = besideShort ? share : long.MaxValue; count > 0 && left > 0 && _long.TryDequeue(out IRingLong? item); count--) // one whose code blocks here has the ring go on from inside: it may have taken them all
            left -= item.SendShare(share);
        _stampedTurn = long.MinValue / 2; // the end of the last piece of code is not the beginning of the ring's rest
        return true;
    }

    // ---- The code of the application that a stream resumes -----------------------------------------------
    // It runs on the ring (RingThread.Requests) while its pieces are short. Those that hold the ring (they block, or
    // compute for long) for more than they are allowed (ChargeStreamCode) send the code of every stream of the ring to the
    // thread pool for a hundred times as long: whatever the application does, a ring loses a hundredth of its time to it,
    // and otherwise serves as a transport that always resumes on the pool. The backoff is the ring's and not an async
    // method's (RingThread.NoteOverrun): the method a stream resumes is its server's loop, the same for every request.

    private long _streamCodeAfter; // no code of a stream runs on this ring before that time (0: it may); written by the ring, a hint elsewhere
    private long _qualifiedHold;   // the last hold NoteHold judged to be its code's

    /// <summary>Pieces of a stream's code that held the ring and suspended it for the others (ring thread; read by diagnostics).</summary>
    internal long StreamHolds;

    /// <summary>Ring thread: whether the code a stream resumes may run here now, rather than on the thread pool.</summary>
    internal bool TakesStreamCode
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _streamCodeAfter == 0 || BackoffEnded();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool BackoffEnded()
    {
        if (Stopwatch.GetTimestamp() < _streamCodeAfter)
            return false;
        _streamCodeAfter = 0;
        return true;
    }

    /// <summary>
    /// Any thread: whether code posted to the ring for a stream would run there soon, as far as one can tell. Not while a
    /// piece holds it: that one may wait for this very code in a way that nobody is told of (a loop on Thread.Sleep).
    /// </summary>
    internal bool MayTakeCode => Volatile.Read(ref _streamCodeAfter) is var after && (after == 0 || Stopwatch.GetTimestamp() >= after) && !IsHeld;

    private static readonly long s_soon = Stopwatch.Frequency / 20_000; // 50 us
    private const int Crowded = 3 * 16;

    private int _completedSinceSleep;

    private void CountCrowd()
    {
        int crowd = _shared.Crowd;
        crowd += (_completedSinceSleep * 16 - crowd) >> 3;
        _completedSinceSleep = 0;
        if (crowd != _shared.Crowd)
            Volatile.Write(ref _shared.Crowd, crowd);
    }

    /// <summary>
    /// Any thread: whether a send, or the rest of a request, is better left to the ring than done elsewhere. Yes while the ring
    /// works, unless a piece of code holds it: the send leaves with what the ring sends already. Asleep, or looking for work, yes if it had several
    /// sockets to serve each time it woke: more will come while it wakes. With one connection, waking it costs more than
    /// it saves. A hint: the ring may fall asleep meanwhile.
    /// </summary>
    internal bool ShouldServeOthers
    {
        get
        {
            if (Volatile.Read(ref _shared.Sleeping) != 0)
                return Volatile.Read(ref _shared.Crowd) >= Crowded;
            long since = Volatile.Read(ref _shared.HeldSince);
            return since == 0 || Stopwatch.GetTimestamp() - since < s_soon;
        }
    }

    /// <summary>Any thread: whether the ring waits for work (a hint: it may wake, or fall asleep, meanwhile).</summary>
    internal bool IsAsleep => Volatile.Read(ref _shared.Sleeping) != 0;

    /// <summary>
    /// Any thread: hands work to the ring without waking it: it is done with whatever wakes the ring next. False once the
    /// ring has stopped.
    /// </summary>
    internal bool TryPostWithoutWaking(RingWorkItem item)
    {
        if (!TryPush(item))
            return false;
        Volatile.Write(ref _shared.LeftQuietly, 1); // after it is there: a ring that is about to sleep forgets this, then looks at what there is
        if (_stopping)
            Wake(); // it waits for this, perhaps. Pushed (a full fence) before this is read: if not, the stop's own wake comes after it
        return true;
    }
}
