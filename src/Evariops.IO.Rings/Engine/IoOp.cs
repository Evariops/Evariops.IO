using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

internal enum OpKind : byte
{
    Read,
    Write,
    Flush,
    ReadScatter,
    WriteGather,

    /// <summary>Linux: room is made for the file's bytes from <see cref="IoOp.Offset"/> to <see cref="IoOp.End"/>, its length included.</summary>
    Allocate,

    /// <summary>Linux: the file ends at <see cref="IoOp.Offset"/>. It waits for nothing in its ring: what waits there may wait for it.</summary>
    Truncate,
}

/// <summary>
/// One pooled I/O operation and its awaitable. Recycled once its result is read (or by its target), so a
/// steady stream of operations allocates nothing.
/// </summary>
internal sealed class IoOp : RingWorkItem, IValueTaskSource, IValueTaskSource<int>, IValueTaskSource<IoLease>, IPoolCarrier
{
    private IPoolCarrier? _nextCaptive;

    ref IPoolCarrier? IPoolCarrier.NextCaptive => ref _nextCaptive;

    /// <summary>The ring that created the operation, and the only one it runs on: its index in that ring's registry links it in that ring's shared stack.</summary>
    public readonly RingThread Ring;
    public readonly int PoolIndex;

    public RingCompletionCore Core;

    public OpKind Kind;
    public bool WantsBuffer;          // read into a slab buffer of the ring
    public RingFile? File;
    public long Offset;
    public int Length;
    public long End;                  // of an Allocate; and of a RingWriter's write: where its data ends, padding left out
    public int Before;                // the bytes of the calls before this one, when the system transferred a part (RingThread.GoOn)
    public int Buffer = -1;           // slab buffer, -1 when the caller provides the memory
    public int Slot = -1;             // chunk of a scan window (the memory is then Address)
    public bool Direct;               // completed by a synchronous call on the ring thread (see RingThread.TryDirect)
    public nint Address;              // caller memory when Buffer == -1 (scatter/gather: the segment list)
    public MemoryHandle Pin;
    public RingMemory? CallerMemory;  // the caller memory is a RingMemory: the ring may register it (RingMemory.RegisteredIndex)
    public int RegisteredIndex = -1;  // that memory among the ring's registered buffers, set as the operation starts
    public bool WriteThrough;
    public int FlushMode;
    public IOpTarget? Target;
    public int UseSlot;               // the ring whose count of its file holds it until it completes (RingFile.TryAddUse)
    public int Tag;
    public int Result;                // HRESULT
    public int Bytes;
    public bool Done;
    public int InflightId = -1;
    public CancellationToken CancellationToken;
    public object? Watch;             // the ring's watch of its token (RingThread.Watch): one registration per token and ring
    public IoOp? WatchNext, WatchPrevious; // the operations of that watch, linked
    public long WaitPlace;            // its place in the queue where it waits in the ring (RingThread.OpQueue)
    public WaitsFor WaitsIn;
    public bool CancelWanted;         // in flight, to be cancelled when a cancellation in flight completes (RingThread.CancelDone)

    // Concurrent flushes of a file share one flush (RingThread.TryShareFlush): the flush in flight is the leader; the
    // flushes issued meanwhile wait for the next one, whose leader serves them as its followers (linked by FlushNext)
    public bool FlushLeader;
    public IoOp? FlushFollowers;
    public IoOp? FlushNext;

    /// <summary>What the operation does when its ring takes it from the inbox: start (it was posted by its caller), or the end of a wait for a shared flush.</summary>
    internal enum Posted : byte { Operation, SharedFlushStart, SharedFlushDone }

    /// <summary>What the operation waits for in its ring.</summary>
    internal enum WaitsFor : byte { Nothing, Slot, Buffer }

    private Posted _posted;

    private PageList? _pages;                                              // scatter/gather: made at the first one, kept
    private readonly OpTrace? _trace = TraceResets ? new OpTrace() : null; // EVARIOPS_IO_RINGS_TRACE_OPS=1

    /// <param name="ring">The ring it belongs to.</param>
    /// <param name="registered">Registered with the ring for good (its shared stack links it by index), or -1: collected once dropped.</param>
    public IoOp(RingThread ring, bool registered = true)
    {
        Ring = ring;
        PoolIndex = registered ? ring.OpRegistry.Register(this) : -1;
    }

    public bool Succeeded => Result >= 0;

    /// <summary>What every operation sets before it is handed to its ring (<see cref="Reset"/> leaves these).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Bind(RingFile file, OpKind kind, long offset, int length)
    {
        File = file;
        Kind = kind;
        Offset = offset;
        Length = length;
    }

    /// <summary>Reads into chunk <paramref name="slot"/> of a scan window.</summary>
    public void UseChunk(ScanWindow window, int slot)
    {
        Slot = slot;
        Address = window.Address(slot);
    }

    /// <summary>Scatter/gather: pins the pages and points <see cref="Address"/> at their segment list (<see cref="PageList.Set"/>).</summary>
    public void SetPages(ReadOnlySpan<Memory<byte>> pages)
    {
        PageList list = _pages ??= new PageList();
        list.Set(pages);
        Address = list.Address;
    }

    /// <summary>Scatter/gather: entries in the segment list.</summary>
    public int Segments => _pages!.Count;

    public void UnpinPages() => _pages?.Unpin();

    /// <summary>The first <paramref name="bytes"/> are written, or read: the operation is the rest. False when it is still the whole.</summary>
    public bool Advance(int bytes)
    {
        if (Kind is OpKind.WriteGather or OpKind.ReadScatter)
        {
            bytes = _pages!.Skip(bytes);
            Address = _pages.Address;
        }
        else
        {
            Address += bytes;
        }

        Before += bytes;
        Offset += bytes;
        Length -= bytes;
        return bytes != 0;
    }

    /// <summary>
    /// The operation is the whole one again. Returns the bytes transferred in all, <paramref name="bytes"/> by the last call. Its offset is again that of the first, if it <paramref name="isWhole"/>: a failure is that of the
    /// part that failed.
    /// </summary>
    public int EndRest(int bytes, bool isWhole)
    {
        int before = Before;
        Before = 0;
        Length += before;
        if (isWhole)
            Offset -= before;
        return before + bytes;
    }

    /// <summary>An operation requested from outside the ring arrives here, on the ring thread.</summary>
    public override void Execute()
    {
        Note(Ev.Execute);
        if (!Ring.IsCurrent)
            ThrowWrongRing();
        if (File is null)
            ThrowReset();
        if (_posted == Posted.Operation)
            Ring.IssuePosted(this);
        else
            ExecuteShared();
    }

    /// <summary>
    /// Any thread: a flush parked on its ring waiting for a shared flush (it is in no inbox) is posted there to start
    /// (it leads the next flush) or to complete with the leader's <paramref name="status"/>. The operation is its own
    /// work item: nothing is allocated per flush.
    /// </summary>
    internal void PostShared(Posted what, int status)
    {
        _posted = what;
        Result = status; // read by the ring after it takes the inbox (the post's CAS publishes it)
        Ring.Post(this);
    }

    private void ExecuteShared()
    {
        Posted what = _posted;
        _posted = Posted.Operation;
        Ring.Unpark(this);
        if (what == Posted.SharedFlushStart)
            Ring.Issue(this);
        else
            Complete(Result, 0);
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowWrongRing() =>
        throw new InvalidOperationException($"I/O operation of ring {Ring.Index} executed on ring {RingThread.Current?.Index}.");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowReset() =>
        throw new InvalidOperationException($"A reset I/O operation was executed on ring {Ring.Index} (version {Core.Version}).{History()}");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowCompletedTwice() =>
        throw new InvalidOperationException($"I/O operation completed twice (ring {Ring.Index}, offset {Offset}).{History()}");

    // Diagnostics for lifetime bugs: EVARIOPS_IO_RINGS_TRACE_OPS=1 keeps a cheap history of the last 64 events of each
    // operation (event, version, thread, in-flight id).
    internal static readonly bool TraceResets = Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_TRACE_OPS") == "1";

    internal enum Ev : byte { Rent = 1, Post, Execute, Start, Complete, OnCompleted, GetResult, Recycle }


    /// <summary>
    /// Records an event when tracing (eight per operation). The test is on a static read-only field, which tiered
    /// compilation turns into a constant: the call disappears. On an instance field it stayed a call wherever the
    /// profile did not inline the whole body.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void Note(Ev e)
    {
        if (TraceResets)
            NoteTraced(e);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void NoteTraced(Ev e) => _trace?.Record(e, Core.Version, InflightId);

    internal string History() => _trace?.ToString() ?? " (set EVARIOPS_IO_RINGS_TRACE_OPS=1 for the history)";

    /// <summary>Ring thread: the operation finished (or could not start).</summary>
    public void Complete(int hr, int bytes)
    {
        Note(Ev.Complete);
        if (Done)
            ThrowCompletedTwice();
        File!.ReleaseUse(UseSlot); // counted since it was handed to its ring (RingThread.Accept), in that ring's count
        Result = hr;
        Bytes = bytes;
        Done = true;
        Pin.Dispose();
        Pin = default;
        _pages?.Unpin();

        if (Target is { } target)
        {
            target.OnOpCompleted(this);
            return;
        }

        // A failure too: its exception is made by GetResult, on the caller's thread rather than the ring's
        if (TraceResets)
            SignalTraced();
        else
            Core.SetResult(Ring, this);
    }

    /// <summary>The signal with the operation's history added to a failure (EVARIOPS_IO_RINGS_TRACE_OPS=1): no exception handler on the usual path.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void SignalTraced()
    {
        try
        {
            Core.SetResult(Ring, this);
        }
        catch (InvalidOperationException e)
        {
            throw new InvalidOperationException(e.Message + History(), e);
        }
    }

    /// <summary>Thread pool: the awaiter's continuation, when the ring handed it over instead of running it inline.</summary>
    void IThreadPoolWorkItem.Execute() => Core.RunQueued();

    private bool Canceled => Result == HRESULT_OPERATION_ABORTED && CancellationToken.IsCancellationRequested;

    /// <summary>The operation did not complete because its pool was disposed (COR_E_OBJECTDISPOSED).</summary>
    public const int StatusPoolDisposed = unchecked((int)0x80131622);

    public Exception ToException() =>
        Canceled ? new OperationCanceledException(CancellationToken)
        : Result == StatusPoolDisposed ? new ObjectDisposedException(nameof(RingPool), "The pool was disposed before the operation completed.")
        : new IoRingException(Result, Offset, lost: (Kind == OpKind.Flush || WriteThrough) && File?.LostStatus == Result);

    /// <summary>Clears the operation before it goes back to a pool.</summary>
    public void Reset()
    {
        File = null;
        Target = null;
        Buffer = -1;
        Slot = -1;
        Direct = false;
        Address = 0;
        CallerMemory = null;
        RegisteredIndex = -1;
        WantsBuffer = false;
        WriteThrough = false;
        FlushLeader = false;
        FlushFollowers = null;
        FlushNext = null;
        Done = false;
        Result = 0;
        Bytes = 0;
        Tag = 0;
        CancellationToken = default;
        Watch = null;
        CancelWanted = false;
        Before = 0;
        Core.Reset();
    }

    // ---- IValueTaskSource -----------------------------------------------------------------------

    public ValueTaskSourceStatus GetStatus(short token)
    {
        ValueTaskSourceStatus status = Core.GetStatus(token);
        if (status == ValueTaskSourceStatus.Succeeded && Result < 0) // completed: the signal published Result
            return Canceled ? ValueTaskSourceStatus.Canceled : ValueTaskSourceStatus.Faulted;
        return status;
    }

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        Note(Ev.OnCompleted);
        Core.OnCompleted(Ring, this, continuation, state, token, flags);
    }

    void IValueTaskSource.GetResult(short token)
    {
        Note(Ev.GetResult);
        Core.ValidateCompleted(token); // a pending operation must never be recycled
        try
        {
            if (Result < 0)
                throw ToException();
        }
        finally
        {
            Ring.Recycle(this);
        }
    }

    int IValueTaskSource<int>.GetResult(short token)
    {
        Note(Ev.GetResult);
        Core.ValidateCompleted(token); // a pending operation must never be recycled
        try
        {
            if (Result < 0)
                throw ToException();
            return Bytes;
        }
        finally
        {
            Ring.Recycle(this);
        }
    }

    IoLease IValueTaskSource<IoLease>.GetResult(short token)
    {
        Note(Ev.GetResult);
        Core.ValidateCompleted(token); // a pending operation must never be recycled
        int buffer = Buffer;
        Buffer = -1;
        try
        {
            if (Result < 0)
            {
                if (buffer >= 0)
                    Ring.ReleaseBuffer(buffer);
                throw ToException();
            }

            if (Bytes == 0)
            {
                // The end of the file: an empty lease that holds no buffer (its Dispose does nothing)
                if (buffer >= 0)
                    Ring.ReleaseBuffer(buffer);
                return default;
            }

            return new IoLease(Ring, Ring.LeaseOf(buffer), Bytes);
        }
        finally
        {
            Ring.Recycle(this);
        }
    }
}
