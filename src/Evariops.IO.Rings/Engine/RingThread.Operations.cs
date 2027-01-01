using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

// Operations: renting and recycling them, starting them (or making them wait in the ring until a slot or a buffer
// frees up), and reaping their completions.
//
// An operation waits for one thing at a time, in the queue of what it lacks: a read that waits for a buffer does not
// hold back the operations behind it, which need a slot only (the writes that would give buffers back, for one).
internal sealed partial class RingThread
{
    /// <summary>Ring thread: an operation posted by <see cref="Accept"/> arrives.</summary>
    public void IssuePosted(IoOp op)
    {
        Volatile.Write(ref _takenOps, _takenOps + 1);
        Issue(op);
    }

    /// <summary>
    /// The batches of completions a ring that carries sockets handles before it looks at the rest of its work. Peers that
    /// answer at once keep completions coming for ever: a connection just accepted, or a response written on the thread
    /// pool, waited up to half a second in the inbox of a busy ring. It goes to its inbox after any batch if something is there.
    /// </summary>
    private const int BatchesPerTurn = 8;

    private int Reap()
    {
        int reaped = 0, batches = 0;
        IoOp?[] inflight = _inflight;
        Span<RingCompletion> batch = _reaped;
        while (true)
        {
            int unsubmitted = _engine.Unsubmitted;
            long t0 = unsubmitted > 0 && _engine.SubmitWhenFetching ? Stopwatch.GetTimestamp() : 0;
            int n = _engine.TryPopMany(batch);
            if (t0 != 0 && _engine.Unsubmitted < unsubmitted && _codeStamp != 0)
                _codeStamp += Stopwatch.GetTimestamp() - t0; // the submission is not the next piece of ring code's time
            if (n == 0)
                break;
            if (_streamCount > 0)
                Volatile.Write(ref _tookInAt, Stopwatch.GetTimestamp());
            reaped += n;
            for (int i = 0; i < n; i++)
            {
                RingCompletion cqe = batch[i];
                nuint userData = cqe.UserData;
                if (userData >= (nuint)inflight.Length)
                {
                    if ((ulong)userData >= UringEngine.StreamBase)
                    {
                        LookAhead(batch[..n], i);
                        StreamCompleted(userData, cqe.Status, (uint)cqe.Bytes); // a socket's: its result and its flags
                        continue;
                    }

                    if (userData - CancelBase < (nuint)inflight.Length)
                        CancelDone((int)(userData - CancelBase));
                    continue;
                }

                int id = (int)userData;
                IoOp? op = inflight[id];
                if (op is null || op.InflightId != id)
                    ThrowUnexpectedCompletion(id, op);
                inflight[id] = null;
                FreeId(id);
                op.InflightId = -1;
                (int status, int bytes) = RaceWindow.Answer(op, ReadAtEndIsZero(cqe.Status, op.Kind), cqe.Bytes);
                Finish(op, status, bytes); // may resume an awaiter inline (and recycle op)
            }

            RunDue(); // RingThread.Requests: from here on, nothing of this batch is in the middle of anything
            if (_deferredCount > 0)
                RunDeferred(); // RingThread.Streams
            ReceiveBuffers?.Refill();
            if (_streamCount > 0 && (Volatile.Read(ref _shared.InboxHead) is not null || ++batches == BatchesPerTurn))
                break;
        }

        Completions += reaped;
        return reaped;
    }

    /// <summary>
    /// Ring thread: the operation ended (completed, failed, or cancelled before it started). Its token is no longer
    /// watched for it, the flushes it served complete, then it completes.
    /// </summary>
    private void Finish(IoOp op, int status, int bytes)
    {
        if (ReferenceEquals(op, _soloProbe))
            SoloProbeDone(status);
        if (bytes != op.Length && status >= 0 && op.Kind <= OpKind.WriteGather)
        {
            if (op.Kind is OpKind.Write or OpKind.WriteGather)
            {
                WriteRest(op, bytes);
                return;
            }

            if (bytes > 0 && IsNotTheEnd(op, bytes))
            {
                GoOn(op, bytes);
                return;
            }
        }

        if (op.Before != 0)
            bytes = op.EndRest(bytes, isWhole: status >= 0);
        if (_abandoned && status == HRESULT_OPERATION_ABORTED && !op.CancellationToken.IsCancellationRequested)
            status = IoOp.StatusPoolDisposed; // cancelled by the stop of its pool, not by its token
        if (op.Watch is not null)
            Unwatch(op);
        if (op.CancelWanted)
        {
            op.CancelWanted = false;
            _cancelsWanted--;
        }

        if (op.Kind is not (OpKind.Read or OpKind.ReadScatter))
        {
            if (status < 0)
                op.File!.NoteFailure(op.Kind, op.WriteThrough, status); // before anybody hears of it
            else if (bytes > 0 && op.Kind is OpKind.Write or OpKind.WriteGather) // before it is counted no more: a cut that finds nothing under way goes by it
                op.File!.NoteWritten(op.Target is null ? op.Offset + bytes : op.End);
        }

        if (op.FlushLeader)
            FlushLeaderDone(op, status);
        op.Complete(status, bytes);
    }

    /// <summary>
    /// The system wrote a part (a file system about to be full, 2 GiB less 4 KiB at most in one call): the rest is issued,
    /// and fails with the reason if it cannot be written. Handed to the caller as a count that callers do not look at, it
    /// was a lost write; every write of .NET writes everything or fails.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void WriteRest(IoOp op, int bytes)
    {
        if (bytes == 0)
            Finish(op, WriteFault, 0);
        else
            GoOn(op, bytes);
    }

    private const int WriteFault = unchecked((int)0x8007001D); // ERROR_WRITE_FAULT

    /// <summary>
    /// A read gave fewer bytes than it was asked for: whether the file has more. One that a disk fails in the middle of gives what comes before, without a word, as does one of 2 GiB or more: taken for the end of the file, a scan
    /// ended there, and a copy was short, with no error. Read on, the rest comes, or the error. One more call to the kernel, for a short read alone: to read again instead would be one more round trip at the end of each file.
    /// What is no file has no length, and no more to give. Windows fails such a read as a whole.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool IsNotTheEnd(IoOp op, int bytes)
    {
        RingFile file = op.File!;
        return !OperatingSystem.IsWindows() && (bytes & (file.Alignment - 1)) == 0 // the end, for a file that bypasses the cache: it is read by whole sectors
            && op.Offset + bytes < file.LengthOfData();
    }

    /// <summary>The rest of an operation that transferred a part is issued, as the same operation: it ends as one, with all its bytes or with the reason.</summary>
    private void GoOn(IoOp op, int bytes)
    {
        if (!op.Advance(bytes))
        {
            Finish(op, WriteFault, 0); // less than a page of a gather (Windows)
            return;
        }

        if (op.Direct)
        {
            op.Direct = false;
            Interlocked.Decrement(ref _shared.UnconsumedDirect);
        }

        Issue(op);
    }

    // Failures that cannot happen unless the library is broken, thrown out of line: the interpolated messages kept
    // in the hot methods cost a stack frame cleared on every call.
    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowUnexpectedCompletion(int id, IoOp? op) =>
        throw new InvalidOperationException($"Ring {Index}: completion for id {id} but the slot holds {(op is null ? "nothing" : $"an operation with id {op.InflightId}")}.");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private void ThrowNotStartable(IoOp op) =>
        throw new InvalidOperationException($"Ring {Index}: starting an operation that is in flight ({op.InflightId}), done ({op.Done}) or reset ({op.File is null}).{op.History()}");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowRecycledTwice(IoOp op) =>
        throw new InvalidOperationException("An I/O operation was recycled twice." + op.History());

    /// <summary>
    /// A read that starts at or beyond the end of the file transfers 0 bytes on Linux and fails with ERROR_HANDLE_EOF on
    /// Windows: the library reports 0 bytes on both, as every read API of .NET does, so that a loop that reads until 0
    /// ends (a read that crosses the end stays short). The one place for completions and direct calls alike.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int ReadAtEndIsZero(int status, OpKind kind) =>
        status == HRESULT_HANDLE_EOF && kind is OpKind.Read or OpKind.ReadScatter ? 0 : status;

    /// <summary>Rents an operation for the ring thread (no lock).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public IoOp RentOp()
    {
        Debug.Assert(IsCurrent);
        int count = _opsCount;
        if (count > 0)
        {
            _opsCount = count - 1;
            return _ops[count - 1]; // the slot keeps its reference: every operation stays reachable from the registry anyway
        }

        return RentSharedOp();
    }

    /// <summary>Rents an operation from any thread: from the ring's shared stack (lock-free).</summary>
    public IoOp RentSharedOp() => _sharedOps.TryPop(OpRegistry, out int index) ? OpRegistry[index] : NewOp();

    /// <summary>A new operation, registered while the ring has fewer than its working set (RegisteredOps).</summary>
    private IoOp NewOp() => new(this, registered: OpRegistry.Count < _maxRegistered);

    /// <summary>Returns an operation of this ring to its pools, from any thread.</summary>
    public void Recycle(IoOp op)
    {
        Debug.Assert(op.Ring == this);
        op.Note(IoOp.Ev.Recycle);
        if (op.File is null)
            ThrowRecycledTwice(op);
        if (op.Direct)
            Interlocked.Decrement(ref _shared.UnconsumedDirect);
        op.Reset();
        if (IsCurrent)
        {
            // Operations rented off-ring whose awaiter resumed here would pile up for ever in the ring's own
            // stack (flows that end after one operation): beyond a working set, they go back to the shared stack.
            int count = _opsCount;
            if (count < _opsCap)
            {
                _ops[count] = op;
                _opsCount = count + 1;
                return;
            }
        }

        if (op.PoolIndex >= 0)
            _sharedOps.Push(OpRegistry, op.PoolIndex);
        // otherwise an operation beyond the working set: dropped, the collector takes it
    }

    /// <summary>Ring thread: starts the operation, or makes it wait (in order) for what it lacks.</summary>
    public void Issue(IoOp op)
    {
        Debug.Assert(IsCurrent);
        if (op.WantsBuffer && op.Buffer < 0 && _bufferWaits.Count > 0)
            WaitForBuffer(op); // behind the operations that already wait for one
        else if (_slotWaits.Count > 0 && op.Kind != OpKind.Truncate)
            WaitForSlot(op);
        else
            Start(op);
    }

    private void Start(IoOp op)
    {
        switch (TryStart(op))
        {
            case Outcome.NoSlot:
                WaitForSlot(op);
                break;
            case Outcome.NoBuffer:
                WaitForBuffer(op);
                break;
        }
    }

    private enum Outcome : byte { Started, NoSlot, NoBuffer }

    /// <summary>Starts the operation (or ends it: cancelled, failed to build), unless it lacks a slot or a buffer.</summary>
    private Outcome TryStart(IoOp op)
    {
        if (op.InflightId >= 0 || op.Done || op.File is null)
            ThrowNotStartable(op);
        if (op.CancellationToken.IsCancellationRequested)
        {
            Finish(op, HRESULT_OPERATION_ABORTED, 0);
            return Outcome.Started;
        }

        if (_abandoned) // code that lives on this ring and goes on issuing operations kept a stopped pool alive
        {
            Finish(op, IoOp.StatusPoolDisposed, 0);
            return Outcome.Started;
        }

        if ((op.Kind == OpKind.Flush || op.WriteThrough) && op.File!.LostStatus is < 0 and int lost)
        {
            Finish(op, lost, 0); // the system would say that all is well (RingFile.NoteFailure)
            return Outcome.Started;
        }

        if (op.Kind is OpKind.Write or OpKind.WriteGather && op.File!.IsBeingCut && MustWaitForCut(op.File))
            return Outcome.NoSlot; // waits here, as for a slot

        // A flush issued while another flush of its file runs waits for the next one, which serves them all.
        if (op.Kind == OpKind.Flush && _shareFlushes && !op.FlushLeader && !op.CancellationToken.CanBeCanceled && TryShareFlush(op))
            return Outcome.Started;

        // An operation issued while nothing else is in flight, several times in a row, each one after the
        // result of the previous one was read: a dependent flow (a commit loop, a chain of lookups). The I/O
        // ring has nothing to batch for it; a synchronous call is the shortest path through the kernel.
        // The streak saturates (a ring that runs only solo operations would otherwise wrap it after 2^31 of them).
        if (op.Kind > OpKind.WriteGather)
        {
            // Says nothing of how fast the device is
        }
        else if (_engine.InFlight == 0 && _slotWaits.Count == 0 && _bufferWaits.Count == 0)
        {
            if ((_soloStreak > DirectAfter || ++_soloStreak > DirectAfter) && _directIo && TryDirect(op))
                return Outcome.Started;
            if (_directIo && _soloProbe is null)
                ProbeSolo(op); // timed through the I/O ring: a slow device turns direct calls off before the first one
        }
        else if (_soloStreak != 0)
        {
            _soloStreak = 0;
            ForgetSoloTimes(); // the flow is not alone any more: its next streak is timed afresh
        }

        if (_freeIdCount == 0)
            return Outcome.NoSlot;
        if (op.WantsBuffer && op.Buffer < 0)
        {
            if (_freeBufferCount == 0)
                return Outcome.NoBuffer;
            op.Buffer = TakeBuffer();
        }

        if (op.CallerMemory is { } memory)
            op.RegisteredIndex = memory.RegisteredIndex(this); // registered with this ring the first time it brings it

        int id = _freeIds[--_freeIdCount];
        nint handle = op.File!.HandleFor(this);
        int hr = _engine.TryBuild(op, handle, (nuint)id);
        if (hr < 0)
        {
            _freeIds[_freeIdCount++] = id;
            Finish(op, hr, 0);
            return Outcome.Started;
        }

        _inflight[id] = op;
        op.InflightId = id;
        _inflightFiles[id] = handle; // what a cancellation names (the ring's handle for the file may change meanwhile)
        op.Note(IoOp.Ev.Start);
        if (op.CancellationToken.CanBeCanceled && op.Watch is null)
            Watch(op);
        return Outcome.Started;
    }

    private void WaitForSlot(IoOp op)
    {
        if (op.Kind == OpKind.Truncate)
            _slotWaits.EnqueueFirst(op); // behind a write that waits for this very cut, neither would ever start
        else
            _slotWaits.Enqueue(op);
        if (op.CancellationToken.CanBeCanceled && op.Watch is null)
            Watch(op); // a cancellation ends it where it waits
    }

    private void WaitForBuffer(IoOp op)
    {
        _bufferWaits.Enqueue(op);
        if (op.CancellationToken.CanBeCanceled && op.Watch is null)
            Watch(op);
        _shared.BuffersWanted = 1; // read by other threads after they give a buffer back; Sleep looks at the bitmap again behind a barrier
    }

    /// <summary>Ring thread: starts what waits, as buffers and slots free up.</summary>
    private void StartWaiting()
    {
        // The operations that wait for a buffer take the free ones in order, then need a slot like any other
        while (_bufferWaits.Count > 0 && _freeBufferCount > 0)
        {
            IoOp op = _bufferWaits.Dequeue();
            op.Buffer = TakeBuffer();
            if (_slotWaits.Count > 0)
                _slotWaits.Enqueue(op);
            else
                Start(op);
        }

        while (_slotWaits.Count > 0)
        {
            // Out of the queue first: one that ends at once resumes its caller, which may issue it again
            IoOp op = _slotWaits.Dequeue();
            Outcome outcome = TryStart(op);
            if (outcome == Outcome.NoSlot)
            {
                _slotWaits.PutBack(op);
                break;
            }

            if (outcome == Outcome.NoBuffer)
                WaitForBuffer(op);
        }

        if (_bufferWaits.Count == 0)
            _shared.BuffersWanted = 0;
    }

    /// <summary>
    /// Operations waiting in the ring, first in first out (ring thread; the count is read by other threads, as an
    /// approximation). A cancellation takes an operation out of the middle: its place stays empty until it comes to the
    /// front, or until the queue is full.
    /// </summary>
    private struct OpQueue(int capacity, IoOp.WaitsFor what)
    {
        private const int KeptCapacity = 1024;         // emptied after a burst, a larger queue goes back to its first size
        private IoOp?[] _items = new IoOp?[capacity];  // a power of 2
        private long _head, _tail;                     // places: they only go up, an operation keeps its own (IoOp.WaitPlace)
        public int Count;                              // operations, empty places left out

        public void Enqueue(IoOp op)
        {
            if (_tail - _head == _items.Length)
                MakeRoom();
            op.WaitPlace = _tail;
            op.WaitsIn = what;
            _items[_tail++ & (_items.Length - 1)] = op;
            Count++;
        }

        /// <summary>In front of all those that wait.</summary>
        public void EnqueueFirst(IoOp op)
        {
            if (_tail - _head == _items.Length)
                MakeRoom();
            PutBack(op);
        }

        /// <summary>Takes out the first one (there is one).</summary>
        public IoOp Dequeue()
        {
            int mask = _items.Length - 1;
            while (true)
            {
                if (_items[_head++ & mask] is { } op)
                {
                    Remove(op);
                    return op;
                }
            }
        }

        /// <summary>Puts the operation just taken out back in front: nothing was added meanwhile.</summary>
        public void PutBack(IoOp op)
        {
            op.WaitPlace = --_head;
            op.WaitsIn = what;
            _items[_head & (_items.Length - 1)] = op;
            Count++;
        }

        /// <summary>Takes out an operation that is in the queue, wherever it is.</summary>
        public void Remove(IoOp op)
        {
            _items[op.WaitPlace & (_items.Length - 1)] = null;
            op.WaitsIn = IoOp.WaitsFor.Nothing;
            if (--Count != 0)
                return;
            _head = _tail; // nothing but empty places
            if (_items.Length > KeptCapacity)
                _items = new IoOp?[capacity];
        }

        // Twice the places, unless half of them are empty ones: closed up then
        private void MakeRoom()
        {
            var items = new IoOp?[Count > _items.Length / 2 ? _items.Length * 2 : _items.Length];
            int kept = 0;
            for (long i = _head; i < _tail; i++)
            {
                if (_items[i & (_items.Length - 1)] is { } op)
                {
                    op.WaitPlace = kept;
                    items[kept++] = op;
                }
            }

            _items = items;
            _head = 0;
            _tail = kept;
        }

        /// <summary>Room for operations (tests).</summary>
        public readonly int Capacity => _items.Length;
    }
}
