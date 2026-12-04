using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

// Operations: renting and recycling them, starting them (or queuing them until a slot or a buffer frees up), and
// reaping their completions.
internal sealed partial class RingThread
{
    /// <summary>Ring thread: an operation posted by <see cref="PostOperation"/> arrives.</summary>
    public void IssuePosted(IoOp op)
    {
        Volatile.Write(ref _takenOps, _takenOps + 1);
        Issue(op);
    }

    private int Reap()
    {
        int reaped = 0;
        IoOp?[] inflight = _inflight;
        Span<RingCompletion> batch = _reaped;
        int n;
        while ((n = _engine.TryPopMany(batch)) > 0)
        {
            reaped += n;
            for (int i = 0; i < n; i++)
            {
                RingCompletion cqe = batch[i];
                nuint userData = cqe.UserData;
                if (userData >= (nuint)inflight.Length)
                {
                    if (userData == CancelUserData)
                        _cancelsInFlight--;
                    continue;
                }

                int id = (int)userData;
                IoOp? op = inflight[id];
                if (op is null || op.InflightId != id)
                    ThrowUnexpectedCompletion(id, op);
                inflight[id] = null;
                _freeIds[_freeIdCount++] = id;
                op.InflightId = -1;
                if (op.Watch is not null)
                    Unwatch(op);
                int status = LinuxEndOfFile(cqe.Status, cqe.Bytes, op);
                if (op.FlushLeader)
                    FlushLeaderDone(op, status);
                op.Complete(status, cqe.Bytes); // may resume an awaiter inline (and recycle op)
            }
        }

        Completions += reaped;
        return reaped;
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
    /// A read that starts at or beyond the end of the file fails with ERROR_HANDLE_EOF on Windows and transfers
    /// 0 bytes on Linux: the library reports the Windows error on both (a read that crosses the end stays short).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int LinuxEndOfFile(int status, int bytes, IoOp op) =>
        OperatingSystem.IsLinux() && status == 0 && bytes == 0 && op.Length != 0 && op.Kind is OpKind.Read or OpKind.ReadScatter
            ? HRESULT_HANDLE_EOF
            : status;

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
    public IoOp RentSharedOp() => _sharedOps.TryPop(OpRegistry, out int index) ? OpRegistry[index] : new IoOp(this);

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

        _sharedOps.Push(OpRegistry, op.PoolIndex);
    }

    /// <summary>Ring thread: starts the operation, or queues it until a slot or a buffer frees up.</summary>
    public void Issue(IoOp op)
    {
        Debug.Assert(IsCurrent);
        if (_pendingCount == 0 && TryStart(op))
            return;
        EnqueuePending(op);
    }

    private bool TryStart(IoOp op)
    {
        if (op.InflightId >= 0 || op.Done || op.File is null)
            ThrowNotStartable(op);
        if (op.CancellationToken.IsCancellationRequested)
        {
            op.Complete(HRESULT_OPERATION_ABORTED, 0);
            return true;
        }

        // A flush issued while another flush of its file runs waits for the next one, which serves them all.
        if (op.Kind == OpKind.Flush && _shareFlushes && !op.FlushLeader && !op.CancellationToken.CanBeCanceled && TryShareFlush(op))
            return true;

        // An operation issued while nothing else is in flight, several times in a row, each one after the
        // result of the previous one was read: a dependent flow (a commit loop, a chain of lookups). The I/O
        // ring has nothing to batch for it; a synchronous call is the shortest path through the kernel.
        if (_engine.InFlight == 0 && _pendingCount == 0)
        {
            if (++_soloStreak > DirectAfter && _directIo && TryDirect(op))
                return true;
        }
        else
        {
            _soloStreak = 0;
        }

        if (_freeIdCount == 0)
            return false;
        if (op.WantsBuffer && op.Buffer < 0)
        {
            if (_freeBufferCount == 0)
            {
                _shared.BuffersWanted = 1; // read by other threads after they enqueue a buffer; Sleep re-checks that queue behind a barrier
                return false;
            }

            op.Buffer = TakeBuffer();
        }

        int id = _freeIds[--_freeIdCount];
        int hr = _engine.TryBuild(op, op.File!.HandleFor(this), (nuint)id);
        if (hr < 0)
        {
            _freeIds[_freeIdCount++] = id;
            if (op.FlushLeader)
                FlushLeaderDone(op, hr);
            op.Complete(hr, 0);
            return true;
        }

        _inflight[id] = op;
        op.InflightId = id;
        op.Note(IoOp.Ev.Start);
        if (op.CancellationToken.CanBeCanceled)
            Watch(op);
        return true;
    }

    private void EnqueuePending(IoOp op)
    {
        if (_pendingCount == _pending.Length)
        {
            var bigger = new IoOp[_pending.Length * 2];
            for (int i = 0; i < _pendingCount; i++)
                bigger[i] = _pending[(_pendingHead + i) & (_pending.Length - 1)];
            _pending = bigger;
            _pendingHead = 0;
        }

        _pending[(_pendingHead + _pendingCount) & (_pending.Length - 1)] = op;
        _pendingCount++;
    }

    private void IssuePending()
    {
        while (_pendingCount > 0)
        {
            IoOp op = _pending[_pendingHead];
            if (!TryStart(op))
                break;
            _pending[_pendingHead] = null!;
            _pendingHead = (_pendingHead + 1) & (_pending.Length - 1);
            _pendingCount--;
        }

        if (_pendingCount == 0)
            _shared.BuffersWanted = 0;
    }
}
