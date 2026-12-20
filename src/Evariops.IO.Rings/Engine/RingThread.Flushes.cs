using System.Diagnostics;

namespace Evariops.IO.Rings;

// Shared flushes: concurrent flushes of a file wait for the next one, which serves them all (FlushGroup).
internal sealed partial class RingThread
{
    /// <summary>
    /// Concurrent flushes of a file share one flush. When no flush of the file (and mode) is in flight, this
    /// one leads: it starts now. Otherwise it waits (returns true) for the next flush, which starts as soon as the
    /// running one ends and serves every flush that waited for it (<see cref="FlushLeaderDone"/>). A flush that
    /// started before this one was issued may not cover the writes completed just before it; the next one does.
    /// </summary>
    private bool TryShareFlush(IoOp flush)
    {
        Debug.Assert(flush.Ring == this);
        FlushGroup group = flush.File!.FlushGroupFor(flush.FlushMode);
        object? state = Volatile.Read(ref group.State);
        while (true)
        {
            if (state is null)
            {
                // no flush of the file runs: this one leads
                object? seen = Interlocked.CompareExchange(ref group.State, FlushGroup.Running, null);
                if (seen is null)
                {
                    flush.FlushLeader = true;
                    return false;
                }

                state = seen;
                continue;
            }

            // one runs: wait for the next one, on the stack of waiting flushes
            flush.FlushNext = state as IoOp; // null under the Running sentinel
            object? previous = Interlocked.CompareExchange(ref group.State, flush, state);
            if (previous == state)
                break;
            state = previous;
        }

        _parkedFlushes++;
        return true;
    }

    /// <summary>
    /// A leading flush ended, before it completes (it may be recycled then): the flushes it served complete with its
    /// result, each on its own ring; the flushes issued while it ran elect the next leader, which starts on its ring.
    /// </summary>
    private void FlushLeaderDone(IoOp leader, int status)
    {
        leader.FlushLeader = false;
        for (IoOp? follower = leader.FlushFollowers; follower is not null;)
        {
            IoOp? next = follower.FlushNext; // read before it may complete and be recycled
            follower.FlushNext = null;
            follower.PostShared(IoOp.Posted.SharedFlushDone, status); // a parked flush is in no inbox: it carries itself
            follower = next;
        }

        leader.FlushFollowers = null;
        FlushGroup group = leader.File!.FlushGroupFor(leader.FlushMode);
        object? state = Volatile.Read(ref group.State);
        while (true)
        {
            if (state == FlushGroup.Running)
            {
                object? seen = Interlocked.CompareExchange(ref group.State, null, FlushGroup.Running);
                if (seen == FlushGroup.Running)
                    return; // nobody waited: the group is idle
                state = seen;
                continue;
            }

            // take every waiting flush; the group stays running: the next leader starts now
            object? previous = Interlocked.CompareExchange(ref group.State, FlushGroup.Running, state);
            if (previous == state)
                break;
            state = previous;
        }

        IoOp? waiting = (IoOp)state!, first = null; // the stack, latest first: reversed into issue order
        int count = 0;
        while (waiting is not null)
        {
            IoOp? next = waiting.FlushNext;
            waiting.FlushNext = first;
            first = waiting;
            waiting = next;
            count++;
        }

        IoOp nextLeader = first!;
        nextLeader.FlushLeader = true;
        nextLeader.FlushFollowers = nextLeader.FlushNext;
        nextLeader.FlushNext = null;
        SharedFlushes += count - 1;
        nextLeader.PostShared(IoOp.Posted.SharedFlushStart, 0);
    }

    /// <summary>Ring thread of <paramref name="flush"/>: the flush no longer waits for a shared flush.</summary>
    internal void Unpark(IoOp flush)
    {
        Debug.Assert(flush.Ring == this && IsCurrent);
        _parkedFlushes--;
    }
}

/// <summary>
/// The flushes of one file and one mode, across the rings: at most one in flight. Flushes issued while it runs wait
/// for the next one, started as soon as it ends: one flush serves them all, and each of them is still started after
/// it was issued, so it covers every write completed before it (RingThread.TryShareFlush).
/// </summary>
/// <remarks>
/// One word, changed by CAS: null when no flush runs, <see cref="Running"/> when one runs and none waits, otherwise
/// the latest flush that waits, on a stack linked by <see cref="IoOp.FlushNext"/>. Flushes push themselves; the leader
/// that ends takes the whole stack (no ABA: nothing else pops).
/// </remarks>
internal sealed class FlushGroup
{
    public static readonly object Running = new();

    public object? State;
}
