using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

// Cross-thread entry points: admission, the inbox (a lock-free stack any thread pushes onto, taken whole by the
// ring), waking a sleeping ring, stopping it.
internal sealed partial class RingThread
{
    /// <summary>Any thread, before an operation is prepared: refuses it when too many already wait (QueueLimit).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Admit()
    {
        int limit = _view.QueueLimit;
        if (limit > 0 && Waiting >= limit)
            Refuse();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Refuse()
    {
        Interlocked.Increment(ref _shared.Refused);
        throw new RingOverloadedException(Waiting, _view.QueueLimit);
    }

    /// <summary>
    /// Hands a prepared operation to this ring: issued at once on the ring thread, posted from any other. Its file
    /// counts it until it completes. False when the file is disposed, or the pool: the operation goes back to the pool
    /// of operations unstarted (<see cref="RingFile.ThrowNotAccepted"/> says which).
    /// </summary>
    public bool Accept(IoOp op, bool onRing)
    {
        RingFile file = op.File!;
        if (!file.TryAddUse(Index))
        {
            GiveBackUnstarted(op);
            return false;
        }

        op.UseSlot = Index;
        if (op.Kind is OpKind.Write or OpKind.WriteGather && op.Target is null && op.Length != 0) // a RingWriter counts its own, padding left out
            file.NoteWrite(op.Offset + op.Length);

        if (onRing)
        {
            Issue(op);
            return true;
        }

        Interlocked.Increment(ref _shared.PostedOps);
        if (TryPost(op))
            return true;
        Interlocked.Decrement(ref _shared.PostedOps);
        file.ReleaseUse(Index);
        GiveBackUnstarted(op);
        return false;
    }

    // Nobody else gives back what it pinned. Kept, the caller's array stayed pinned for good, and the next scatter/gather
    // that took this operation wrote beyond its list of pages.
    private void GiveBackUnstarted(IoOp op)
    {
        op.Pin.Dispose();
        op.Pin = default;
        op.UnpinPages();
        Recycle(op);
    }

    private int _awaitsCut; // an operation of this ring waits for the end of a cut of its file (RingFile.CutAfterData)

    // Said before the cut is looked at again, both full fences: the thread that ends it sees one of the two, and wakes this ring
    private bool MustWaitForCut(RingFile file)
    {
        Interlocked.Exchange(ref _awaitsCut, 1);
        return file.IsBeingCut;
    }

    /// <summary>Any thread, after a cut: the ring looks again at the operations that waited for it.</summary>
    public void CutEnded()
    {
        if (Volatile.Read(ref _awaitsCut) != 0 && Interlocked.Exchange(ref _awaitsCut, 0) != 0)
            TryPost(new NoOp());
    }

    private bool DrainInbox()
    {
        int budget = 1024;
        bool any = false, taken = false;
        while (budget-- > 0)
        {
            RingWorkItem? item = _inboxBatch;
            if (item is null)
            {
                // Once per turn: what these items post waits for the next one, after the completions and the alarms
                if (taken || Volatile.Read(ref _shared.InboxHead) is null)
                    break;
                taken = true;
                item = TakeInbox();
            }

            _inboxBatch = item.NextInInbox;
            item.NextInInbox = null; // before it runs: it may be posted again
            Posted++;
            any = true;
            if (item.IsApplicationCode)
            {
                OuterPiece outer = EnterCode(item); // a code ring times the application's code (RingThread.Held)
                item.Execute();
                LeaveCode(outer);
                item.Ran();
            }
            else
            {
                item.Execute();
            }
        }

        return any;
    }

    /// <summary>Takes every item posted so far, in the order they were posted.</summary>
    private RingWorkItem TakeInbox()
    {
        RingWorkItem? lifo = Interlocked.Exchange(ref _shared.InboxHead, null);
        RingWorkItem? fifo = null;
        while (lifo is not null)
        {
            RingWorkItem? next = lifo.NextInInbox;
            lifo.NextInInbox = fifo;
            fifo = lifo;
            lifo = next;
        }

        return fifo!;
    }

    /// <summary>Nothing posted waits for the ring (exact on the ring thread, a hint elsewhere).</summary>
    private bool InboxEmpty => _inboxBatch is null && Volatile.Read(ref _shared.InboxHead) is null;

    /// <summary>Any thread: hands work to the ring thread; <see cref="ObjectDisposedException"/> once the ring has stopped.</summary>
    public void Post(RingWorkItem item)
    {
        if (!TryPost(item))
            ThrowStopped();
    }

    /// <summary>
    /// Any thread: hands work to the ring thread (one CAS) and wakes it if it sleeps; false once the ring has stopped
    /// and closed its inbox. An item is in one inbox at a time: an item that is reused must not be posted again before
    /// it has started running.
    /// </summary>
    public bool TryPost(RingWorkItem item)
    {
        if (!TryPush(item))
            return false;
        Wake();
        if (_codeRing)
            ReportIfHeld(); // what is posted waits behind the code that holds the ring: said while it lasts
        return true;
    }

    private bool TryPush(RingWorkItem item)
    {
        Debug.Assert(item.NextInInbox is null && Volatile.Read(ref _shared.InboxHead) != item, "A work item was posted twice.");
        RingWorkItem? head = Volatile.Read(ref _shared.InboxHead);
        while (true)
        {
            if (head == s_closed)
                return false;
            item.NextInInbox = head;
            RingWorkItem? seen = Interlocked.CompareExchange(ref _shared.InboxHead, item, head);
            if (seen == head)
                return true;
            head = seen;
        }
    }

    /// <summary>Ring thread, about to leave its loop: closes the inbox, unless something was posted meanwhile.</summary>
    private bool TryCloseInbox() =>
        _inboxBatch is null && Interlocked.CompareExchange(ref _shared.InboxHead, s_closed, null) is null;

    [System.Diagnostics.CodeAnalysis.DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowStopped() => throw new ObjectDisposedException(nameof(RingPool), "The pool was disposed.");

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void Wake()
    {
        if (Volatile.Read(ref _shared.Sleeping) == 1)
            WakeSleeping();
    }

    /// <summary>
    /// Out of line: the system call keeps its GC transition, and inlined into the caller it made every post (asleep or
    /// not) set up a P/Invoke frame and save eight registers.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void WakeSleeping()
    {
        if (Interlocked.Exchange(ref _shared.Sleeping, 0) == 1)
        {
            Volatile.Write(ref _shared.WokenAt, Stopwatch.GetTimestamp());
            RaceWindow.At(RaceWindow.WakeTaken);
            _engine.Wake();
        }
    }

    /// <summary>
    /// Any thread: the ring stops once what it was given has ended. What is still in flight a second later is
    /// cancelled, and what still waits fails (<see cref="Abandon"/>): a device that does not answer cannot hold it.
    /// </summary>
    public void Stop()
    {
        Volatile.Write(ref _stopAt, Stopwatch.GetTimestamp());
        _stopping = true;
        TryPost(new NoOp()); // wakes the ring
        ReleaseUnstarted();
    }

    private sealed class NoOp : RingWorkItem
    {
        public override void Execute()
        {
        }
    }
}
