using System.Diagnostics;
using System.Numerics;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

// Direct I/O: single operations issued one after the other on an idle ring run as synchronous calls on a file handle
// of the ring, the shortest path through the kernel for a dependent flow. Code that lives on a ring makes the call on
// the ring's thread (it would wait for the operation anyway). With RingPoolOptions.CallerDirect, ordinary code makes
// it on its own thread: the ring is never held, and the result needs no thread hop.
internal sealed partial class RingThread
{
    private bool TryDirect(IoOp op)
    {
        bool linux = OperatingSystem.IsLinux();
        if (op.Target is not null || op.CancellationToken.CanBeCanceled || !(op.Kind is OpKind.Read or OpKind.Write || (linux && op.Kind == OpKind.Flush))
            || Volatile.Read(ref _shared.UnconsumedDirect) != 0 || !InboxEmpty)
            return false;
        if (_directOffUntil != 0 && Stopwatch.GetTimestamp() < _directOffUntil)
            return false;
        if (_callerDirect && Interlocked.CompareExchange(ref _shared.DirectClaim, 1, 0) != 0)
            return false; // a caller is in a direct call of this ring: its handles are that caller's until it returns
        nint handle = op.File!.DirectHandleFor(this, op.WriteThrough); // opens the file object the first time
        if (handle == 0 || (op.WantsBuffer && op.Buffer < 0 && _freeBufferCount == 0))
        {
            ReleaseDirectClaim();
            return false;
        }

        long t0 = Stopwatch.GetTimestamp();
        if (op.WantsBuffer && op.Buffer < 0)
            op.Buffer = TakeBuffer();
        nint memory = op.Buffer >= 0 ? _engine.Buffer(op.Buffer) : op.Address;
        int hr, transferred;
        if (_directPollTicks > 0 && !op.WriteThrough && !linux && Pool.TryBeginPoll())
        {
            (hr, transferred) = DirectPolled(op.Kind, op.File.HandleFor(this), memory, op.Offset, op.Length);
            Pool.EndPoll();
        }
        else
        {
            (hr, transferred) = Call(op.Kind, handle, memory, op.Offset, op.Length, op.WriteThrough, op.FlushMode);
        }
        ReleaseDirectClaim(); // before the completion: the awaiter it resumes may issue the next direct call

        long t1 = Stopwatch.GetTimestamp();
        ExcludeFromCode(t1); // waiting for its own operation, alone on the ring, is not holding the ring (one that never returns shows)
        if (t1 - t0 > _directSlowTicks)
            _directOffUntil = t1 + Stopwatch.Frequency; // a slow device must not hold the ring: back to the I/O ring for a second
        Volatile.Write(ref _shared.IdleTicks, _shared.IdleTicks + (t1 - t0)); // the ring waited for the device, it did not work

        // A chain of direct calls can last a whole run inside one turn: the pool must still adapt. Its regulation (the CPU
        // time of every ring read, the watch of the others) is the library's time, not the continuation's: counted, it made
        // continuations of a dense ring overrun their budget 50 times a second (256 callers: 12.2M reads/s down to 10.5M).
        if (Regulate(t1))
        {
            t1 = Stopwatch.GetTimestamp();
            ExcludeFromCode(t1);
        }

        _inlineStamp = t1;      // the wait is not CPU time of the caller's continuation
        _inlineTurnStart = t1;
        Completions++;
        DirectOps++;
        op.Direct = true;
        Interlocked.Increment(ref _shared.UnconsumedDirect);
        Finish(op, hr, transferred);
        return true;
    }

    private void ReleaseDirectClaim()
    {
        if (_callerDirect)
            Volatile.Write(ref _shared.DirectClaim, 0);
    }

    /// <summary>
    /// A thread that is no ring's (ordinary code, <see cref="RingPoolOptions.CallerDirect"/>), whose operations come one at
    /// a time (<see cref="DirectGuard"/>): may it run its single operation as a synchronous call on its own thread? Yes
    /// when this ring has nothing to batch it with (nothing in flight, nothing waiting, nothing posted) and no other
    /// thread is in a direct call of it: the caller then holds the ring's direct handles until <see cref="EndCallerDirect"/>.
    /// Reads of the ring's state from another thread: approximate, and harmless when stale (the worst is a synchronous
    /// call next to an operation in flight, or the I/O ring instead).
    /// </summary>
    /// <remarks>
    /// The ring's own run of solo operations, which decides its direct calls (code rings), is not asked: callers that
    /// pass through the ring meet there and break every run, and no ring found its run again (16 flows on 16 rings, Linux:
    /// 5 % of direct calls). Whether the flow is dependent is the caller's to say.
    /// </remarks>
    internal CallerDirectStart TryBeginCallerDirect(RingFile file, bool writeThrough, out nint handle)
    {
        handle = 0;
        // What fails first under load, first: one line of a busy ring read, not four (256 callers: -8 % the other way round)
        if (_engine.InFlight != 0 || !_callerDirect || _stopping || Waiting != 0
            || Volatile.Read(ref _shared.InboxHead) is not null || Volatile.Read(ref _shared.UnconsumedDirect) != 0)
            return CallerDirectStart.Refused;
        long offUntil = Volatile.Read(ref _shared.DirectOffUntil);
        if (offUntil != 0 && Stopwatch.GetTimestamp() < offUntil)
            return CallerDirectStart.Refused;
        if (Volatile.Read(ref _shared.DirectClaim) != 0 || Interlocked.CompareExchange(ref _shared.DirectClaim, 1, 0) != 0)
            return CallerDirectStart.Taken;
        handle = file.CallerDirectHandleFor(this, writeThrough);
        if (handle != 0)
            return CallerDirectStart.Begun;
        Volatile.Write(ref _shared.DirectClaim, 0);
        return CallerDirectStart.Refused;
    }

    /// <summary>What <see cref="TryBeginCallerDirect"/> found.</summary>
    internal enum CallerDirectStart : byte
    {
        /// <summary>The caller holds the ring's direct calls.</summary>
        Begun,

        /// <summary>The ring would not call directly (it has work, its streak is short, its device is slow, no handle).</summary>
        Refused,

        /// <summary>Another caller is in a direct call of this ring: another idle ring may do.</summary>
        Taken,
    }

    /// <summary>The call itself, on the caller's thread, between <see cref="TryBeginCallerDirect"/> and <see cref="EndCallerDirect"/>.</summary>
    internal (int Status, int Bytes) CallerDirect(OpKind kind, nint handle, nint memory, long offset, int length, bool writeThrough, int flushMode)
    {
        long t0 = Stopwatch.GetTimestamp();
        (int Status, int Bytes) result = Call(kind, handle, memory, offset, length, writeThrough, flushMode);
        long t1 = Stopwatch.GetTimestamp();
        if (t1 - t0 > _directSlowTicks)
            Volatile.Write(ref _shared.DirectOffUntil, t1 + Stopwatch.Frequency); // a slow device: the I/O ring for a second
        Interlocked.Increment(ref _shared.CallerDirectOps);
        return result;
    }

    internal void EndCallerDirect() => Volatile.Write(ref _shared.DirectClaim, 0);

    /// <summary>Single operations that callers ran on their own threads (<see cref="CallerDirect"/>).</summary>
    internal long CallerDirectOps => Volatile.Read(ref _shared.CallerDirectOps);

    /// <summary>Whether ordinary callers make the direct calls of this ring themselves.</summary>
    internal bool CallerDirectEnabled => _callerDirect;

    /// <summary>
    /// Any thread: takes a buffer that another thread gave back and the ring has not picked up yet (a bit of the
    /// returned bitmap, cleared with one atomic AND: the bit belongs to whoever clears it first, this caller or the ring),
    /// and lends it. -1 when there is none: the operation then goes through the ring.
    /// </summary>
    internal int TryTakeReturnedBuffer()
    {
        long[] returned = _view.ReturnedBuffers;
        for (int w = 0; w < _returnedWords; w++)
        {
            ref long word = ref returned[ReturnedPad + w];
            long bits = Volatile.Read(ref word);
            while (bits != 0)
            {
                long bit = bits & -bits;
                long before = Interlocked.And(ref word, ~bit);
                if ((before & bit) != 0)
                {
                    int buffer = w * 64 + BitOperations.TrailingZeroCount(bit);
                    ref int state = ref _view.BufferStates[buffer];
                    Volatile.Write(ref state, (((state >> GenerationShift) + 1) << GenerationShift) | Lent); // a new lending
                    return buffer;
                }

                bits = before & ~bit;
            }
        }

        return -1;
    }

    private static (int Status, int Bytes) Call(OpKind kind, nint handle, nint memory, long offset, int length, bool writeThrough, int flushMode) =>
        OperatingSystem.IsLinux()
            ? DirectLinux(kind, (int)handle, memory, offset, length, writeThrough, flushMode)
            : DirectWindows(kind, handle, memory, offset, length);

    private nint _pollEvent; // Windows: the event of a polled direct call, waited on once its poll gives up (DirectPolled)

    /// <summary>
    /// Windows: the direct call issued on the ring's overlapped handle, then its OVERLAPPED polled until the I/O manager
    /// writes the status there, <see cref="RingPoolOptions.DirectPoll"/> at most (the event after that): the thread does
    /// not sleep in the kernel and wait to be woken for each operation, as a synchronous ReadFile does.
    /// </summary>
    private unsafe (int Status, int Bytes) DirectPolled(OpKind kind, nint handle, nint memory, long offset, int length)
    {
        if (_pollEvent == 0)
            _pollEvent = CreateEventW(0, 1, 0, 0);
        NativeOverlapped overlapped = default;
        overlapped.OffsetLow = (int)offset;
        overlapped.OffsetHigh = (int)(offset >> 32);
        overlapped.EventHandle = _pollEvent;
        int ok = kind == OpKind.Write
            ? WriteFileOverlapped(handle, memory, (uint)length, &overlapped)
            : ReadFileOverlapped(handle, memory, (uint)length, &overlapped);
        if (ok == 0)
        {
            int error = Marshal.GetLastPInvokeError();
            if (error != ERROR_IO_PENDING)
                return (unchecked((int)0x80070000 | error), 0);
            long until = Stopwatch.GetTimestamp() + _directPollTicks;
            while (Volatile.Read(ref overlapped.InternalLow) == StatusPending)
            {
                if (Stopwatch.GetTimestamp() > until)
                    break; // a slow device: GetOverlappedResult waits on the event
                Thread.SpinWait(4);
            }
        }

        // Completed (or waited for here): the status and the count, as Win32 says them
        if (GetOverlappedResult(handle, &overlapped, out uint transferred, 1) == 0)
            return (unchecked((int)0x80070000 | Marshal.GetLastPInvokeError()), (int)transferred);
        return (0, (int)transferred);
    }

    private const nint StatusPending = 0x103;

    private static (int Status, int Bytes) DirectWindows(OpKind kind, nint handle, nint memory, long offset, int length)
    {
        NativeOverlapped position = default;
        position.OffsetLow = (int)offset;
        position.OffsetHigh = (int)(offset >> 32);
        uint transferred = 0;
        int ok = kind == OpKind.Write
            ? WriteFile(handle, memory, (uint)length, ref transferred, ref position)
            : ReadFile(handle, memory, (uint)length, ref transferred, ref position);
        return (ok != 0 ? 0 : unchecked((int)0x80070000 | Marshal.GetLastPInvokeError()), (int)transferred);
    }

    /// <summary>
    /// pread / pwritev2 (RWF_DSYNC for a write-through write: the Linux FUA) / fsync, fdatasync or sync_file_range
    /// (a flush: io_uring would hand it to a worker thread) on a descriptor of the file.
    /// </summary>
    private static (int Status, int Bytes) DirectLinux(OpKind kind, int fd, nint memory, long offset, int length, bool writeThrough, int flushMode)
    {
        nint result;
        if (kind == OpKind.Write)
        {
            result = Linux.PWriteOne(fd, memory, (nuint)length, offset, writeThrough ? (int)Linux.RWF_DSYNC : 0);
        }
        else if (kind == OpKind.Flush)
        {
            result = (FlushMode)flushMode switch
            {
                FlushMode.Full => Linux.fsync(fd),
                FlushMode.NoSync => Linux.sync_file_range(fd, 0, 0, Linux.SYNC_FILE_RANGE_WRITE),
                _ => Linux.fdatasync(fd),
            };
            if (result >= 0)
                return (0, 0);
        }
        else
        {
            result = Linux.pread(fd, memory, (nuint)length, offset);
        }

        if (result < 0)
            return (Linux.StatusFromErrno(Marshal.GetLastPInvokeError()), 0);
        int status = result == 0 && length != 0 && kind == OpKind.Read ? HRESULT_HANDLE_EOF : 0; // as LinuxEndOfFile
        return (status, (int)result);
    }
}

/// <summary>
/// The direct results of a thread that are not read yet (RingFile.CallDirect), as a ring counts its own
/// (RingThread.UnconsumedDirect). While one is out, that thread's operations go through the ring: issued before
/// reading the result of the previous one, they are issued together, and a synchronous call would run them one after
/// the other. The count follows the operation, wherever its result is read.
/// </summary>
/// <remarks>
/// Counting every operation of the thread instead, to recognize a dependent flow by the thread's own run, was measured
/// and dropped: the thread pool runs the continuations of many flows on one thread, and the operations of the others
/// broke every run (16 callers: no direct call at all).
/// </remarks>
internal sealed class DirectGuard
{
    [ThreadStatic]
    private static DirectGuard? t_current;

    [ThreadStatic]
    private static RingThread? t_ring;

    private const int TogetherPenalty = 16; // operations without a direct call after some were issued together

    private int _unconsumed;
    private int _penalty; // this thread only

    /// <summary>
    /// The ring of this thread's last direct call: its next one tries that ring first. A flow that makes direct calls
    /// keeps its thread (its awaits complete at once), so the flows end up on rings of their own instead of meeting on
    /// the ones the round robin gives them, and a leased read finds there the buffer its previous lease gave back.
    /// </summary>
    public static RingThread? LastRing
    {
        get => t_ring;
        set => t_ring = value;
    }

    /// <summary>
    /// Whether this thread's next operation may be a direct call. No: while one of its direct results waits to be read
    /// (the operation is issued together with it), and for the 16 operations after that (a thread that issues operations
    /// together pays the first one's synchronous call once per 16 of them, not once per batch).
    /// </summary>
    public static bool Clear
    {
        get
        {
            if (t_current is not { } guard)
                return true;
            if (Volatile.Read(ref guard._unconsumed) != 0)
            {
                guard._penalty = TogetherPenalty;
                return false;
            }

            if (guard._penalty == 0)
                return true;
            guard._penalty--;
            return false;
        }
    }

    /// <summary>A direct call of this thread completed <paramref name="op"/>: counted until its result is read (RingThread.Recycle).</summary>
    public static void Issued(IoOp op)
    {
        DirectGuard guard = t_current ??= new DirectGuard();
        Interlocked.Increment(ref guard._unconsumed);
        op.CallerGuard = guard;
    }

    /// <summary>The result of a direct call of this guard's thread was read.</summary>
    public void Consumed() => Interlocked.Decrement(ref _unconsumed);
}
