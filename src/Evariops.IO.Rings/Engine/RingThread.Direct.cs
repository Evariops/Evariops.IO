using System.Diagnostics;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

// Direct I/O: single operations issued one after the other on an idle ring run as synchronous calls on the ring's
// own file handle, the shortest path through the kernel for a dependent flow.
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
        nint handle = op.File!.DirectHandleFor(this, op.WriteThrough); // opens the file object the first time
        if (handle == 0)
            return false;
        long t0 = Stopwatch.GetTimestamp();
        if (op.WantsBuffer && op.Buffer < 0)
        {
            if (_freeBufferCount == 0)
                return false;
            op.Buffer = TakeBuffer();
        }

        nint memory = op.Buffer >= 0 ? _engine.Buffer(op.Buffer) : op.Address;
        (int hr, int transferred) = linux ? DirectLinux(op, (int)handle, memory) : DirectWindows(op, handle, memory);

        long t1 = Stopwatch.GetTimestamp();
        if (t1 - t0 > _directSlowTicks)
            _directOffUntil = t1 + Stopwatch.Frequency; // a slow device must not hold the ring: back to the I/O ring for a second
        Volatile.Write(ref _shared.IdleTicks, _shared.IdleTicks + (t1 - t0)); // the ring waited for the device, it did not work
        _inlineStamp = t1;      // the wait is not CPU time of the caller's continuation
        _inlineTurnStart = t1;
        Regulate(t1); // a chain of direct calls can last a whole run inside one turn: the pool must still adapt
        Completions++;
        DirectOps++;
        op.Direct = true;
        Interlocked.Increment(ref _shared.UnconsumedDirect);
        if (op.FlushLeader)
            FlushLeaderDone(op, hr);
        op.Complete(hr, transferred);
        return true;
    }

    private static (int Status, int Bytes) DirectWindows(IoOp op, nint handle, nint memory)
    {
        NativeOverlapped position = default;
        position.OffsetLow = (int)op.Offset;
        position.OffsetHigh = (int)(op.Offset >> 32);
        uint transferred = 0;
        int ok = op.Kind == OpKind.Write
            ? WriteFile(handle, memory, (uint)op.Length, ref transferred, ref position)
            : ReadFile(handle, memory, (uint)op.Length, ref transferred, ref position);
        return (ok != 0 ? 0 : unchecked((int)0x80070000 | System.Runtime.InteropServices.Marshal.GetLastPInvokeError()), (int)transferred);
    }

    /// <summary>
    /// pread / pwritev2 (RWF_DSYNC for a write-through write: the Linux FUA) / fsync, fdatasync or sync_file_range
    /// (a flush: io_uring would hand it to a worker thread) on the ring's descriptor of the file.
    /// </summary>
    private static (int Status, int Bytes) DirectLinux(IoOp op, int fd, nint memory)
    {
        nint result;
        if (op.Kind == OpKind.Write)
        {
            result = Linux.PWriteOne(fd, memory, (nuint)op.Length, op.Offset, op.WriteThrough ? (int)Linux.RWF_DSYNC : 0);
        }
        else if (op.Kind == OpKind.Flush)
        {
            result = (FlushMode)op.FlushMode switch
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
            result = Linux.pread(fd, memory, (nuint)op.Length, op.Offset);
        }

        if (result < 0)
            return (Linux.StatusFromErrno(System.Runtime.InteropServices.Marshal.GetLastPInvokeError()), 0);
        return (LinuxEndOfFile(0, (int)result, op), (int)result);
    }
}
