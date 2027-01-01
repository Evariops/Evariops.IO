using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Native;

namespace Evariops.IO.Rings;

// Direct I/O: single operations issued one after the other on an idle ring run as synchronous calls on a file handle
// of the ring, the shortest path through the kernel for a dependent flow. Code that lives on a ring makes the call on
// the ring's thread (it would wait for the operation anyway). Ordinary code resumed on the thread pool
// (ResumeMode.ThreadPool) makes none: on its own thread, those synchronous calls blocked the pool's
// workers under load (a journal under a lock at a hundredth of its throughput).
internal sealed partial class RingThread
{
    private bool TryDirect(IoOp op)
    {
        bool windows = OperatingSystem.IsWindows();
        if (op.Target is not null || op.CancellationToken.CanBeCanceled || !(op.Kind is OpKind.Read or OpKind.Write || (!windows && op.Kind == OpKind.Flush))
            || Volatile.Read(ref _shared.UnconsumedDirect) != 0 || !InboxEmpty)
            return false;
        // Making anything durable on macOS flushes the whole drive (Posix.Write, Posix.Flush), milliseconds every time: never on the ring
        if (OperatingSystem.IsMacOS() && (op.WriteThrough || op.Kind == OpKind.Flush))
            return false;
        // Several sockets live here (RingThread.Streams): what one of them wrote would wait for the device with the ring
        if (_streamCount > 1)
            return false;
        // Back to the loop, which a chain of direct calls never reaches: a pool that stops, an alarm whose time has come
        if (_stopping || (_alarmCount > 0 && AlarmDue))
            return false;
        if (_directOffUntil != 0 && Stopwatch.GetTimestamp() < _directOffUntil)
            return false;
        nint handle = op.File!.DirectHandleFor(this, op.WriteThrough); // opens the file object the first time
        if (handle == 0 || (op.WantsBuffer && op.Buffer < 0 && _freeBufferCount == 0))
            return false;

        long t0 = Stopwatch.GetTimestamp();
        if (op.WantsBuffer && op.Buffer < 0)
            op.Buffer = TakeBuffer();
        nint memory = op.Buffer >= 0 ? _engine.Buffer(op.Buffer) + op.Before : op.Address;
        Volatile.Write(ref _shared.InDirectCall, 1); // a ring held meanwhile waits for the device, not for code (the watch says so)
        (int hr, int transferred) = Call(op.Kind, handle, memory, op.Offset, op.Length, op.WriteThrough, op.FlushMode);
        Volatile.Write(ref _shared.InDirectCall, 0);

        long t1 = Stopwatch.GetTimestamp();
        int kind = DirectKind(op.Kind, op.WriteThrough);
        Volatile.Write(ref DirectCalls[kind], DirectCalls[kind] + 1);
        Volatile.Write(ref DirectTicks[kind], DirectTicks[kind] + (t1 - t0));
        ExcludeFromCode(t1); // waiting for its own operation, alone on the ring, is not holding the ring (one that never returns shows)
        if (t1 - t0 > _directSlowTicks)
        {
            _directOffUntil = t1 + s_directOffTicks; // a slow device must not hold the ring: back to the I/O ring for a second
            Volatile.Write(ref DirectCutoffs, DirectCutoffs + 1);
        }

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
        (hr, transferred) = RaceWindow.Answer(op, hr, transferred);
        Finish(op, hr, transferred);
        return true;
    }

    // ---- A slow device found before the first direct call ----
    // The guard that turns direct calls off for a second (_directOffUntil) acted only after a slow direct call: on a
    // device slower than the threshold, the first direct call held the ring's thread for its whole length, and one more
    // each second. The operations of a flow alone on its ring that go through the I/O ring (the first ones of its
    // streak, and those while the guard holds) are timed now, one at a time: when even the fastest of
    // DirectAfter of them is slower than the threshold, direct calls go off as after a slow direct call. The fastest, not
    // each one: the first operation of a file pays its opens (hundreds of µs behind a file-system filter), and judged
    // alone it turned direct calls off on a fast device. One clock read per such operation, one comparison per completion.

    private IoOp? _soloProbe;      // the operation of a flow alone on this ring being timed through the I/O ring
    private long _soloProbeStart;
    private long _soloFastest = long.MaxValue; // the fastest of the operations timed since the last judgement
    private int _soloTimed;

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void ProbeSolo(IoOp op)
    {
        _soloProbe = op;
        _soloProbeStart = Stopwatch.GetTimestamp();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void SoloProbeDone(int status)
    {
        _soloProbe = null;
        if (status < 0)
            return;
        long now = Stopwatch.GetTimestamp();
        _soloFastest = Math.Min(_soloFastest, now - _soloProbeStart);
        if (++_soloTimed < DirectAfter)
            return;
        if (_soloFastest > _directSlowTicks)
        {
            _directOffUntil = now + s_directOffTicks; // the device is slow: the I/O ring for a second, before any direct call
            Volatile.Write(ref DirectCutoffs, DirectCutoffs + 1);
        }

        ForgetSoloTimes();
    }

    private void ForgetSoloTimes()
    {
        _soloTimed = 0;
        _soloFastest = long.MaxValue;
    }

    private static (int Status, int Bytes) Call(OpKind kind, nint handle, nint memory, long offset, int length, bool writeThrough, int flushMode)
    {
        (int status, int bytes) = OperatingSystem.IsWindows()
            ? DirectWindows(kind, handle, memory, offset, length)
            : DirectPosix(kind, (int)handle, memory, offset, length, writeThrough, flushMode);
        return (ReadAtEndIsZero(status, kind), bytes);
    }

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
    /// pread / pwritev2 (RWF_DSYNC for a write-through write: the Linux FUA) / fsync or fdatasync
    /// (a flush: io_uring would hand it to a worker thread) on a descriptor of the file; their counterparts on macOS
    /// (<see cref="Posix"/>).
    /// </summary>
    private static (int Status, int Bytes) DirectPosix(OpKind kind, int fd, nint memory, long offset, int length, bool writeThrough, int flushMode)
    {
        nint result;
        if (kind == OpKind.Write)
        {
            result = Posix.Write(fd, memory, (nuint)length, offset, writeThrough);
        }
        else if (kind == OpKind.Flush)
        {
            result = Posix.Flush(fd, everything: (FlushMode)flushMode == FlushMode.Full);
            if (result >= 0)
                return (0, 0);
        }
        else
        {
            result = Posix.Read(fd, memory, (nuint)length, offset);
        }

        if (result < 0)
        {
            int errno = Marshal.GetLastPInvokeError();
            return errno == Posix.EINTR
                ? DirectPosix(kind, fd, memory, offset, length, writeThrough, flushMode) // a signal, before anything was done
                : (Posix.StatusFromErrno(errno), 0);
        }

        return (0, (int)result); // 0 bytes at the end of the file: a success, as on the I/O ring (ReadAtEndIsZero)
    }
}
