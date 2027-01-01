using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// The socket of a connection that is over for its server, and not for its peer, which has not got all of the answer yet and may still be sending: a part of a body that nobody wants, a frame that gives room. The kernel resets a
/// connection that is closed then, as the first of it comes, and the peer loses what it had not read: the end of its answer. So the socket stays for a while, and drops what comes.
/// </summary>
/// <remarks>
/// It takes the place of the connection on its ring, all on that ring's thread. The receive that was there stays, and tells when the peer has finished: then there is nothing left to lose. One that does not finish is looked at every
/// second, and the socket is closed once it has acknowledged all of the answer for a second. Not at once: its machine has the bytes then, and its program may not have read them. And not much later: one that sends a body of
/// gigabytes that was refused would go on, and hears of it by that reset.
/// </remarks>
[SupportedOSPlatform("linux")]
internal sealed class Lingering : IRingStream
{
    /// <summary>On each ring: past that, a connection is closed as it ends. Tests have fewer.</summary>
    internal static int Most = 1024;

    private static readonly TimeSpan s_everySecond = TimeSpan.FromSeconds(1);
    private static readonly RingLocal<OfRing> s_ofRing = new(static () => new OfRing());

    private readonly OfRing _all;
    private readonly RingThread _ring;
    private readonly int _descriptor, _stream;
    private readonly long _most;  // how long it may take nothing, in ticks
    private long _until;
    private int _left = int.MaxValue; // what it had not acknowledged, as of the last look
    private int _place;
    private StreamOp _waitsBy;  // for what comes, or the end
    private bool _waits;
    private bool _isAcknowledged; // all of it, as of the last look
    private bool _isOver;
    private bool _isHeld = true, _isToClose; // whoever still asks the kernel something of the connection names the descriptor: it is not closed before they are done

    /// <summary>Those of one ring, and the one alarm that looks at them.</summary>
    private sealed class OfRing
    {
        public readonly List<Lingering> Sockets = [];
        private RingAlarm? _alarm;
        private bool _looks;

        public void Add(Lingering one)
        {
            one._place = Sockets.Count;
            Sockets.Add(one);
            if (!_looks)
                LookLater();
        }

        public void Remove(Lingering one)
        {
            Lingering last = Sockets[^1];
            (Sockets[one._place], last._place) = (last, one._place);
            Sockets.RemoveAt(Sockets.Count - 1);
        }

        private void LookLater()
        {
            _looks = true;
            if (_alarm is null)
                (_alarm = RingAlarm.TrySetHere(s_everySecond, static s => ((OfRing)s!).Look(), this)!).OfTheLibrary = true;
            else
                _alarm.TrySetAgain(s_everySecond);
        }

        private void Look()
        {
            _looks = false;
            long now = Stopwatch.GetTimestamp();
            for (int i = Sockets.Count - 1; i >= 0; i--) // one that leaves gives its place to the last, which was looked at
                Sockets[i].Look(now);
            if (Sockets.Count > 0)
                LookLater();
        }
    }

    private Lingering(OfRing all, RingThread ring, int descriptor, int stream, int milliseconds)
    {
        (_all, _ring, _descriptor, _stream) = (all, ring, descriptor, stream);
        _most = milliseconds * (Stopwatch.Frequency / 1000);
        _until = Stopwatch.GetTimestamp() + _most;
    }

    /// <summary>Ring thread: those that it has (tests).</summary>
    internal static int Count => s_ofRing.Current?.Sockets.Count ?? 0;

    /// <summary>
    /// Ring thread: takes the socket of a connection, and its place on the ring. Null when the ring has enough of them, or stops: it is still the connection's.
    /// </summary>
    /// <param name="ring">The ring.</param>
    /// <param name="descriptor">The socket. It has sent its end.</param>
    /// <param name="stream">The place.</param>
    /// <param name="waitsBy">What the kernel holds there already to receive, if it does.</param>
    /// <param name="milliseconds">How long it stays for a peer that takes nothing of the rest: one that is slow has all the time that it needs.</param>
    public static Lingering? TryTake(RingThread ring, int descriptor, int stream, StreamOp? waitsBy, int milliseconds)
    {
        OfRing all = s_ofRing.Current!;
        if (ring.StreamsStopped || all.Sockets.Count >= Most)
            return null;
        var one = new Lingering(all, ring, descriptor, stream, milliseconds);
        ring.ReplaceStream(stream, one);
        all.Add(one);
        if (waitsBy is { } op)
            (one._waits, one._waitsBy) = (true, op);
        else
            one.Wait();
        return one;
    }

    /// <summary>Ring thread: the connection is over, and nobody names its descriptor but this.</summary>
    public void LetGo()
    {
        _isHeld = false;
        if (_isToClose)
            Close();
    }

    private void Wait() => (_waits, _waitsBy) = (_ring.Uring!.AwaitBytes(_descriptor, _stream), StreamOp.Bytes); // if the kernel takes nothing more: until the next look

    void IRingStream.Completed(StreamOp op, int result, uint flags)
    {
        if (op == StreamOp.Receive && result > 0)
        {
            if ((flags & IORING_CQE_F_BUFFER) != 0)
            {
                ReceiveBuffers buffers = _ring.ReceiveBuffers!;
                buffers.Take(flags, result, out int buffer);
                buffers.GiveBack(buffer);
            }

            if ((flags & IORING_CQE_F_MORE) != 0)
            {
                _ring.Uring!.Cancel(_stream, StreamOp.Receive); // what follows is not even copied
                return;
            }
        }

        if ((flags & IORING_CQE_F_MORE) != 0)
            return;
        _waits = false;
        bool goesOn = op == StreamOp.Bytes ? result >= 0 && Drop() : result is > 0 or -ECANCELED or -ENOBUFS or -EINTR or -EAGAIN;
        if (_isOver || !goesOn)
            Close();
        else
            Wait();
    }

    /// <summary>Drops what has come, where it is: nothing of it is copied. False once the peer has finished, or left.</summary>
    private bool Drop()
    {
        for (int i = 0; i < 16; i++) // and the others of the ring have their turn
        {
            nint dropped = recv(_descriptor, 0, 1 << 20, MSG_TRUNC | MSG_DONTWAIT);
            if (dropped == 0)
                return false;
            if (dropped < 0 && Marshal.GetLastPInvokeError() is var errno && errno != EINTR)
                return errno == EAGAIN;
        }

        return true;
    }

    private void Look(long now)
    {
        if (_isToClose)
            return;
        bool before = _isAcknowledged;
        int left = Left();
        _isAcknowledged = left <= 1; // the end left out
        if (left < _left)
            (_left, _until) = (left, now + _most);
        if (now >= _until || (before && _isAcknowledged))
            End();
        else if (!_waits)
            Wait();
    }

    /// <summary>The bytes that the peer's machine has not said it has, the end counted for one.</summary>
    private unsafe int Left()
    {
        int left = 0;
        return ioctl(_descriptor, SIOCOUTQ, (nint)(&left)) == 0 ? left : 0;
    }

    private void End()
    {
        _isOver = true;
        if (_waits)
            _ring.Uring!.Cancel(_stream, _waitsBy);
        else
            Close();
    }

    private void Close()
    {
        _isToClose = true;
        if (_isHeld)
            return;
        _ = close(_descriptor);
        _ring.RemoveStream(_stream);
        _all.Remove(this);
    }

    void IRingStream.RingStopping() => End();

    void IRingStream.HungUp()
    {
        if (_waits && _waitsBy == StreamOp.Receive)
            _ring.Uring!.Cancel(_stream, StreamOp.Receive); // it waits anew, and is told at once
    }
}
