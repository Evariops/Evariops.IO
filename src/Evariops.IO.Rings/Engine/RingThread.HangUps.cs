using System.Diagnostics;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings;

// The sockets that were cut without a word. A receive that stays armed (multishot) takes the last bytes, finds nothing more
// to read, and goes back to waiting: when the socket was cut behind those bytes, the kernel may not say so, and it wakes
// nobody for a socket that no longer changes. Its reader waited for ever, and so did the close of the connection.
//
// - Up to Linux 6.18 and its updates of spring 2026 (CVE-2026-23473): whenever the bytes and the cut are both there as the
//   kernel looks.
// - Since: when they are as the receive is armed, in more than the 33 pieces it takes at once (seen on 6.18.44 and 7.0). A
//   client that leaves in the middle of a large upload does that.
//
// The state is one a completion tells: bytes, more to come, nothing left in the socket. It is also that of every connection
// that waits for its next request, so the kernel is asked, once a second at most and in one call for all of them, which
// ones hung up. What a receive costs for this is a comparison.
internal sealed partial class RingThread
{
    private const int LooksAtOnce = 64; // 2 µs, 25 when nothing of them is in the cache: the ring's other work waits for that

    private struct Doubts()
    {
        public PollFd[] Sockets = [];
        public int[] Streams = [];
        public int Count;

        public void Add(int stream, int descriptor)
        {
            if (Count == Sockets.Length)
            {
                int larger = Math.Max(64, Count * 2);
                Array.Resize(ref Sockets, larger);
                Array.Resize(ref Streams, larger);
            }

            Sockets[Count] = new PollFd { fd = descriptor, events = POLLRDHUP }; // the kernel adds POLLHUP and POLLERR
            Streams[Count++] = stream;
        }
    }

    private Doubts _doubts = new();     // since the last look
    private Doubts _lookedAt = new();   // what is left of those of before
    private long _nextLook;

    /// <summary>Ring thread: the number of the next look. A stream in doubt says so once for each (<see cref="MayHaveHungUp"/>).</summary>
    internal int Look { get; private set; } = 1;

    /// <summary>
    /// Ring thread: the socket of a stream may have been cut without the kernel's telling its receive. It is told within
    /// two seconds if so (<see cref="IRingStream.HungUp"/>).
    /// </summary>
    internal void MayHaveHungUp(int stream, int descriptor) => _doubts.Add(stream, descriptor);

    /// <summary>Ring thread, after each sleep, and now and then when it never sleeps: looks at a part of the sockets in doubt.</summary>
    private unsafe void LookForHangUps(long now)
    {
        if (_lookedAt.Count == 0)
        {
            if (now < _nextLook)
                return;
            _nextLook = now + Stopwatch.Frequency;
            (_doubts, _lookedAt) = (_lookedAt, _doubts);
            Look++;
        }

        int count = Math.Min(_lookedAt.Count, LooksAtOnce), from = _lookedAt.Count - count, hungUp;
        _lookedAt.Count = from;
        Span<PollFd> sockets = _lookedAt.Sockets.AsSpan(from, count);
        fixed (PollFd* first = sockets)
            hungUp = poll(first, (nuint)count, 0);
        for (int i = 0; hungUp != 0 && i < count; i++)
        {
            // A stream may have left since, and its id or its descriptor be another's: told for nothing, it receives anew.
            // So does each of them if the kernel refused to look
            if (hungUp < 0 || (sockets[i].revents & ~POLLNVAL) != 0)
                _streams[_lookedAt.Streams[from + i]]?.HungUp();
        }
    }
}
