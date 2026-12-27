using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings;

// Two rings on one processor (Linux). When every processor is busy, the scheduler may leave two rings on one of them and the
// threads of the pool on the others: as many threads on each, which it finds even. Whichever ring runs then keeps the other
// waiting until the kernel's next tick (4 ms at 250 Hz) for as long as it has work, and the connections of the other with it:
// 57 to 85 % of the time with SignalR on two processors. The one that runs sees it, and sends the other to a processor that
// has no ring. No thread is pinned: the scheduler goes on from there as it likes.
internal sealed partial class RingThread
{
    private const int MaskWords = 128;  // 8,192 processors, the most a kernel is built for
    private const int SlotsPerLine = 16; // two lines: each processor writes its own

    /// <summary>By processor: the ring that last looked while it ran there, of any pool.</summary>
    private static readonly RingThread?[] s_onProcessor = new RingThread?[OperatingSystem.IsLinux() ? Math.Clamp(Linux.ConfiguredProcessors, 0, MaskWords * 64) * SlotsPerLine : 0];
    private static int s_sending; // 1 while a ring sends another away
    private static readonly long s_apartAfterTicks = Tuning.Ticks(Tuning.ApartAfterMilliseconds);

    private int _processor = -1;       // where it last saw itself; written by it alone
    private RingThread? _behind;       // the ring it met there, and since when
    private long _behindSince;
    private long _apartAgainAt;
    private ulong[]? _allowed;         // the processors it may use, as of the last time it asked
    private bool _allowedByMask;       // whether a mask of the threads (taskset) limits them, rather than their cgroup alone

    /// <summary>The rings this one sent to another processor.</summary>
    internal long SentAway;

    /// <summary>Ring thread, which has work: does another ring that has some wait behind it?</summary>
    [MethodImpl(MethodImplOptions.NoInlining)] // the platform call it makes (Loop)
    private void LookBehind()
    {
        RingThread?[] onProcessor = s_onProcessor;
        int processor = Linux.sched_getcpu(), slot = processor * SlotsPerLine;
        if ((uint)slot >= (uint)onProcessor.Length)
            return;
        if (_processor != processor)
            Volatile.Write(ref _processor, processor);
        RingThread? other = Volatile.Read(ref onProcessor[slot]);
        if (other == this)
            return;
        if (other is null || !other.IsAwakeOn(processor))
        {
            Volatile.Write(ref onProcessor[slot], this);
            _behind = null;
            return;
        }

        // It has work and does not run, for this one does. Two rings that wake one after the other cross here all the time:
        // that is over sooner than a move would be
        long now = Stopwatch.GetTimestamp();
        if (_behind != other)
        {
            _behind = other;
            _behindSince = now;
        }

        if (now - _behindSince < s_apartAfterTicks || now < _apartAgainAt)
            return;
        _behind = null;
        Volatile.Write(ref onProcessor[slot], this);
        // One at a time: the mask of a ring that is being sent away is not the one it is to have
        if (Interlocked.CompareExchange(ref s_sending, 1, 0) != 0)
            return;
        if (SendAway(other, processor))
            Volatile.Write(ref SentAway, SentAway + 1);
        else
            _apartAgainAt = now + s_contentionSampleTicks; // nowhere to go: as many rings as processors, or more
        Volatile.Write(ref s_sending, 0);
    }

    private bool IsAwakeOn(int processor) =>
        Volatile.Read(ref _processor) == processor && Volatile.Read(ref _shared.Sleeping) == 0 && Volatile.Read(ref _shared.IdleSince) == 0;

    /// <summary>
    /// Has the other ring's thread go on on a processor without a ring that has work, then lets it go where it could before.
    /// (Its number names no other thread should it end meanwhile: the kernel gives a number again after all the others.)
    /// </summary>
    private unsafe bool SendAway(RingThread other, int processor)
    {
        ulong* mine = stackalloc ulong[MaskWords], its = stackalloc ulong[MaskWords];
        int words = Linux.GetAffinity(_tid, mine, MaskWords);
        if (words <= 0 || Linux.GetAffinity(other._tid, its, MaskWords) != words)
            return false;
        Span<ulong> allowed = new(mine, words), free = new(its, words);
        if (!allowed.SequenceEqual(free))
            return false; // someone chose the processors of one of them
        if (_allowed is null || !allowed.SequenceEqual(_allowed))
            LearnWhoLimits(allowed);

        bool room = false;
        for (int word = 0; word < words; word++)
        {
            for (ulong left = free[word]; left != 0; left &= left - 1)
            {
                int candidate = word * 64 + BitOperations.TrailingZeroCount(left), slot = candidate * SlotsPerLine;
                if (candidate == processor || (slot < s_onProcessor.Length && Volatile.Read(ref s_onProcessor[slot]) is { } there && there != other && there.IsAwakeOn(candidate)))
                    free[word] &= ~(1UL << candidate);
            }

            room |= free[word] != 0;
        }

        if (!room || Linux.SetAffinity(other._tid, its, words) != 0)
            return false;
        if (!_allowedByMask)
            allowed.Fill(ulong.MaxValue);
        Linux.SetAffinity(other._tid, mine, words);
        return true;
    }

    /// <summary>
    /// The mask a thread is given stays: with the processors its cgroup allows now, it would not follow a cgroup that gets others
    /// later. So it is given all of them, which is no limit, unless a mask limits this thread too: then the same one.
    /// </summary>
    private unsafe void LearnWhoLimits(ReadOnlySpan<ulong> allowed)
    {
        ulong* mask = stackalloc ulong[MaskWords];
        Span<ulong> words = new(mask, allowed.Length);
        _allowed = allowed.ToArray();
        _allowedByMask = true;
        words.Fill(ulong.MaxValue);
        if (Linux.SetAffinity(_tid, mask, allowed.Length) != 0)
            return;
        Linux.GetAffinity(_tid, mask, allowed.Length);
        if (allowed.SequenceEqual(words))
        {
            _allowedByMask = false;
            return;
        }

        allowed.CopyTo(words);
        Linux.SetAffinity(_tid, mask, allowed.Length);
    }

    /// <summary>The ring stops: the table holds it no more.</summary>
    private void LeaveProcessors()
    {
        for (int slot = 0; slot < s_onProcessor.Length; slot += SlotsPerLine)
            Interlocked.CompareExchange(ref s_onProcessor[slot], null, this);
        _behind = null;
    }
}
