using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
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

    private static bool Places => OperatingSystem.IsLinux() && RingEngine.SupportsLinuxArchitecture(RuntimeInformation.ProcessArchitecture);

    /// <summary>By processor: the ring that last looked while it ran there, of any pool.</summary>
    private static readonly RingThread?[] s_onProcessor = new RingThread?[Places ? ProcessorNumbers() * SlotsPerLine : 0];
    private static int s_sending; // 1 while a ring sends another away
    private static readonly long s_apartAfterTicks = Tuning.Ticks(Tuning.ApartAfterMilliseconds);

    /// <summary>
    /// Turns of a ring that has work between two looks, less one (RingThread.Loop): 4, or 16 where the number of the processor takes a
    /// system call, 225 ns rather than 1 (x64). That is arm64 with a C library that registers no rseq, glibc before 2.35 or musl: it has
    /// no other way to tell.
    /// </summary>
    internal static readonly int LookMask = Places && NumberTakesSystemCall() ? 15 : 3;

    private int _processor = -1;       // where it last saw itself, -1 while it does not look (no connection); written by it alone
    private int _behind;               // the thread of the ring it met there, and since when: not the ring, which may stop meanwhile
    private long _behindSince;
    private long _apartAgainAt;
    private int _sentFrom = -1;        // the processor another ring sent it away from, until it looks again
    private ulong[]? _allowed;         // the processors it may use, as of the last time it asked
    private bool _allowedByMask;       // whether a mask of the threads (taskset) limits them, rather than their cgroup alone

    /// <summary>The rings this one sent to another processor.</summary>
    internal long SentAway;

    /// <summary>The times this ring, sent away by another, was on another processor when it looked next.</summary>
    internal long MovedAway;

    /// <summary>Ring thread, which has work: does another ring that has some wait behind it?</summary>
    [MethodImpl(MethodImplOptions.NoInlining)] // the platform call it makes (Loop)
    private void LookBehind()
    {
        RingThread?[] onProcessor = s_onProcessor;
        int processor = Linux.sched_getcpu(), slot = processor * SlotsPerLine;
        if (Volatile.Read(ref _sentFrom) >= 0)
            Arrived(processor);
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
            _behind = 0;
            return;
        }

        // It has work and does not run, for this one does. Two rings that wake one after the other cross here all the time:
        // that is over sooner than a move would be
        long now = Stopwatch.GetTimestamp();
        if (_behind != other._tid)
        {
            _behind = other._tid;
            _behindSince = now;
        }

        if (now - _behindSince < s_apartAfterTicks || now < _apartAgainAt)
            return;
        // One at a time: the mask of a ring that is being sent away is not the one it is to have. This one tries again at its next look
        if (Interlocked.CompareExchange(ref s_sending, 1, 0) != 0)
            return;
        _behind = 0;
        Volatile.Write(ref onProcessor[slot], this);
        if (SendAway(other, processor))
            Volatile.Write(ref SentAway, SentAway + 1);
        else
            _apartAgainAt = now + s_contentionSampleTicks; // nowhere to go: as many rings as processors, or more
        Volatile.Write(ref s_sending, 0);
    }

    private bool IsAwakeOn(int processor) =>
        Volatile.Read(ref _processor) == processor && Volatile.Read(ref _shared.Sleeping) == 0 && Volatile.Read(ref _shared.IdleSince) == 0;

    /// <summary>Ring thread, sent away: where it is now tells whether it went.</summary>
    private void Arrived(int processor)
    {
        if (processor != _sentFrom)
            Volatile.Write(ref MovedAway, MovedAway + 1);
        Volatile.Write(ref _sentFrom, -1);
    }

    /// <summary>
    /// Has the other ring's thread go on on a processor without a ring that has work, then lets it go where it could before.
    /// (Its number names no other thread should it end meanwhile: the kernel gives a number again after all the others.)
    /// </summary>
    private unsafe bool SendAway(RingThread other, int processor)
    {
        if (Linux.sched_getcpu() != processor)
            return false; // this one was moved since it looked: the other may be elsewhere
        ulong* mine = stackalloc ulong[MaskWords], its = stackalloc ulong[MaskWords];
        int words = Linux.GetAffinity(_tid, mine, MaskWords);
        if (words <= 0 || Linux.GetAffinity(other._tid, its, MaskWords) != words)
            return false;
        Span<ulong> allowed = new(mine, words), free = new(its, words);
        if (!allowed.SequenceEqual(free))
            return false; // someone chose the processors of one of them
        if ((_allowed is null || !allowed.SequenceEqual(_allowed)) && !LearnWhoLimits(allowed))
            return false;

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
        Volatile.Write(ref other._sentFrom, processor);
        if (!_allowedByMask)
            allowed.Fill(ulong.MaxValue);
        return GiveBack(other, mine, words);
    }

    /// <summary>
    /// The other ring may go where it could before. If the kernel refuses that mask (its cgroup changed meanwhile, or a processor went
    /// offline), it gets the processors this one may use now, then all of them, which the kernel cuts down to its cgroup: a ring left
    /// on a few processors would stay there. False only once its thread has ended.
    /// </summary>
    private unsafe bool GiveBack(RingThread other, ulong* mask, int words)
    {
        if (Linux.SetAffinity(other._tid, mask, words) == 0)
            return true;
        if (Linux.GetAffinity(_tid, mask, words) == words && Linux.SetAffinity(other._tid, mask, words) == 0)
            return true;
        new Span<ulong>(mask, words).Fill(ulong.MaxValue);
        return Linux.SetAffinity(other._tid, mask, words) == 0;
    }

    /// <summary>
    /// The mask a thread is given stays: with the processors its cgroup allows now, it would not follow a cgroup that gets others
    /// later. So it is given all of them, which is no limit, unless a mask limits this thread too: then the same one. False when this
    /// thread's own mask could not be put back (its cgroup changed meanwhile): it learns again the next time.
    /// The kernel only tells which processors a thread may use now, never the mask it was given: a mask that covers the cgroup's
    /// processors looks like no mask, and one partly outside them like their intersection. Since Linux 6.2 the kernel goes back to
    /// the mask when the cgroup changes: these two threads then keep all the cgroup's processors, or that intersection.
    /// </summary>
    private unsafe bool LearnWhoLimits(ReadOnlySpan<ulong> allowed)
    {
        ulong* mask = stackalloc ulong[MaskWords];
        Span<ulong> words = new(mask, allowed.Length);
        _allowed = allowed.ToArray();
        _allowedByMask = true;
        words.Fill(ulong.MaxValue);
        if (Linux.SetAffinity(_tid, mask, allowed.Length) != 0)
            return true; // it keeps the mask it has
        Linux.GetAffinity(_tid, mask, allowed.Length);
        if (allowed.SequenceEqual(words))
        {
            _allowedByMask = false;
            return true;
        }

        allowed.CopyTo(words);
        if (Linux.SetAffinity(_tid, mask, allowed.Length) == 0)
            return true;
        _allowed = null; // it keeps all the cgroup's processors, where the kernel would have put it anyway
        return false;
    }

    /// <summary>The ring stops: the table holds it no more.</summary>
    private void LeaveProcessors()
    {
        for (int slot = 0; slot < s_onProcessor.Length; slot += SlotsPerLine)
            Interlocked.CompareExchange(ref s_onProcessor[slot], null, this);
        _behind = 0;
    }

    /// <summary>
    /// How many numbers sched_getcpu may give: the bits of a mask as the kernel writes it, its count of processors rounded up to 64.
    /// Not sysconf's count of them: on musl, that of the processors the process may use (4 for processors 4 to 7).
    /// </summary>
    internal static unsafe int ProcessorNumbers()
    {
        ulong* mask = stackalloc ulong[MaskWords];
        return Math.Max(Linux.GetAffinity(0, mask, MaskWords), 0) * 64;
    }

    /// <summary>Whether sched_getcpu takes 30 ns or more: 1 to 3 from rseq or the kernel's page, 100 or more by a system call.</summary>
    private static bool NumberTakesSystemCall()
    {
        const int Calls = 16;
        long fastest = long.MaxValue;
        for (int round = 0; round < 8; round++)
        {
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < Calls; i++)
                Linux.sched_getcpu();
            fastest = Math.Min(fastest, Stopwatch.GetTimestamp() - start);
        }

        return fastest * 1e9 / Stopwatch.Frequency >= Calls * 30;
    }
}
