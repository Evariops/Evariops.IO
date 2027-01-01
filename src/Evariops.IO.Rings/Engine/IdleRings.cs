using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// What the code rings of a pool give each other (RingThread.Balance): how many connections wait to be taken, and whether a ring is on its way to
/// look. Only a ring that has too much to do, and the one it calls, read or write it: one that wakes, serves and sleeps touches nothing but its own.
/// </summary>
internal sealed class IdleRings(RingPool pool)
{
    private const int Line = 16; // two cache lines, in longs: the processor fetches them by pairs
    private readonly long[] _shared = new long[3 * Line];

    private ref long Waiting => ref _shared[Line];

    private ref long Looking => ref _shared[2 * Line];

    /// <summary>Whether something was given that no ring has taken.</summary>
    public bool IsAnythingWaiting => Volatile.Read(ref Waiting) != 0;

    /// <summary>Something was given, and can be seen. A full fence, before its ring looks who sleeps.</summary>
    public void Gave() => Interlocked.Increment(ref Waiting);

    /// <summary>Whoever took it, for itself or back.</summary>
    public void Took() => Interlocked.Decrement(ref Waiting);

    /// <summary>Whether a ring sleeps that would take something.</summary>
    public bool Any
    {
        [MethodImpl(MethodImplOptions.NoInlining)]
        get
        {
            for (int i = 0; i < pool.CodeRingCount; i++)
            {
                if (pool.CodeRingAt(i) is { OffersItself: true })
                    return true;
            }

            return false;
        }
    }

    /// <summary>Whether a ring was called and has not looked yet. It does before all else once it is awake.</summary>
    public bool IsOneOnItsWay => Volatile.Read(ref Looking) != 0;

    /// <summary>The ring that was called has looked: another may be. A full fence, before it looks at what is left, and at who sleeps.</summary>
    public void Looked() => Interlocked.Exchange(ref Looking, 0);

    /// <summary>
    /// Wakes a ring that will look for what was given, unless one is on its way: one at a time, or a single piece of work would wake them
    /// all. False when none sleeps. The one that gave may be the last to sleep: it is called for its own.
    /// </summary>
    /// <param name="after">The first ring behind this one, so that they do not all go to the same.</param>
    public bool WakeOne(int after)
    {
        if (Volatile.Read(ref Looking) != 0)
            return true;
        while (Any)
        {
            if (Interlocked.CompareExchange(ref Looking, 1, 0) != 0)
                return true;
            RaceWindow.At(RaceWindow.SleeperSeen);
            int rings = pool.CodeRingCount;
            for (int i = 1; i <= rings; i++)
            {
                if (pool.CodeRingAt((after + i) % rings) is { OffersItself: true } ring && ring.TryCall())
                    return true;
            }

            // They all woke. But one that gave something meanwhile was told that a ring was on its way, and sleeps on that, for a second: it is looked for again, now that nobody is told so any more
            RaceWindow.At(RaceWindow.NobodyToWake);
            Looked();
            if (!IsAnythingWaiting)
                return false;
        }

        return false;
    }
}
