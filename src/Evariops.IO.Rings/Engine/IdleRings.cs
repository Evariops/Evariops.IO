using System.Numerics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// The code rings of a pool that sleep and would take a connection from another (RingThread.Balance), and whether one of them is on its way to
/// look for one. Written as a ring falls asleep and wakes, read by those that never do.
/// </summary>
internal sealed class IdleRings
{
    /// <summary>One bit for each ring: those beyond take no part.</summary>
    public const int Most = 64;

    private const int Line = 16; // two cache lines, in longs: the processor fetches them by pairs
    private readonly long[] _shared = new long[3 * Line];

    private ref ulong Asleep => ref Unsafe.As<long, ulong>(ref _shared[Line]);

    private ref long Looking => ref _shared[2 * Line];

    public bool Any => Volatile.Read(ref Asleep) != 0;

    /// <summary>The ring is about to sleep. A full fence: what is given from here on wakes it, what was given before is there to see.</summary>
    public void Enter(int ring) => Interlocked.Or(ref Asleep, 1UL << ring);

    /// <summary>The ring is awake. False when it was woken to look for what was given: it has to, then to say so (<see cref="Looked"/>).</summary>
    public bool Leave(int ring) => (Interlocked.And(ref Asleep, ~(1UL << ring)) & (1UL << ring)) != 0;

    public void Looked() => Volatile.Write(ref Looking, 0);

    /// <summary>
    /// Wakes a ring that will look for what was given, unless one is on its way: one at a time, or a single piece of work would wake them
    /// all. False when none sleeps.
    /// </summary>
    /// <param name="pool">Whose rings these are.</param>
    /// <param name="after">The first ring behind this one, so that they do not all go to the same.</param>
    public bool WakeOne(RingPool pool, int after)
    {
        if (Volatile.Read(ref Looking) != 0)
            return true;
        if (!Any)
            return false;
        if (Interlocked.CompareExchange(ref Looking, 1, 0) != 0)
            return true;
        for (ulong asleep = Volatile.Read(ref Asleep); asleep != 0; asleep = Volatile.Read(ref Asleep))
        {
            int ring = (BitOperations.TrailingZeroCount(BitOperations.RotateRight(asleep, after)) + after) % Most;
            if (!Leave(ring))
                continue; // it woke by itself
            pool.CodeRingAt(ring)?.Wake(); // none: the pool is being disposed, which wakes them all
            return true;
        }

        Looked();
        return false;
    }
}
