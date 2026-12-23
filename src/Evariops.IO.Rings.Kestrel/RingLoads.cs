using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// How many connections each ring carries, all addresses together: a new one goes where there are fewest, among the rings
/// that no code holds at that moment.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RingLoads(RingPool pool)
{
    private readonly int[] _counts = new int[pool.CodeRingCount * Spacing];
    private readonly RingThread?[] _rings = new RingThread?[pool.CodeRingCount]; // those that were given one
    private int _next;

    private const int Spacing = 16; // a cache line each

    public RingPool Pool => pool;

    /// <summary>
    /// The ring of a new connection, which counts there from now on. <paramref name="accepting"/>, whose thread this is, takes
    /// it when another ring cannot be made: the pool is being disposed (that ring then ends the connection with its others),
    /// or the machine has no thread or no memory left for one.
    /// </summary>
    public RingThread Add(RingThread accepting)
    {
        int rings = pool.CodeRingCount;
        int first = (int)((uint)Interlocked.Increment(ref _next) % (uint)rings), best = first;
        int fewest = int.MaxValue;
        for (int i = 0; i < rings; i++)
        {
            int at = first + i < rings ? first + i : first + i - rings;
            int count = Volatile.Read(ref _counts[at * Spacing]);
            if (Volatile.Read(ref _rings[at]) is { } made && made != accepting && made.IsHeld)
                count += int.MaxValue / 2; // it would wait for that code to end, if it does. The ring that accepts is held by nobody
            if (count < fewest)
                (fewest, best) = (count, at);
        }

        RingThread ring;
        try
        {
            ring = pool.CodeRing(best);
            Volatile.Write(ref _rings[best], ring);
        }
        catch (Exception)
        {
            ring = accepting; // an exception here would end the process: this is a ring's thread
        }

        Interlocked.Increment(ref Count(ring));
        return ring;
    }

    /// <summary>Any thread: a connection left its ring.</summary>
    public void Remove(RingThread ring) => Interlocked.Decrement(ref Count(ring));

    private ref int Count(RingThread ring) => ref _counts[(ring.Index - pool.RingCount) * Spacing];
}
