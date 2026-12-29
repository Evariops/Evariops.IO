using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// How many connections each ring carries, all addresses together: a new one goes to a ring that has no more than its share, or where there are
/// fewest, among the rings that no code holds at that moment.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RingLoads(RingPool pool)
{
    private readonly int[] _counts = new int[pool.CodeRingCount * Spacing];
    private readonly RingThread?[] _rings = new RingThread?[pool.CodeRingCount]; // those that were given one
    private int _next;
    private Total _total; // the connections of all the rings

    /// <summary>On a line of its own: whoever opens or closes a connection writes it.</summary>
    [StructLayout(LayoutKind.Explicit, Size = 192)]
    private struct Total
    {
        [FieldOffset(64)] public int Value;
    }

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
        // The first connection goes next to the ring that accepts, which makes a second ring from the start: there is always
        // one to stand in for the other when code holds it (RingListener.StandIn)
        int first = (int)((uint)(accepting.Index - pool.RingCount + rings + Interlocked.Increment(ref _next)) % (uint)rings), best = first;
        int fewest = int.MaxValue;
        int share = (Interlocked.Increment(ref _total.Value) - 1) / rings; // one ring at least has no more than that, and the first that has not will do
        for (int i = 0; i < rings; i++)
        {
            int at = first + i < rings ? first + i : first + i - rings;
            int count = Volatile.Read(ref _counts[at * Spacing]);

            // It would wait for the code that holds that ring to end, if it does. A ring that works looks held for a moment
            // too: far better than one that has been for long. The ring that accepts is held by nobody
            if (Volatile.Read(ref _rings[at]) is { } made && made != accepting && made.IsHeld)
                count += made.IsStuck(Stopwatch.GetTimestamp()) ? int.MaxValue / 2 : int.MaxValue / 4;
            if (count < fewest)
                (fewest, best) = (count, at);
            if (count <= share)
                break;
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
    public void Remove(RingThread ring)
    {
        Interlocked.Decrement(ref Count(ring));
        Interlocked.Decrement(ref _total.Value);
    }

    /// <summary>A connection went from one ring to live on another.</summary>
    public void Move(RingThread from, RingThread to)
    {
        Interlocked.Decrement(ref Count(from));
        Interlocked.Increment(ref Count(to));
    }

    private ref int Count(RingThread ring) => ref _counts[(ring.Index - pool.RingCount) * Spacing];
}
