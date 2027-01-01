using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

// What others keep of each ring (RingLocal), by the place that each of them has in all rings
internal sealed partial class RingThread
{
    private static int s_places;

    private object?[] _locals = []; // the ring thread's alone

    public static int NewPlace() => Interlocked.Increment(ref s_places) - 1;

    /// <summary>Ring thread: what is at a place, or null: nobody asked for it on this ring yet.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public object? LocalAt(int place)
    {
        object?[] locals = _locals;
        return (uint)place < (uint)locals.Length ? locals[place] : null;
    }

    /// <summary>Ring thread.</summary>
    public void SetLocal(int place, object local)
    {
        if (place >= _locals.Length)
            Array.Resize(ref _locals, Math.Max(place + 1, 2 * _locals.Length));
        _locals[place] = local;
    }
}
