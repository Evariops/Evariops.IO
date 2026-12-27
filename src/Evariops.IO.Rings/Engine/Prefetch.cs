using System.Runtime.CompilerServices;
using System.Runtime.Intrinsics.X86;

namespace Evariops.IO.Rings;

/// <summary>
/// Asks the processor for the memory of an object a little before the code that needs it runs. A ring that serves thousands of
/// connections finds what it keeps for each out of the processor's caches, and waits 0.1 to 0.2 us for every line of it, one after the
/// other. It knows from the batch at hand whose turn comes next: asked for meanwhile, the lines come side by side.
/// </summary>
internal static class Prefetch
{
    /// <summary>
    /// The lines <paramref name="from"/> (0: its first) to <paramref name="to"/> of an object, that one not included. It is only a hint: an object
    /// that is shorter, or that the collector moves meanwhile, costs a read for nothing. Few at a time: a processor waits once it has
    /// some sixteen under way. Nothing on arm64, for which .NET has no such instruction.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static unsafe void Lines(object? of, int from, int to)
    {
        if (!Sse.IsSupported || of is null)
            return;
        byte* start = *(byte**)Unsafe.AsPointer(ref of);
        for (int line = from; line < to; line++)
            Sse.Prefetch0(start + line * 64);
    }
}
