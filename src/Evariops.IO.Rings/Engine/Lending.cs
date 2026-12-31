using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// The state of memory that the library lends to the application, in one word that any thread changes by CAS: whether it is lent, how many operations
/// hold it (pins: a write that has not ended, a socket that sends it), and the generation, which counts its lendings.
/// </summary>
/// <remarks>
/// What is lent goes from one caller to the next, and those may serve two clients. So that no byte of one can get to the other, whatever the application
/// does: memory kept from an older lending throws, for its generation is not the current one; and memory that an operation holds is lent to nobody else before
/// that operation ends, though its caller gave it back.
/// </remarks>
internal static class Lending
{
    public const int Lent = 1;
    public const int Orphaned = 2;            // its ring stopped meanwhile (RingThread.Buffers)
    private const int Pin = 1 << 2;           // 1,023 of them
    private const int Pins = ((1 << 10) - 1) << 2;
    private const int GenerationShift = 12;   // 20 bits

    public static int Generation(int state) => state >>> GenerationShift;

    /// <summary>Whether somebody has it, or an operation of theirs.</summary>
    public static bool IsHeld(int state) => (state & (Lent | Pins)) != 0;

    public static bool IsPinned(int state) => (state & Pins) != 0;

    /// <summary>Whether it is lent, for the lending whose generation is <paramref name="generation"/>, of which <paramref name="mask"/> says the bits that are known.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool Is(int state, int generation, int mask) => (state & Lent) != 0 && (Generation(state) & mask) == generation;

    /// <summary>Whoever has it, when nobody holds it: a new lending. Returns its generation.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int Begin(ref int state)
    {
        int begun = ((state >>> GenerationShift) + 1) << GenerationShift | Lent;
        Volatile.Write(ref state, begun); // nobody else changes it: an older lending finds it is not the current one
        return begun >>> GenerationShift;
    }

    /// <summary>
    /// Any thread: ends a lending. False when it had ended already. <paramref name="isFree"/>: nothing holds the memory any more, and whoever is told so gives it back, once.
    /// </summary>
    public static bool TryEnd(ref int state, int generation, int mask, out bool isFree, out bool isOrphaned)
    {
        int seen = Volatile.Read(ref state);
        while (true)
        {
            isFree = !IsPinned(seen);
            isOrphaned = (seen & Orphaned) != 0;
            if (!Is(seen, generation, mask))
                return false;
            int before = Interlocked.CompareExchange(ref state, seen & ~(isFree ? Lent | Orphaned : Lent), seen);
            if (before == seen)
                return true;
            seen = before;
        }
    }

    /// <summary>Any thread: an operation holds it. False when the lending has ended.</summary>
    public static bool TryPin(ref int state, int generation, int mask)
    {
        int seen = Volatile.Read(ref state);
        while (Is(seen, generation, mask))
        {
            if ((seen & Pins) == Pins)
                ThrowTooManyPins();
            int before = Interlocked.CompareExchange(ref state, seen + Pin, seen);
            if (before == seen)
                return true;
            seen = before;
        }

        return false;
    }

    /// <summary>Any thread: the operation ended. True when it was the last to hold memory whose lending had ended: whoever is told so gives it back.</summary>
    public static bool Unpin(ref int state, out bool isOrphaned)
    {
        int seen = Volatile.Read(ref state);
        while (true)
        {
            int left = seen - Pin;
            bool isFree = !IsHeld(left);
            isOrphaned = (seen & Orphaned) != 0;
            int before = Interlocked.CompareExchange(ref state, isFree ? left & ~Orphaned : left, seen);
            if (before == seen)
                return isFree;
            seen = before;
        }
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowTooManyPins() => throw new InvalidOperationException("Too many operations hold this memory at once: 1,023 at most.");
}

/// <summary>
/// The memory of one lending as <see cref="Memory{T}"/>. Kept beyond it, it throws; pinned (as each operation on it does, of this library or of .NET), it holds what it was lent. One is
/// made for each caller that asks for memory rather than for a span.
/// </summary>
internal abstract class LentMemoryManager : MemoryManager<byte>
{
    protected override void Dispose(bool disposing)
    {
    }

    /// <summary>The memory of a lending, whole.</summary>
    public static Memory<byte> Of(LentMemoryManager lending, int length) => lending.CreateMemory(length);
}
