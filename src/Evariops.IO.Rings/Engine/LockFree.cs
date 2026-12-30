using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings;

// Lock-free building blocks. The library takes no lock anywhere: no thread ever waits for another one to release
// something (docs/rings/design.md). Threads only wait for the kernel (a ring with nothing to do, an I/O in
// progress). They allocate nothing once their items are registered. A test reads the metadata of the assembly and
// fails on any lock, blocking wait or concurrent collection.

/// <summary>
/// Gives each registered item a stable index, so that lock-free stacks can link items by index and tag their head
/// against ABA (<see cref="IndexStack"/>). Chunks double in size (64, 128, 256... items): memory follows the number of
/// items, and an index never moves. Items are never removed: register only pooled objects.
/// </summary>
internal sealed class IndexRegistry<T> where T : class
{
    private const int FirstShift = 6; // the first chunk holds 64 items
    private const int Chunks = 25;    // 2^31 - 64 items in all: every index is a positive int

    private readonly T?[]?[] _items = new T?[Chunks][];
    private readonly int[]?[] _next = new int[Chunks][];
    private int _count;

    /// <summary>Items registered so far.</summary>
    public int Count => Volatile.Read(ref _count);

    public int Register(T item)
    {
        int index = Interlocked.Increment(ref _count) - 1;
        (int chunk, int offset) = Locate(index);
        T?[] items = Volatile.Read(ref _items[chunk]) ?? AddChunk(chunk);
        Volatile.Write(ref items[offset], item);
        return index;
    }

    public T this[int index]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            (int chunk, int offset) = Locate(index);
            return _items[chunk]![offset]!;
        }
    }

    /// <summary>The link of an item in the stack that holds it (an item is in one stack at a time).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ref int Next(int index)
    {
        (int chunk, int offset) = Locate(index);
        return ref _next[chunk]![offset];
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static (int Chunk, int Offset) Locate(int index)
    {
        uint position = (uint)index + (1u << FirstShift);
        int chunk = BitOperations.Log2(position) - FirstShift;
        return (chunk, (int)(position - (1u << (chunk + FirstShift))));
    }

    private T?[] AddChunk(int chunk)
    {
        if (chunk >= Chunks)
            throw new InvalidOperationException("Too many pooled items.");
        int size = 1 << (chunk + FirstShift);
        // the links first: whoever sees the items of a chunk sees its links
        Interlocked.CompareExchange(ref _next[chunk], new int[size], null);
        Interlocked.CompareExchange(ref _items[chunk], new T?[size], null);
        return _items[chunk]!;
    }
}

/// <summary>
/// A lock-free LIFO stack of registered items (<see cref="IndexRegistry{T}"/>), for pools. Items are linked by index
/// and the head carries a tag bumped by every change, so that an item popped and pushed back while another thread
/// was about to pop cannot corrupt the stack (ABA). No allocation.
/// </summary>
[StructLayout(LayoutKind.Explicit, Size = 128)]
internal struct IndexStack
{
    // (tag << 32) | (index + 1), 0 when empty; alone on its cache line
    [FieldOffset(64)] private long _head;

    public void Push<T>(IndexRegistry<T> registry, int index) where T : class
    {
        ref int next = ref registry.Next(index);
        long head = Volatile.Read(ref _head);
        while (true)
        {
            next = (int)head - 1;
            long seen = Interlocked.CompareExchange(ref _head, Tagged(head, index), head);
            if (seen == head)
                return;
            head = seen;
        }
    }

    public bool TryPop<T>(IndexRegistry<T> registry, out int index) where T : class
    {
        long head = Volatile.Read(ref _head);
        while (true)
        {
            int top = (int)head - 1;
            if (top < 0)
            {
                index = -1;
                return false;
            }

            // A stale link (the top was popped and pushed again meanwhile) fails the exchange: the tag moved.
            int next = Volatile.Read(ref registry.Next(top));
            long seen = Interlocked.CompareExchange(ref _head, Tagged(head, next), head);
            if (seen == head)
            {
                index = top;
                return true;
            }

            head = seen;
        }
    }

    /// <summary>Items in the stack, counted by walking it (diagnostics and tests: racy, bounded by the registry).</summary>
    public readonly int CountApproximately<T>(IndexRegistry<T> registry) where T : class
    {
        int count = 0, limit = registry.Count;
        for (int i = (int)Volatile.Read(in _head) - 1; i >= 0 && count < limit; i = Volatile.Read(ref registry.Next(i)))
            count++;
        return count;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long Tagged(long head, int index) => (((head >> 32) + 1) << 32) | (uint)(index + 1);
}

/// <summary>
/// A value computed when it is first asked for, then kept: in the place of <see cref="Lazy{T}"/>, which locks. Threads that ask at once may each compute it:
/// the first one is kept, and all get that one. A failure is not kept: whoever asks next tries again.
/// </summary>
internal sealed class Once<T>(Func<T> compute)
{
    // Behind a reference, which is there whole or not at all. A structure beside its mark is two writes: another thread reads the one without the other
    private Kept? _kept;

    public T Value => (Volatile.Read(ref _kept) ?? Compute()).Value;

    private Kept Compute()
    {
        var made = new Kept(compute());
        return Interlocked.CompareExchange(ref _kept, made, null) ?? made;
    }

    private sealed class Kept(T value)
    {
        public readonly T Value = value;
    }
}
