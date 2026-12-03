using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace DiskRing;

// Lock-free building blocks. The library takes no lock anywhere: no thread ever waits for another one to release
// something (docs/experiments.md, phase 13). Threads only wait for the kernel (a ring with nothing to do, an I/O in
// progress). They allocate nothing once their items are registered. A test reads the metadata of the assembly and
// fails on any lock, blocking wait or concurrent collection.

/// <summary>
/// Test hook: called with a site number inside the windows where two threads race, so that a test can hold one of
/// them there while the other acts (LockFreeRaceTests). Null outside those tests: one static read per site.
/// </summary>
internal static class RaceWindow
{
    public const int WriterWaitPublished = 1, WriterWake = 2, WriterWoken = 3;
    public const int PumpWaitPublished = 4, PumpWake = 5, PumpWoken = 6;
    public const int LogRetiring = 7, LogDisposing = 8, LogSlotFreed = 9, LogDrainCheck = 10, LogBatchTaken = 11;

    public static Action<int>? Hook;
}

/// <summary>
/// Gives each registered item a stable index, so that lock-free stacks can link items by index and tag their head
/// against ABA (<see cref="IndexStack"/>). Chunks double in size (64, 128, 256... items): memory follows the number of
/// items, and an index never moves. Items are never removed: register only pooled objects.
/// </summary>
internal sealed class IndexRegistry<T> where T : class
{
    private const int FirstShift = 6; // the first chunk holds 64 items
    private const int Chunks = 26;    // 2^32 - 64 items in all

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

    public readonly bool IsEmpty => (int)Volatile.Read(ref Unsafe.AsRef(in _head)) == 0;

    public void Push<T>(IndexRegistry<T> registry, int index) where T : class => PushChain(registry, index, index);

    /// <summary>Pushes a chain of items already linked from <paramref name="first"/> to <paramref name="last"/>, in one CAS.</summary>
    public void PushChain<T>(IndexRegistry<T> registry, int first, int last) where T : class
    {
        ref int next = ref registry.Next(last);
        long head = Volatile.Read(ref _head);
        while (true)
        {
            next = (int)head - 1;
            long seen = Interlocked.CompareExchange(ref _head, Tagged(head, first), head);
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

    /// <summary>Takes every item at once (no ABA: nothing is read from the items): the top's index, linked down to the oldest, or -1.</summary>
    public int TakeAll()
    {
        long head = Volatile.Read(ref _head);
        while (true)
        {
            int top = (int)head - 1;
            if (top < 0)
                return -1;
            long seen = Interlocked.CompareExchange(ref _head, Tagged(head, -1), head);
            if (seen == head)
                return top;
            head = seen;
        }
    }

    /// <summary>Items in the stack, counted by walking it (diagnostics and tests: racy, bounded by the registry).</summary>
    public readonly int CountApproximately<T>(IndexRegistry<T> registry) where T : class
    {
        int count = 0, limit = registry.Count;
        for (int i = (int)Volatile.Read(ref Unsafe.AsRef(in _head)) - 1; i >= 0 && count < limit; i = Volatile.Read(ref registry.Next(i)))
            count++;
        return count;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long Tagged(long head, int index) => (((head >> 32) + 1) << 32) | (uint)(index + 1);
}

/// <summary>
/// A lock-free FIFO of registered items, for any number of producers and consumers, without allocation. Producers
/// push onto an inbound stack. A consumer pops from an outbound stack; when it is empty, the consumer takes the whole
/// inbound stack (one exchange), reverses it, keeps the oldest item and pushes the rest onto the outbound stack (one
/// CAS). Items leave in the order they came, except that two consumers refilling at the same moment may interleave
/// their two batches; none waits behind newer items for long, since nothing is taken inbound before outbound drains.
/// </summary>
internal struct IndexQueue
{
    private IndexStack _in;
    private IndexStack _out;

    public readonly bool IsEmpty => _in.IsEmpty && _out.IsEmpty;

    public void Enqueue<T>(IndexRegistry<T> registry, int index) where T : class => _in.Push(registry, index);

    public bool TryDequeue<T>(IndexRegistry<T> registry, out int index) where T : class
    {
        if (_out.TryPop(registry, out index))
            return true;
        int newest = _in.TakeAll();
        if (newest < 0)
            return _out.TryPop(registry, out index); // another consumer may have refilled it meanwhile

        // newest -> ... -> oldest becomes oldest -> ... -> newest (the chain is ours alone)
        int oldest = -1;
        for (int i = newest; i >= 0;)
        {
            ref int link = ref registry.Next(i);
            int next = link;
            link = oldest;
            oldest = i;
            i = next;
        }

        index = oldest;
        int rest = registry.Next(oldest);
        if (rest >= 0)
            _out.PushChain(registry, rest, newest);
        return true;
    }
}
