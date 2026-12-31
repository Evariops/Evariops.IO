using System.Buffers;

namespace Evariops.IO.Rings.Network.Tests;

/// <summary>Something that a ring does, in its turn: it is held for as long as that lasts.</summary>
internal sealed class OnRing(Action act) : RingWorkItem
{
    public override void Execute() => act();
}

/// <summary>Memory that the application manages, and counts.</summary>
internal sealed class CountedMemory(int length) : MemoryManager<byte>
{
    private readonly byte[] _bytes = GC.AllocateArray<byte>(length, pinned: true);
    private int _pins, _unpins;

    public int Length => length;

    public int Pins => Volatile.Read(ref _pins);

    public int Unpins => Volatile.Read(ref _unpins);

    public bool Refuses { get; init; }

    /// <summary>What it does as it is pinned.</summary>
    public Action? Pinning { get; init; }

    public override Span<byte> GetSpan() => _bytes;

    public override MemoryHandle Pin(int elementIndex = 0)
    {
        if (Refuses)
            throw new NotSupportedException();
        Pinning?.Invoke();
        Interlocked.Increment(ref _pins);
        unsafe { return new MemoryHandle((void*)System.Runtime.InteropServices.Marshal.UnsafeAddrOfPinnedArrayElement(_bytes, elementIndex), pinnable: this); }
    }

    public override void Unpin() => Interlocked.Increment(ref _unpins);

    protected override void Dispose(bool disposing)
    {
    }
}
