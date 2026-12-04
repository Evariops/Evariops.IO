using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

// The ring's slab buffers: lent to leases and to reads of many blocks, given back on the ring or, from other
// threads, through a bitmap the ring drains at each turn.
internal sealed partial class RingThread
{
    private bool ReturnedBuffersEmpty
    {
        get
        {
            foreach (ref long word in _view.ReturnedBuffers.AsSpan(ReturnedPad, _returnedWords))
            {
                if (Volatile.Read(ref word) != 0)
                    return false;
            }

            return true;
        }
    }

    private bool DrainReturnedBuffers()
    {
        bool any = false;
        long[] returned = _view.ReturnedBuffers;
        for (int w = 0; w < _returnedWords; w++)
        {
            ref long word = ref returned[ReturnedPad + w];
            if (Volatile.Read(ref word) == 0)
                continue;
            long bits = Interlocked.Exchange(ref word, 0);
            while (bits != 0)
            {
                FreeBuffer(w * 64 + BitOperations.TrailingZeroCount(bits));
                bits &= bits - 1;
                any = true;
            }
        }

        return any;
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowReleasedTwice() =>
        throw new InvalidOperationException("A buffer was released twice (an IoLease disposed twice?).");

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int TakeBuffer()
    {
        int buffer = _freeBuffers[--_freeBufferCount];
        _bufferLent[buffer] = 1;
        return buffer;
    }

    private void FreeBuffer(int buffer)
    {
        if (_bufferLent[buffer] == 0)
            ThrowReleasedTwice();
        _bufferLent[buffer] = 0;
        _freeBuffers[_freeBufferCount++] = buffer;
    }

    /// <summary>Gives a slab buffer back, from any thread.</summary>
    public void ReleaseBuffer(int buffer)
    {
        if (IsCurrent)
        {
            FreeBuffer(buffer);
        }
        else
        {
            // The ring picks returned buffers up at its next turn. Waking it is only worth a syscall (and a
            // context switch) when operations are waiting for a buffer. The bit is set with a full fence before
            // BuffersWanted is read; the ring sets BuffersWanted before it looks at the bits behind a fence.
            long bit = 1L << (buffer & 63);
            if ((Interlocked.Or(ref _view.ReturnedBuffers[ReturnedPad + (buffer >> 6)], bit) & bit) != 0)
                ThrowReleasedTwice();
            if (Volatile.Read(ref _shared.BuffersWanted) != 0)
                Wake();
        }
    }

    /// <summary>Any thread: the address of a slab buffer (read from the callers' view, not from the engine the ring works on).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public nint BufferAddress(int buffer) => _view.Slab + (nint)buffer * _view.BufferSize;

    public Memory<byte> BufferMemory(int buffer)
    {
        NativeMemoryManager?[] managers = Volatile.Read(ref _view.BufferMemory) ?? InitBufferMemory();
        return (managers[buffer] ??= new NativeMemoryManager(BufferAddress(buffer), _view.BufferSize)).Memory;
    }

    private NativeMemoryManager?[] InitBufferMemory()
    {
        Interlocked.CompareExchange(ref _view.BufferMemory, new NativeMemoryManager?[_engine.BufferCount], null);
        return _view.BufferMemory!;
    }
}
