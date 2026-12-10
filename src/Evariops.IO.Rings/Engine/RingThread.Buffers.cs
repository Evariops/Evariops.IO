using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

// The ring's slab buffers: lent to leases and to reads of many blocks, given back on the ring or, from other
// threads, through a bitmap the ring drains at each turn.
//
// Each buffer has a state word that any thread may read (_view.BufferStates): the count of its lendings (the
// generation, from bit 2), Lent while it is out, Orphaned when it was still out as its ring stopped. A lease carries
// the generation it was lent with, in the bits of its buffer index that the index does not use: it can give back only
// that lending, once (one CAS from Lent to free), and reads its bytes only while that lending lasts. A stray second
// Dispose, or a Span read after Dispose, throws on the caller instead of freeing or reading a buffer lent to someone
// else since.
internal sealed partial class RingThread
{
    private const int Lent = 1, Orphaned = 2, GenerationShift = 2;
    private const int LeaseIndexBits = 20;                       // Buffers x BufferSize fits an int: at most 524,287 buffers
    private const int LeaseIndexMask = (1 << LeaseIndexBits) - 1;
    private const int LeaseGenerationMask = (1 << (31 - LeaseIndexBits)) - 1; // 2,048 lendings before a generation repeats

    // Buffers still lent when the ring stopped, plus OrphanBias while the ring counts them: the last lease given back
    // after the ring stopped frees the slab (RingThread.Loop keeps it for them).
    private const int OrphanBias = 1 << 30;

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

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int TakeBuffer()
    {
        if (_slabPending)
            RegisterSlab();
        int buffer = _freeBuffers[--_freeBufferCount];
        ref int state = ref _view.BufferStates[buffer];
        Volatile.Write(ref state, (((state >> GenerationShift) + 1) << GenerationShift) | Lent); // a new lending
        return buffer;
    }

    private bool _slabPending; // ring thread: the slab is registered when the first buffer is lent (Linux)

    /// <summary>
    /// Ring thread, lending its first buffer: the slab goes into the kernel's table now (pinned once, for the ring's
    /// life). An application that never lends a buffer pins no slab.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void RegisterSlab()
    {
        _slabPending = false;
        _engine.RegisterSlabNow();
        ExcludeFromInline(); // pinning the slab is the library's work, not the time of the continuation that asked for a buffer
        ReportRefusals();
    }

    private void FreeBuffer(int buffer) => _freeBuffers[_freeBufferCount++] = buffer;

    /// <summary>The lease of a buffer that this operation was lent: its index and the generation of that lending.</summary>
    public int LeaseOf(int buffer) => buffer | ((Volatile.Read(ref _view.BufferStates[buffer]) >> GenerationShift & LeaseGenerationMask) << LeaseIndexBits);

    /// <summary>Any thread: gives back the buffer of a lease, once.</summary>
    public void ReleaseLease(int lease) => Release(lease & LeaseIndexMask, lease >> LeaseIndexBits);

    /// <summary>Any thread: gives back a buffer the library lent itself (a block of a read of many, a failed read).</summary>
    public void ReleaseBuffer(int buffer) =>
        Release(buffer, Volatile.Read(ref _view.BufferStates[buffer]) >> GenerationShift & LeaseGenerationMask);

    private void Release(int buffer, int generation)
    {
        ref int state = ref _view.BufferStates[buffer];
        int s = Volatile.Read(ref state);
        while (true)
        {
            if ((s & Lent) == 0 || (s >> GenerationShift & LeaseGenerationMask) != generation)
                ThrowLeaseReleased();
            int seen = Interlocked.CompareExchange(ref state, s & ~(Lent | Orphaned), s);
            if (seen == s)
                break;
            s = seen;
        }

        if ((s & Orphaned) != 0)
        {
            // The ring has stopped and kept its slab for the leases still out: the last one frees it
            if (Interlocked.Decrement(ref _orphans) == 0)
                _engine.FreeSlab();
            return;
        }

        if (IsCurrent)
        {
            FreeBuffer(buffer);
            return;
        }

        // The ring picks returned buffers up at its next turn. Waking it is only worth a syscall (and a context switch)
        // when operations are waiting for a buffer. The bit is set with a full fence before BuffersWanted is read; the
        // ring sets BuffersWanted before it looks at the bits behind a fence.
        Interlocked.Or(ref _view.ReturnedBuffers[ReturnedPad + (buffer >> 6)], 1L << (buffer & 63));
        if (Volatile.Read(ref _shared.BuffersWanted) != 0)
            Wake();
    }

    /// <summary>
    /// Ring thread, stopping: the buffers still lent become orphans, and the slab is kept for them unless there are
    /// none. Returns whether the slab can be freed now.
    /// </summary>
    private bool OrphanLentBuffers()
    {
        int[] states = _view.BufferStates;
        Volatile.Write(ref _orphans, OrphanBias);
        for (int b = 0; b < states.Length; b++)
        {
            int s = Volatile.Read(ref states[b]);
            while ((s & Lent) != 0)
            {
                int seen = Interlocked.CompareExchange(ref states[b], s | Orphaned, s);
                if (seen == s)
                {
                    Interlocked.Increment(ref _orphans);
                    break;
                }

                s = seen;
            }
        }

        return Interlocked.Add(ref _orphans, -OrphanBias) == 0;
    }

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowLeaseReleased() =>
        throw new InvalidOperationException("This lease was already disposed: its buffer is back with its ring (an IoLease disposed twice, or a copy of it disposed after the original).");

    [DoesNotReturn, MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowLeaseDisposed() =>
        throw new ObjectDisposedException(nameof(IoLease), "The lease was disposed: its buffer is back with its ring.");

    /// <summary>Any thread: the address of a lease's bytes, while the lending lasts.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public nint LeaseAddress(int lease)
    {
        int buffer = lease & LeaseIndexMask;
        int s = Volatile.Read(ref _view.BufferStates[buffer]);
        if ((s & Lent) == 0 || (s >> GenerationShift & LeaseGenerationMask) != lease >> LeaseIndexBits)
            ThrowLeaseDisposed();
        return BufferAddress(buffer);
    }

    /// <summary>Any thread: a lease's bytes as memory, while the lending lasts.</summary>
    public Memory<byte> LeaseMemory(int lease)
    {
        LeaseAddress(lease); // checks the lending
        return BufferMemory(lease & LeaseIndexMask);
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

    // ---- Caller memory registered with the kernel (RingMemory.RegisteredIndex) ----

    /// <summary>Whether operations on a <see cref="RingMemory"/> should carry it (any thread).</summary>
    internal bool RegistersMemory => _engine.RegistersCallerBuffers;

    /// <summary>Ring thread: registers a block of caller memory with the engine; its index among the registered buffers, or -1.</summary>
    internal int RegisterMemory(nint address, int length)
    {
        Debug.Assert(IsCurrent);
        int index = _engine.RegisterCallerBuffer(address, length);
        // Pinning the block's pages is the library's work (milliseconds for an arena of a gigabyte), not the time of the
        // continuation that issued the operation: excluded, as the open of a ring's handle is
        ExcludeFromInline();
        if (index < 0)
            ReportRefusals();
        return index;
    }

    /// <summary>
    /// Ring thread: takes into this ring's table the block that <paramref name="source"/> (a ring of the same pool)
    /// registered as <paramref name="sourceIndex"/>, without pinning it again (Linux 6.13). Its index, or -1.
    /// </summary>
    internal int CloneMemory(RingThread source, int sourceIndex, int length)
    {
        Debug.Assert(IsCurrent);
        if (!Pool.Options.CloneRegisteredMemory || source.Pool != Pool || source.IsStopping)
            return -1;
        int index = _engine.CloneCallerBuffer(source._engine, sourceIndex, length);
        ExcludeFromInline(); // a system call of the library, as a registration
        return index;
    }

    /// <summary>Whether this ring can take a block from another ring's table (any thread: set once, as the ring starts).</summary>
    internal bool ClonesMemory => Pool.Options.CloneRegisteredMemory && _engine is UringEngine;

    /// <summary>Blocks this ring took from another ring's table instead of registering them (tests, the bench).</summary>
    internal long ClonedBlocks => _engine is UringEngine uring ? Volatile.Read(ref uring.ClonedBlocks) : 0;

    /// <summary>errno of the last clone the kernel refused on this ring, 0 if none (diagnostics).</summary>
    internal int LastCloneError => _engine is UringEngine uring ? Volatile.Read(ref uring.LastCloneError) : 0;

    private long _refusalsReported; // ring thread: the engine's refusals already passed on to the pool

    /// <summary>Ring thread: a registration the engine refused since the last look goes to the pool, which says the first.</summary>
    private void ReportRefusals()
    {
        long refused = Volatile.Read(ref _engine.RegistrationsRefused);
        if (refused == _refusalsReported)
            return;
        _refusalsReported = refused;
        Pool.RegistrationRefused(Index, Volatile.Read(ref _engine.RefusalReason));
    }

    /// <summary>The ring's slab while it is allocated (any thread).</summary>
    internal long SlabBytes => _engine.SlabBytes;

    /// <summary>Memory this ring has registered with the kernel now (any thread: approximate).</summary>
    internal long RegisteredBytes => Volatile.Read(ref _engine.RegisteredBytes);

    /// <summary>The part of <see cref="RegisteredBytes"/> that is the slab: 0 until it is registered (any thread).</summary>
    internal long RegisteredSlabBytes => Volatile.Read(ref _engine.RegisteredSlabBytes);

    /// <summary>Registrations refused on this ring (any thread).</summary>
    internal long RegistrationsRefused => Volatile.Read(ref _engine.RegistrationsRefused);

    /// <summary>Any thread: the memory registered as <paramref name="index"/> is freed: the ring forgets it (on its thread).</summary>
    internal void ForgetMemory(int index)
    {
        if (IsCurrent)
            _engine.UnregisterCallerBuffer(index);
        else
            TryPost(new ForgetMemoryItem(this, index)); // a stopped ring has no registered buffers left
    }

    private sealed class ForgetMemoryItem(RingThread ring, int index) : RingWorkItem
    {
        public override void Execute() => ring._engine.UnregisterCallerBuffer(index);
    }

    /// <summary>Ring thread: registers a file's descriptor with the engine; its place in the ring's table of files, or -1.</summary>
    internal int RegisterFile(int fd)
    {
        Debug.Assert(IsCurrent);
        return _engine.RegisterFile(fd);
    }

    /// <summary>Files registered in this ring's table now (tests; any thread: approximate).</summary>
    internal int RegisteredFiles => _engine.RegisteredFiles;

    /// <summary>Files this ring could not register (every place taken): they work through their descriptor (any thread).</summary>
    internal long FileRegistrationsRefused => Volatile.Read(ref _engine.FileRegistrationsRefused);

    /// <summary>Any thread: the file registered at <paramref name="index"/> is closed: the ring empties its place (on its thread).</summary>
    internal void ForgetFile(int index)
    {
        if (IsCurrent)
            _engine.UnregisterFile(index);
        else
            TryPost(new ForgetFileItem(this, index)); // a stopped ring has no table left
    }

    private sealed class ForgetFileItem(RingThread ring, int index) : RingWorkItem
    {
        public override void Execute() => ring._engine.UnregisterFile(index);
    }
}
