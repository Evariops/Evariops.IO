using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Network;

/// <summary>A piece of pinned memory that a connection writes its responses into, then its socket sends.</summary>
[SupportedOSPlatform("linux")]
internal sealed class Block : IMemoryOwner<byte>
{
    /// <summary>What a response of a few headers and a small body fits in.</summary>
    public const int Small = 4096;

    /// <summary>What a record of TLS holds (<see cref="RecordMemory"/>).</summary>
    public const int Medium = 16 * 1024;

    /// <summary>What the rest of a larger one goes to: fewer pieces for the kernel to walk through.</summary>
    public const int Large = 64 * 1024;

    private readonly byte[] _array;
    private readonly int _offset;
    private readonly Block? _of;  // the block this one is a part of (Part)
    private readonly bool _isBare;  // no memory of its own: it stands for one of these, then for another
    private HeldArrays? _held;      // where the memory of the application is (OfMemory), if it is in arrays
    private SafeFileHandle? _file;  // a piece of a file, sent from the system's cache (OfFile)...
    private long _position;         // ... from there on
    private int _holders;         // the last to be done with it gives it back; 0: it is free
    public LentMemory? Lent { get; private set; } // memory of the application, sent from where it is (OfMemory)
    public LentPieces? Pieces { get; } // of such memory, when it is made for several of them (OfPieces)
    public nint Address { get; private set; }
    public int Capacity { get; private set; }

    public int Written;  // up to there, by the connection's writer
    public int Start;    // what is to be sent of it: from there...
    public int End;      // ... to there
    public Block? Next;  // in its chain, or among the free ones
    public Block? Last;  // of the chain it is the first of
    public RecordMemory? RentedFrom; // by the server, rather than by the connection's output

    private Block(byte[] array, int offset, int capacity)
    {
        _array = array;
        _offset = offset;
        Capacity = capacity;
        unsafe { Address = (nint)Unsafe.AsPointer(ref array[offset]); }
    }

    private Block(Block of, int start)
    {
        _of = of;
        _array = of._array;
        _offset = of._offset;
        Address = of.Address;
        Capacity = Written = of.Written; // nothing more is written in it
        Start = start;
    }

    private Block(LentPieces? pieces)
    {
        _array = [];
        _isBare = true;
        Pieces = pieces;
    }

    /// <summary>
    /// A piece of a file, that takes the place of the memory it would be read into: written by whoever asked for that memory,
    /// who never looks at it (<see cref="FileMemory"/>), and sent by the kernel from its cache. The file stays open until then.
    /// </summary>
    public static Block OfFile(SafeFileHandle file, long position, int length)
    {
        Block block = BlockStock.RentBare(); // first: without memory for it, the file would stay open for good
        bool held = false;
        file.DangerousAddRef(ref held); // closed: it throws, and the block is the collector's
        block._file = file;
        block._position = position;
        block.Capacity = length;
        Volatile.Write(ref block._holders, 1);
        return block;
    }

    /// <summary>
    /// Memory of the application, pinned until <paramref name="lent"/> is given back, that takes the place of what it would be
    /// copied into, in the same way.
    /// </summary>
    public static Block OfMemory(LentMemory lent, nint address, int length)
    {
        Block block = BlockStock.RentBare();
        block.Lent = lent;
        block.Address = address;
        block.Capacity = length;
        Volatile.Write(ref block._holders, 1);
        return block;
    }

    /// <summary>The same for several pieces of it, as many as <paramref name="count"/> at most, none of which is there yet (<see cref="Add"/>).</summary>
    public static Block OfPieces(LentMemory lent, int count)
    {
        Block block = BlockStock.RentForPieces();
        block.Lent = lent;
        block.Pieces!.Begin(count);
        Volatile.Write(ref block._holders, 1);
        return block;
    }

    /// <summary>The writer: it stands for that memory too, behind what it has; for that alone, if it is not made for several (<see cref="OfMemory"/>).</summary>
    public void Add(nint address, int length)
    {
        if (Pieces is { } pieces)
            pieces.Add(address, length);
        else
            Address = address;
        Capacity += length;
    }

    /// <summary>The address of an array of the application, which the collector leaves there until the block goes back.</summary>
    public nint Hold(byte[] array) => (_held ??= new HeldArrays()).Hold(array);

    /// <summary>The sender: the kernel took that many bytes of what was left.</summary>
    public void Skip(int bytes)
    {
        Start += bytes;
        Pieces?.Skip(bytes);
    }

    public bool IsFile => _file is not null;

    /// <summary>Whether it has no memory of its own (<see cref="OfFile"/>, <see cref="OfMemory"/>).</summary>
    public bool IsBare => _isBare;

    /// <summary>Whether its bytes are there already: whoever asked for memory to write them gets none (<see cref="FileMemory"/>).</summary>
    public bool IsWritten => _file is not null || Lent is not null;

    /// <summary>The descriptor of the file, open as long as the block is held.</summary>
    public int Descriptor => (int)_file!.DangerousGetHandle();

    /// <summary>Where what is left to be sent of it begins in the file.</summary>
    public long Position => _position + Start;

    /// <summary>The writer: nothing more is written in it.</summary>
    public void Seal() => Capacity = Written;

    /// <summary>A block that stands for a state (<see cref="RingOutput"/>), never written.</summary>
    public static Block Mark() => new(GC.AllocateUninitializedArray<byte>(1, pinned: true), 0, 0);

    public int Left => Capacity - Written;

    public Memory<byte> Free => MemoryMarshal.CreateFromPinnedArray(_array, _offset + Written, Capacity - Written);

    public Span<byte> FreeSpan => MemoryMarshal.CreateSpan(ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_array), _offset + Written), Capacity - Written);

    public Memory<byte> Filled => MemoryMarshal.CreateFromPinnedArray(_array, _offset, Written);

    /// <summary>
    /// Any thread: holds the block too, unless it is free: each holder returns it. It may have been given back and be
    /// another's by now: to know, look afterwards at what is still one's own (<see cref="RingOutput"/>).
    /// </summary>
    public bool TryHold()
    {
        int holders = Volatile.Read(ref _holders);
        while (holders > 0)
        {
            int seen = Interlocked.CompareExchange(ref _holders, holders + 1, holders);
            if (seen == holders)
                return true;
            holders = seen;
        }

        return false;
    }

    /// <summary>What was written in a shared block from <paramref name="start"/> on, to be sent on its own.</summary>
    public Block Part(int start) => new(this, start);

    /// <summary>A block of <paramref name="size"/> bytes at least, empty.</summary>
    public static Block Rent(int size)
    {
        Block block = size <= Large ? BlockStock.Rent(size) : LargerBlocks.Rent(size);
        Volatile.Write(ref block._holders, 1);
        return block;
    }

    /// <summary>One that is cut from no other's memory.</summary>
    public static Block Allocate(int size) => new(GC.AllocateUninitializedArray<byte>(size, pinned: true), 0, size);

    /// <summary>Any thread: one of its holders neither writes nor sends it any more.</summary>
    public void Return()
    {
        if (_of is not null)
        {
            _of.Return();
            return;
        }

        if (Interlocked.Decrement(ref _holders) != 0)
            return;
        Written = Start = End = 0;
        Last = null;
        if (_isBare)
        {
            SafeFileHandle? file = _file;
            LentMemory? lent = Lent;
            _file = null;
            Lent = null;
            Address = 0;
            Capacity = 0;
            _held?.LetGo();
            BlockStock.Return(this);
            file?.DangerousRelease();
            lent?.GiveBack();
            return;
        }

        if (Capacity > Large)
            LargerBlocks.Return(this);
        else if (Capacity is Small or Medium or Large)
            BlockStock.Return(this);
    }

    Memory<byte> IMemoryOwner<byte>.Memory => MemoryMarshal.CreateFromPinnedArray(_array, _offset, Capacity);

    /// <summary>Whoever rented it from <see cref="RecordMemory"/> is done with it. Once: the second time, it may be another's.</summary>
    void IDisposable.Dispose() => Interlocked.Exchange(ref RentedFrom, null)?.Return(this);

    /// <summary>Fills <paramref name="blocks"/> with new ones that have no memory of their own.</summary>
    public static void AllocateBare(Block?[] blocks, bool forPieces)
    {
        for (int i = 0; i < blocks.Length; i++)
            blocks[i] = new Block(forPieces ? new LentPieces() : null);
    }

    /// <summary>Fills <paramref name="blocks"/> with new ones, cut from one array and aligned on its pages: a file that bypasses the system's cache is read straight into them.</summary>
    public static void Allocate(Block?[] blocks, int size)
    {
        const int Page = 4096;
        byte[] array = GC.AllocateUninitializedArray<byte>(blocks.Length * size + Page, pinned: true); // its pages come when they are written
        int first;
        unsafe { first = (int)(-(nint)Unsafe.AsPointer(ref array[0]) & (Page - 1)); }
        for (int i = 0; i < blocks.Length; i++)
            blocks[i] = new Block(array, first + i * size, size);
    }
}

/// <summary>
/// The blocks that wait to be used again. A ring has some of its own; the threads of the pool share those of the processor they run on,
/// which one of them takes for as long as it rents or returns. Kept by each thread, a hundred threads
/// that had each served one block of each size held 46 MB, pinned, for as long as they lived.
/// </summary>
/// <remarks>
/// After a calm time, what nobody used goes to the collector, which says when it is worth it: at each full collection (<see cref="Trim"/>).
/// </remarks>
[SupportedOSPlatform("linux")]
internal static class BlockStock
{
    /// <summary>What nobody touched for that long goes at the next full collection, in milliseconds.</summary>
    private const int Calm = 10_000;

    private const int Apart = 128 / 8; // references between two processors' places: they share no line, nor a pair that the processor fetches together

    /// <summary>A ring's own: a ring is a thread, and they go with it. Not a field of the ring, whose library knows no <see cref="Block"/>: it would have no type there.</summary>
    [ThreadStatic]
    private static Kept? t_ofRing;

    private static readonly Kept?[] s_ofProcessors = new Kept?[Environment.ProcessorCount * Apart];

    static BlockStock() => _ = new AtFullCollections();

    /// <summary>Blocks of the three sizes, and those without memory.</summary>
    private sealed class Kept
    {
        public readonly FreeBlocks Small = new(Block.Small, 16, FreeBlocks.SmallShelves), Medium = new(Block.Medium, 8, FreeBlocks.MediumShelves), Large = new(Block.Large, 4, FreeBlocks.LargeShelves), Bare = new(FreeBlocks.NoMemory, 16, FreeBlocks.BareShelves), ForPieces = new(FreeBlocks.Several, 4, FreeBlocks.ShelvesForPieces);
        public long UsedAt;

        public FreeBlocks Of(int size) => size <= Block.Small ? Small : size <= Block.Medium ? Medium : Large;

        public FreeBlocks Of(Block block) => !block.IsBare ? Of(block.Capacity) : block.Pieces is null ? Bare : ForPieces;
    }

    /// <summary>A block of <paramref name="size"/> bytes at least, of <see cref="Block.Large"/> at most.</summary>
    public static Block Rent(int size)
    {
        if (RingThread.Current is not null)
            return (t_ofRing ??= new Kept()).Of(size).Rent();
        Kept kept = Take();
        Block block = kept.Of(size).Rent();
        PutBack(kept);
        return block;
    }

    /// <summary>One without memory of its own.</summary>
    public static Block RentBare()
    {
        if (RingThread.Current is not null)
            return (t_ofRing ??= new Kept()).Bare.Rent();
        Kept kept = Take();
        Block block = kept.Bare.Rent();
        PutBack(kept);
        return block;
    }

    /// <summary>The same, for several pieces of memory (<see cref="Block.OfPieces"/>).</summary>
    public static Block RentForPieces()
    {
        if (RingThread.Current is not null)
            return (t_ofRing ??= new Kept()).ForPieces.Rent();
        Kept kept = Take();
        Block block = kept.ForPieces.Rent();
        PutBack(kept);
        return block;
    }

    public static void Return(Block block)
    {
        if (RingThread.Current is not null)
        {
            (t_ofRing ??= new Kept()).Of(block).Return(block);
            return;
        }

        Kept kept = Take();
        kept.Of(block).Return(block);
        PutBack(kept);
    }

    // The processor's own, or those of another one: a thread that lost its processor may hold them
    private static Kept Take()
    {
        Kept?[] all = s_ofProcessors;
        int place = Thread.GetCurrentProcessorId() * Apart % all.Length;
        for (int looked = 0; looked < all.Length; looked += Apart)
        {
            if (Volatile.Read(ref all[place]) is not null && Interlocked.Exchange(ref all[place], null) is { } kept)
                return kept;
            place = place + Apart == all.Length ? 0 : place + Apart;
        }

        return new Kept();
    }

    private static void PutBack(Kept kept)
    {
        kept.UsedAt = Environment.TickCount64;
        Kept?[] all = s_ofProcessors;
        int place = Thread.GetCurrentProcessorId() * Apart % all.Length;
        for (int looked = 0; looked < all.Length; looked += Apart)
        {
            if (Volatile.Read(ref all[place]) is null && Interlocked.CompareExchange(ref all[place], kept, null) is null)
                return;
            place = place + Apart == all.Length ? 0 : place + Apart;
        }

        // More threads at once than processors: the collector's
    }

    /// <summary>Gives the collector what nobody used for <paramref name="calm"/> milliseconds (any thread).</summary>
    internal static void Trim(int calm = Calm)
    {
        long before = Environment.TickCount64 - calm;
        for (int i = 0; i < s_ofProcessors.Length; i += Apart)
        {
            if (Volatile.Read(ref s_ofProcessors[i]) is { } seen && Volatile.Read(ref seen.UsedAt) <= before
                && Interlocked.Exchange(ref s_ofProcessors[i], null) is { } kept && kept.UsedAt > before)
                PutBack(kept); // used, or another's, in between
        }

        FreeBlocks.Trim(before);
        LargerBlocks.Trim(before);
    }

    /// <summary>An object nothing refers to: the runtime runs its finalizer after a collection, a full one once it is old.</summary>
    private sealed class AtFullCollections
    {
        ~AtFullCollections()
        {
            if (Environment.HasShutdownStarted)
                return;
            Trim();
            GC.ReRegisterForFinalize(this);
        }
    }
}

/// <summary>
/// Free blocks of one size, last used first: their bytes are still in the processor's cache. Used by one thread at a time. A ring that
/// returns more than it rents (it sends what others write) passes them on by the crate, with one
/// atomic operation for the lot, to those that rent more than they return. Beyond what the common shelves hold, the
/// collector takes them: a burst leaves nothing behind but those, for a while (<see cref="BlockStock.Trim"/>).
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class FreeBlocks(int size, int perCrate, Block?[]?[] shelves)
{
    public static readonly Block?[]?[] SmallShelves = new Block?[]?[64], MediumShelves = new Block?[]?[32], LargeShelves = new Block?[]?[32], BareShelves = new Block?[]?[32], ShelvesForPieces = new Block?[]?[32];
    public const int NoMemory = 0, Several = -1;

    private static long s_usedAt; // when a crate last came to a shelf, or left one

    public static void Trim(long before)
    {
        if (Volatile.Read(ref s_usedAt) > before)
            return;
        Clear(SmallShelves);
        Clear(MediumShelves);
        Clear(LargeShelves);
        Clear(BareShelves);
        Clear(ShelvesForPieces);

        static void Clear(Block?[]?[] shelves)
        {
            for (int i = 0; i < shelves.Length; i++)
            {
                if (Volatile.Read(ref shelves[i]) is not null)
                    Interlocked.Exchange(ref shelves[i], null);
            }
        }
    }

    private Block?[] _crate = new Block?[perCrate], _other = new Block?[perCrate]; // the other is full, or empty
    private int _count, _otherCount;

    public Block Rent()
    {
        if (_count == 0)
            Refill();
        Block block = _crate[--_count]!;
        block.Next = null;
        return block;
    }

    public void Return(Block block)
    {
        if (_count == _crate.Length)
            MakeRoom();
        _crate[_count++] = block;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Refill()
    {
        if (_otherCount == 0)
        {
            for (int i = 0; i < shelves.Length; i++)
            {
                if (Volatile.Read(ref shelves[i]) is null || Interlocked.Exchange(ref shelves[i], null) is not { } full)
                    continue;
                _other = full;
                _otherCount = full.Length;
                Volatile.Write(ref s_usedAt, Environment.TickCount64);
                break;
            }

            if (_otherCount == 0)
            {
                if (size <= NoMemory)
                    Block.AllocateBare(_other, forPieces: size == Several);
                else
                    Block.Allocate(_other, size);
                _otherCount = _other.Length;
            }
        }

        (_crate, _other) = (_other, _crate);
        (_count, _otherCount) = (_otherCount, 0);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void MakeRoom()
    {
        if (_otherCount != 0)
        {
            for (int i = 0; i < shelves.Length; i++)
            {
                if (Volatile.Read(ref shelves[i]) is null && Interlocked.CompareExchange(ref shelves[i], _other, null) is null)
                {
                    Volatile.Write(ref s_usedAt, Environment.TickCount64);
                    break;
                }
            }

            _other = new Block?[perCrate]; // on a shelf, or the collector's
        }

        (_crate, _other) = (_other, _crate);
        (_count, _otherCount) = (0, _count);
    }
}

/// <summary>
/// Free blocks of more than <see cref="Block.Large"/>, for who asks for the memory of a whole answer at once: of 128 KiB to 1 MiB, by powers of two. One by one on shelves that all threads share: what that costs is nothing beside writing so many bytes.
/// Each was a new one, and memory of that size comes back with a full collection alone: 454 of them for 5,000 answers of 300 KB. What is longer still is not kept.
/// </summary>
[SupportedOSPlatform("linux")]
internal static class LargerBlocks
{
    private const int Sizes = 4, Longest = Block.Large << Sizes;
    private const int KeptOfEach = 16 << 20; // bytes: 128 blocks of the shortest, 16 of the longest

    private static readonly Block?[][] s_shelves = [.. Enumerable.Range(1, Sizes).Select(static i => new Block?[KeptOfEach / (Block.Large << i)])];
    private static long s_usedAt; // when one last came to a shelf, or left it

    private static int ShelfOf(int size) => BitOperations.Log2((uint)(size - 1)) - BitOperations.Log2(Block.Large);

    /// <summary>One of <paramref name="size"/> bytes at least.</summary>
    public static Block Rent(int size)
    {
        if (size > Longest)
            return Block.Allocate(size);
        int shelf = ShelfOf(size);
        Block?[] places = s_shelves[shelf];
        for (int i = 0; i < places.Length; i++) // from the first place on, as they come back: the same few are used again, and the others can go
        {
            if (Volatile.Read(ref places[i]) is null || Interlocked.Exchange(ref places[i], null) is not { } block)
                continue;
            Volatile.Write(ref s_usedAt, Environment.TickCount64);
            block.Next = null;
            return block;
        }

        return Block.Allocate((Block.Large * 2) << shelf);
    }

    /// <summary>Any thread: the collector takes what the shelf has no place for.</summary>
    public static void Return(Block block)
    {
        if (block.Capacity > Longest)
            return;
        Block?[] places = s_shelves[ShelfOf(block.Capacity)];
        for (int i = 0; i < places.Length; i++)
        {
            if (Volatile.Read(ref places[i]) is not null || Interlocked.CompareExchange(ref places[i], block, null) is not null)
                continue;
            Volatile.Write(ref s_usedAt, Environment.TickCount64);
            return;
        }
    }

    public static void Trim(long before)
    {
        if (Volatile.Read(ref s_usedAt) > before)
            return;
        foreach (Block?[] places in s_shelves)
        {
            for (int i = 0; i < places.Length; i++)
            {
                if (Volatile.Read(ref places[i]) is not null)
                    Interlocked.Exchange(ref places[i], null);
            }
        }
    }
}
