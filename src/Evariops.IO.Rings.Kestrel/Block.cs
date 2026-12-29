using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Kestrel;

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
    private readonly SafeFileHandle? _file; // a piece of a file, sent from the system's cache (OfFile)...
    private readonly long _position;        // ... from there on
    public readonly LentMemory? Lent;       // memory of the application, sent from where it is (OfMemory)
    private int _holders;         // the last to be done with it gives it back; 0: it is free
    public readonly nint Address;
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

    private Block(SafeFileHandle file, long position, int length)
    {
        _array = [];
        _file = file;
        _position = position;
        Capacity = length;
        _holders = 1;
    }

    private Block(LentMemory lent, nint address, int length)
    {
        _array = [];
        Lent = lent;
        Address = address;
        Capacity = length;
        _holders = 1;
    }

    /// <summary>
    /// A piece of a file, that takes the place of the memory it would be read into: written by whoever asked for that memory,
    /// who never looks at it (<see cref="FileMemory"/>), and sent by the kernel from its cache. The file stays open until then.
    /// </summary>
    public static Block OfFile(SafeFileHandle file, long position, int length)
    {
        var block = new Block(file, position, length); // first: without memory for it, the file would stay open for good
        bool held = false;
        file.DangerousAddRef(ref held);
        return block;
    }

    /// <summary>
    /// Memory of the application, pinned until <paramref name="lent"/> is given back, that takes the place of what it would be
    /// copied into, in the same way.
    /// </summary>
    public static Block OfMemory(LentMemory lent, nint address, int length) => new(lent, address, length);

    public bool IsFile => _file is not null;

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
        Block block = size <= Small ? FreeBlocks.OfThread.Small.Rent()
            : size <= Medium ? FreeBlocks.OfThread.Medium.Rent()
            : size <= Large ? FreeBlocks.OfThread.Large.Rent()
            : new Block(GC.AllocateUninitializedArray<byte>(size, pinned: true), 0, size); // asked for in one piece: not kept
        Volatile.Write(ref block._holders, 1);
        return block;
    }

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
        if (_file is not null)
        {
            _file.DangerousRelease();
            return;
        }

        if (Lent is not null)
        {
            Lent.GiveBack();
            return;
        }

        Written = Start = End = 0;
        Last = null;
        if (Capacity == Small)
            FreeBlocks.OfThread.Small.Return(this);
        else if (Capacity == Medium)
            FreeBlocks.OfThread.Medium.Return(this);
        else if (Capacity == Large)
            FreeBlocks.OfThread.Large.Return(this);
    }

    Memory<byte> IMemoryOwner<byte>.Memory => MemoryMarshal.CreateFromPinnedArray(_array, _offset, Capacity);

    /// <summary>Whoever rented it from <see cref="RecordMemory"/> is done with it. Once: the second time, it may be another's.</summary>
    void IDisposable.Dispose() => Interlocked.Exchange(ref RentedFrom, null)?.Return(this);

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
/// The blocks that wait to be used again. Each thread has some of its own, last used first: their bytes are still in its
/// processor's cache. One that returns more than it rents (it sends what others write) passes them on by the crate, with one
/// atomic operation for the lot, to those that rent more than they return. Beyond what the common shelves hold, the
/// collector takes them: a burst leaves nothing behind but those.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class FreeBlocks(int size, int perCrate, Block?[]?[] shelves)
{
    public sealed class Kept
    {
        public readonly FreeBlocks Small = new(Block.Small, 16, s_small), Medium = new(Block.Medium, 8, s_medium), Large = new(Block.Large, 4, s_large);
    }

    private static readonly Block?[]?[] s_small = new Block?[]?[64], s_medium = new Block?[]?[32], s_large = new Block?[]?[32];

    [ThreadStatic]
    private static Kept? t_kept;

    public static Kept OfThread => t_kept ??= new Kept();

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
                break;
            }

            if (_otherCount == 0)
            {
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
                    break;
            }

            _other = new Block?[perCrate]; // on a shelf, or the collector's
        }

        (_crate, _other) = (_other, _crate);
        (_count, _otherCount) = (0, _count);
    }
}
