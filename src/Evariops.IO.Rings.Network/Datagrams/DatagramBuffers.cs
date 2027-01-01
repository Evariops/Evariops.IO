using System.Buffers;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// The buffers that a port of UDP receives into. Each takes one datagram, or as many as the kernel puts together: it has room for the largest, and the pages that nothing is
/// written to cost nothing. They are read as soon as they come, and go back at once: a few are enough. One that is not read at once is kept by whoever is to read it, and another takes its place
/// (<see cref="TryKeep"/>): the kernel always has all of them.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed unsafe class DatagramBuffers
{
    /// <summary>What the kernel puts before the bytes: how much there is of each, the client's address, and what else it has to say.</summary>
    public const int NameLength = 32, ControlLength = 128, Head = 16 + NameLength + ControlLength;

    private const int Entries = 32, Size = Head + 65_536; // a power of 2; and no datagram is larger, nor are those that come together

    /// <summary>Those that are kept at the most: 16 MB. A receiver that is so late loses what follows, as the kernel would have it.</summary>
    public const int MostKept = 256;

    /// <summary>The memory of a buffer.</summary>
    private sealed class Block
    {
        public readonly byte[] Bytes = GC.AllocateUninitializedArray<byte>(Size, pinned: true);
        public Block? Next; // among those that wait
    }

    private readonly UringEngine _uring;
    private readonly io_uring_buf* _entries;
    private readonly Block[] _blocks = new Block[Entries]; // that the kernel has, or what it wrote there is being read
    private Block? _spare;  // the ring's thread: those that serve again
    private int _spares, _kept, _mostKept; // the most at once, since the last look
    private Block? _back;   // any thread: those that were kept, and are read
    private ushort _tail;

    private DatagramBuffers(UringEngine uring, ushort group, nint entries)
    {
        (_uring, Group) = (uring, group);
        _entries = (io_uring_buf*)entries;
        for (int i = 0; i < Entries; i++)
        {
            _blocks[i] = new Block();
            Lend(i);
        }
    }

    public ushort Group { get; }

    /// <summary>Ring thread: null when the kernel refuses, and why.</summary>
    public static DatagramBuffers? Create(UringEngine uring, out string? refusal)
    {
        refusal = null;
        nuint page = (nuint)Environment.SystemPageSize;
        nint entries = RawMemory.AlignedAlloc(page, page);
        RawMemory.Clear(entries, page);
        ushort group = uring.NextGroup();
        if (uring.RegisterReceiveBuffers(entries, Entries, incremental: false, group))
            return new DatagramBuffers(uring, group, entries);
        refusal = Linux.ErrorMessage(Marshal.GetLastPInvokeError());
        RawMemory.AlignedFree(entries);
        return null;
    }

    public nint AddressOf(int buffer) => RawMemory.AddressOfPinned(_blocks[buffer].Bytes);

    /// <summary>Ring thread: the kernel may write there again.</summary>
    public void Lend(int buffer)
    {
        io_uring_buf* entry = &_entries[_tail & (Entries - 1)];
        entry->addr = (ulong)AddressOf(buffer); // field by field: the tail lives in the first entry
        entry->len = Size;
        entry->bid = (ushort)buffer;
        Volatile.Write(ref _entries->tail, ++_tail);
    }

    /// <summary>Ring thread: so many bytes of what came into that buffer stay where they are, whoever reads them and whenever, until he gives them back. Null: too many are kept already.</summary>
    public IMemoryOwner<byte>? TryKeep(int buffer, int length)
    {
        TakeBack();
        if (_kept == MostKept)
            return null;
        Block block = _blocks[buffer], other = _spare ?? new Block();
        if (_spare is not null)
            (_spare, other.Next, _spares) = (other.Next, null, _spares - 1);
        _blocks[buffer] = other;
        if (++_kept > _mostKept)
            _mostKept = _kept;
        return new Kept(this, block, length);
    }

    private void TakeBack()
    {
        if (Volatile.Read(ref _back) is null)
            return;
        for (Block? block = Interlocked.Exchange(ref _back, null); block is not null;)
        {
            Block? next = block.Next;
            (block.Next, _spare, _spares, _kept) = (_spare, block, _spares + 1, _kept - 1);
            block = next;
        }
    }

    /// <summary>Any thread: about, whether there is memory to let go of.</summary>
    public bool HasSpare => Volatile.Read(ref _spare) is not null || Volatile.Read(ref _back) is not null;

    /// <summary>
    /// Ring thread, now and then: as many stay as were kept at once since the last look, and the others go to the collector. With a fixed number of them, a receiver that kept more made the rest anew each time, and each
    /// 64 KB of that kind brings a full collection nearer: a hundred a second, for 40,000 datagrams.
    /// </summary>
    public void LetGo()
    {
        TakeBack();
        for (; _spare is { } block && _spares + _kept > _mostKept; _spares--)
            (_spare, block.Next) = (block.Next, null);
        _mostKept = _kept;
    }

    /// <summary>What was kept, for whoever has it. The object is of this one time: who gives it back twice does not give back what somebody else has by then.</summary>
    private sealed class Kept(DatagramBuffers from, Block block, int length) : IMemoryOwner<byte>
    {
        private Block? _block = block;

        public Memory<byte> Memory => MemoryMarshal.CreateFromPinnedArray((_block ?? throw new ObjectDisposedException(nameof(Memory), "These datagrams were given back.")).Bytes, Head, length);

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _block, null) is not { } block)
                return;
            Block? last = Volatile.Read(ref from._back);
            while (true)
            {
                block.Next = last;
                Block? now = Interlocked.CompareExchange(ref from._back, block, last); // the ring takes all of them at once: none is there twice
                if (now == last)
                    return;
                last = now;
            }
        }
    }

    /// <summary>Ring thread, once the kernel receives no more.</summary>
    public void Free()
    {
        _uring.UnregisterReceiveBuffers(Group);
        RawMemory.AlignedFree((nint)_entries);
    }
}
