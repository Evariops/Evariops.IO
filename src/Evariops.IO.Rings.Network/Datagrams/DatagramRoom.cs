using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// Datagrams that are to leave, of a port: what the kernel is told, and their bytes, or where these are if the application gave its memory for them. The application never holds one: held by it, a room that
/// was disposed after it was sent went to two clients at once, and one of them got the other's bytes.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class DatagramRoom : IRingStream
{
    // struct msghdr, struct iovec, the client's address, and what else the kernel is told: from which address, and of which size each is
    private const int VectorAt = 56, NameAt = VectorAt + 16, ControlAt = NameAt + 32, ControlLength = 96, Head = 256;

    public const int Capacity = 65_536;

    private readonly RingDatagramPort _port;
    private readonly byte[] _memory; // the kernel reads all of it where it is
    private readonly SendItem _send;
    private nint _bytes;             // the first of the datagrams: behind the head, or in the memory of the application
    private IMemoryOwner<byte>? _owner;
    private MemoryHandle _pinned;
    private int _length, _size;
    private RingDatagramMark _mark;

    public DatagramRoom(RingDatagramPort port, RoomStock stock)
    {
        _port = port;
        Stock = stock;
        _memory = GC.AllocateUninitializedArray<byte>(stock.HasBytes ? Head + Capacity : Head, pinned: true);
        _bytes = Message + Head;
        _send = new SendItem(this);
    }

    /// <summary>Where it goes back to.</summary>
    public RoomStock Stock { get; }

    /// <summary>Where the bytes go: 64 KiB. Those of the last client are there still.</summary>
    public Span<byte> Bytes => _memory.AsSpan(Head);

    /// <summary>The datagrams are in <paramref name="memory"/>, which is this one's from here on (<see cref="Release"/>).</summary>
    public unsafe void Take(IMemoryOwner<byte> memory, MemoryHandle pinned) => (_owner, _pinned, _bytes) = (memory, pinned, (nint)pinned.Pointer);

    /// <summary>Once nobody reads that memory any more: it goes back to whoever lent it. Nothing for a room that has bytes of its own.</summary>
    public void Release()
    {
        if (_owner is not { } owner)
            return;
        _owner = null; // first: what follows is the application's, and may throw
        _pinned.Dispose();
        _pinned = default;
        owner.Dispose();
    }

    /// <summary>Its place among the streams of the ring, once it was sent from there.</summary>
    public int Stream { get; set; } = -1;

    /// <summary>Its place among those of its port that have one there.</summary>
    public int Place { get; set; }

    /// <summary>Where it goes, for as long as the ring has it.</summary>
    public RingDatagramPath Path { get; set; }

    /// <summary>The address of its <see cref="MsgHdr"/>.</summary>
    public nint Message => RawMemory.AddressOfPinned(_memory);

    /// <summary>The datagrams that it has.</summary>
    public int Count => _length <= _size ? 1 : (int)(((long)_length + _size - 1) / _size);

    /// <summary>More than one, that the kernel cuts apart: it takes that many at most.</summary>
    public bool IsSeveral => _length > _size;

    /// <summary>Whether the kernel takes that many at once.</summary>
    public bool IsFew => _length <= (long)_size * MostTogether;

    private const int MostTogether = 128; // UDP_MAX_SEGMENTS

    /// <summary>Its sending, for the ring to see to.</summary>
    public RingWorkItem Sending => _send;

    /// <summary>Says to the kernel what leaves, where to, and from where.</summary>
    public void Prepare(int length, int size, in RingDatagramPath to, RingDatagramMark mark)
    {
        (_length, _size, _mark) = (length, size, mark);
        to.Remote.CopyTo(_memory.AsSpan(NameAt));
        int control = WriteMark(WriteLocal(to.LocalBytes), to);
        if (length > size)
            control = WriteControl(control, SOL_UDP, UDP_SEGMENT, BitConverter.GetBytes((ushort)size));
        Describe(0, length, to.Remote.Length, control);
    }

    /// <summary>The next datagram alone, from a place on, for a card or a kernel that does not cut them. Gives where the one behind it is.</summary>
    public int PrepareOne(int at, in RingDatagramPath to)
    {
        int length = Math.Min(_size, _length - at);
        Describe(at, length, to.Remote.Length, WriteMark(WriteLocal(to.LocalBytes), to));
        return at + length;
    }

    public bool IsLast(int at) => at >= _length;

    private void Describe(int at, int length, int nameLength, int controlLength)
    {
        nint start = Message;
        Unsafe.As<byte, IoVec>(ref _memory[VectorAt]) = new IoVec { iov_base = _bytes + at, iov_len = (nuint)length };
        Unsafe.As<byte, MsgHdr>(ref _memory[0]) = new MsgHdr
        {
            msg_name = start + NameAt,
            msg_namelen = (uint)nameLength,
            msg_iov = start + VectorAt,
            msg_iovlen = 1,
            msg_control = controlLength == 0 ? 0 : start + ControlAt,
            msg_controllen = (nuint)controlLength,
        };
    }

    /// <summary>struct in_pktinfo, or struct in6_pktinfo: the address that the client sent to is that which it is answered from.</summary>
    private int WriteLocal(ReadOnlySpan<byte> address)
    {
        if (address.IsEmpty)
            return 0;
        Span<byte> info = stackalloc byte[20];
        info.Clear();
        if (address.Length > 4)
        {
            address.CopyTo(info);
            return WriteControl(0, IPPROTO_IPV6, IPV6_PKTINFO, info);
        }

        address.CopyTo(info[4..]); // behind the interface, that the route tells
        return WriteControl(0, IPPROTO_IP, IP_PKTINFO, info[..12]);
    }

    /// <summary>What routers read, which IPv4 and IPv6 have each a place for. An address of IPv4 that is written as one of IPv6 is of IPv4.</summary>
    private int WriteMark(int at, in RingDatagramPath to)
    {
        if (_mark == RingDatagramMark.None)
            return at;
        Span<byte> mark = stackalloc byte[sizeof(int)];
        MemoryMarshal.Write(mark, (int)_mark);
        return to.IsIpV4 ? WriteControl(at, IPPROTO_IP, IP_TOS, mark) : WriteControl(at, IPPROTO_IPV6, IPV6_TCLASS, mark);
    }

    private int WriteControl(int at, int level, int type, ReadOnlySpan<byte> data)
    {
        int head = Unsafe.SizeOf<CMsgHdr>();
        Span<byte> to = _memory.AsSpan(ControlAt + at, ControlLength - at);
        MemoryMarshal.Write(to, new CMsgHdr { cmsg_len = (nuint)(head + data.Length), cmsg_level = level, cmsg_type = type });
        data.CopyTo(to[head..]);
        return at + head + ((data.Length + 7) & ~7);
    }

    /// <summary>It leaves by the ring: another thread found no room in the socket.</summary>
    private sealed class SendItem(DatagramRoom room) : RingWorkItem
    {
        public override void Execute() => room._port.SendByRing(room);

        internal override void Refuse() => room._port.Return(room);
    }

    void IRingStream.Completed(StreamOp op, int result, uint flags) => _port.Sent(this, result);

    void IRingStream.RingStopping()
    {
        // Its port sees to it
    }
}

/// <summary>
/// The rooms of a port that wait for the next datagrams: those that have bytes, and those for memory of the application, which have none. As many are kept as leave at once. A fixed number (64) had a port with
/// more than that on their way make 64 KiB anew for each datagram.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RoomStock(bool hasBytes)
{
    private readonly System.Collections.Concurrent.ConcurrentQueue<DatagramRoom> _kept = new();
    private int _leaving, _mostLeaving; // the ring's thread: of those that it sends, the kernel has; the most at once, since the last look

    public bool HasBytes => hasBytes;

    /// <summary>Any thread.</summary>
    public DatagramRoom Rent(RingDatagramPort port) => _kept.TryDequeue(out DatagramRoom? room) ? room : new DatagramRoom(port, this);

    /// <summary>Any thread.</summary>
    public void Return(DatagramRoom room) => _kept.Enqueue(room);

    public int Kept => _kept.Count;

    /// <summary>Ring thread.</summary>
    public int Leaving => _leaving;

    /// <summary>Ring thread: the kernel has one more.</summary>
    public void Leaves()
    {
        if (++_leaving > _mostLeaving)
            _mostLeaving = _leaving;
    }

    /// <summary>Ring thread: it has done with one.</summary>
    public void Left() => _leaving--;

    /// <summary>Ring thread: one that nobody needed since the last look, or null once all of them are out, and a new look begins. A thread that sends by itself makes its one again.</summary>
    public DatagramRoom? LetGo()
    {
        if (_kept.Count + _leaving > _mostLeaving && _kept.TryDequeue(out DatagramRoom? room))
            return room;
        _mostLeaving = _leaving;
        return null;
    }
}
