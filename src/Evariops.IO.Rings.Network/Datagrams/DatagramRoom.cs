using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Network;

/// <summary>What the kernel is told of datagrams that leave: where their bytes are, where they go and from where, and the size of each. Written in memory that stays where it is for as long as the kernel looks at it.</summary>
[SupportedOSPlatform("linux")]
internal static unsafe class DatagramHead
{
    // struct msghdr, struct iovec, the client's address, and what else there is to say, which is aligned as the kernel wants it
    private const int VectorAt = 56, NameAt = VectorAt + 16, ControlAt = NameAt + 32, ControlLength = 96;

    public const int Length = ControlAt + ControlLength;

    /// <summary>The bytes that leave at once at most.</summary>
    public const int Most = 65_536;

    private const int MostTogether = 128; // UDP_MAX_SEGMENTS

    /// <summary>Whether the kernel takes that many datagrams at once.</summary>
    public static bool TakesTogether(int length, int size) => length <= (long)size * MostTogether;

    public static int Count(int length, int size) => length <= size ? 1 : (int)(((long)length + size - 1) / size);

    /// <summary>Writes a <see cref="MsgHdr"/> at <paramref name="head"/>, and behind it what it refers to. Several datagrams of <paramref name="size"/> bytes, if there are more of them, are for the kernel to cut apart.</summary>
    public static void Write(nint head, nint bytes, int length, int size, in RingDatagramPath to, RingDatagramMark mark)
    {
        to.Remote.CopyTo(RawMemory.Span(head + NameAt, ControlAt - NameAt));
        Span<byte> all = RawMemory.Span(head + ControlAt, ControlLength);
        int control = WriteMark(all, WriteLocal(all, to.LocalBytes), to, mark);
        if (length > size)
        {
            ushort each = (ushort)size;
            control = WriteControl(all, control, SOL_UDP, UDP_SEGMENT, MemoryMarshal.AsBytes(new ReadOnlySpan<ushort>(in each)));
        }

        *(IoVec*)(head + VectorAt) = new IoVec { iov_base = bytes, iov_len = (nuint)length };
        *(MsgHdr*)head = new MsgHdr
        {
            msg_name = head + NameAt,
            msg_namelen = (uint)to.Remote.Length,
            msg_iov = head + VectorAt,
            msg_iovlen = 1,
            msg_control = control == 0 ? 0 : head + ControlAt,
            msg_controllen = (nuint)control,
        };
    }

    /// <summary>The bytes that <see cref="Write"/> told of.</summary>
    public static int BytesOf(nint head) => (int)((IoVec*)(head + VectorAt))->iov_len;

    /// <summary>struct in_pktinfo, or struct in6_pktinfo: the address that the client sent to is that which it is answered from.</summary>
    private static int WriteLocal(Span<byte> all, ReadOnlySpan<byte> address)
    {
        if (address.IsEmpty)
            return 0;
        Span<byte> info = stackalloc byte[20];
        info.Clear();
        if (address.Length > 4)
        {
            address.CopyTo(info);
            return WriteControl(all, 0, IPPROTO_IPV6, IPV6_PKTINFO, info);
        }

        address.CopyTo(info[4..]); // behind the interface, that the route tells
        return WriteControl(all, 0, IPPROTO_IP, IP_PKTINFO, info[..12]);
    }

    /// <summary>What routers read, which IPv4 and IPv6 have each a place for. An address of IPv4 that is written as one of IPv6 is of IPv4.</summary>
    private static int WriteMark(Span<byte> all, int at, in RingDatagramPath to, RingDatagramMark mark)
    {
        if (mark == RingDatagramMark.None)
            return at;
        Span<byte> bytes = stackalloc byte[sizeof(int)];
        MemoryMarshal.Write(bytes, (int)mark);
        return to.IsIpV4 ? WriteControl(all, at, IPPROTO_IP, IP_TOS, bytes) : WriteControl(all, at, IPPROTO_IPV6, IPV6_TCLASS, bytes);
    }

    private static int WriteControl(Span<byte> all, int at, int level, int type, ReadOnlySpan<byte> data)
    {
        int head = Unsafe.SizeOf<CMsgHdr>();
        Span<byte> to = all[at..];
        MemoryMarshal.Write(to, new CMsgHdr { cmsg_len = (nuint)(head + data.Length), cmsg_level = level, cmsg_type = type });
        data.CopyTo(to[head..]);
        return at + head + ((data.Length + 7) & ~7);
    }
}

/// <summary>
/// Datagrams of a port that are to leave from the memory that the application gave for them, and what the kernel is told of them. The application never holds one: held by it, a room that
/// was disposed after it was sent went to two clients at once, and one of them got the other's bytes.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class DatagramRoom : IRingStream
{
    private readonly RingDatagramPort _port;
    private readonly byte[] _head; // the kernel reads it where it is
    private readonly SendItem _send;
    private IMemoryOwner<byte>? _owner;
    private MemoryHandle _pinned;

    public DatagramRoom(RingDatagramPort port)
    {
        _port = port;
        _head = GC.AllocateUninitializedArray<byte>(DatagramHead.Length, pinned: true);
        _send = new SendItem(this);
    }

    /// <summary>They are in <paramref name="memory"/>, which is this one's from here on (<see cref="Release"/>).</summary>
    public unsafe void Take(IMemoryOwner<byte> memory, MemoryHandle pinned, int length, int size, RingDatagramMark mark) =>
        (_owner, _pinned, Bytes, Length, Size, Mark, Sent) = (memory, pinned, (nint)pinned.Pointer, length, size, mark, 0);

    /// <summary>Once nobody reads that memory any more: it goes back to whoever gave it.</summary>
    public void Release()
    {
        IMemoryOwner<byte> owner = _owner!;
        _owner = null; // first: what follows is the application's, and may throw
        _pinned.Dispose();
        _pinned = default;
        owner.Dispose();
    }

    /// <summary>The first of their bytes.</summary>
    public nint Bytes { get; private set; }

    public int Length { get; private set; }

    /// <summary>The bytes of each, but for the last.</summary>
    public int Size { get; private set; }

    public RingDatagramMark Mark { get; private set; }

    /// <summary>The bytes that left, or were lost.</summary>
    public int Sent { get; set; }

    /// <summary>The datagrams that did not leave yet.</summary>
    public int Count => DatagramHead.Count(Length - Sent, Size);

    /// <summary>Its place among the streams of the ring, once it was sent from there.</summary>
    public int Stream { get; set; } = -1;

    /// <summary>Its place among those of its port that have one there.</summary>
    public int Place { get; set; }

    /// <summary>Where it goes, for as long as the ring has it.</summary>
    public RingDatagramPath Path { get; set; }

    /// <summary>The address of its <see cref="MsgHdr"/>.</summary>
    public nint Message => RawMemory.AddressOfPinned(_head);

    /// <summary>Its sending, for the ring to see to.</summary>
    public RingWorkItem Sending => _send;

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
/// The rooms of a port that wait for the next datagrams: those of its ring, and those of the other threads. As many are kept as leave at once: with a fixed number, a port with more than that on their way would make one
/// anew for each.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RoomStock(RingThread ring)
{
    private readonly System.Collections.Concurrent.ConcurrentQueue<DatagramRoom> _kept = new();
    private readonly Stack<DatagramRoom> _ofRing = new(); // no other thread looks there: a room taken from a queue and put back costs as much as to copy a datagram
    private int _leaving, _mostLeaving; // the ring's thread: of those that it sends, the kernel has; the most at once, since the last look

    /// <summary>Any thread.</summary>
    public DatagramRoom Rent(RingDatagramPort port)
    {
        if (ring.IsCurrent && _ofRing.TryPop(out DatagramRoom? own))
            return own;
        return _kept.TryDequeue(out DatagramRoom? room) ? room : new DatagramRoom(port);
    }

    /// <summary>Any thread.</summary>
    public void Return(DatagramRoom room)
    {
        if (ring.IsCurrent)
            _ofRing.Push(room);
        else
            _kept.Enqueue(room);
    }

    /// <summary>Any thread: about, while the ring is at work.</summary>
    public int Kept => _kept.Count + _ofRing.Count;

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
        if (Kept + _leaving > _mostLeaving && (_ofRing.TryPop(out DatagramRoom? room) || _kept.TryDequeue(out room)))
            return room;
        _mostLeaving = _leaving;
        return null;
    }
}
