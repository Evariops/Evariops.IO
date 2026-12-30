using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// Room for datagrams that are to leave, of a port (<see cref="RingDatagramPort.Rent"/>). It is written to once, given to <see cref="RingDatagramPort.Send"/>, and is another's
/// from there on.
/// </summary>
[SupportedOSPlatform("linux")]
public sealed class RingDatagrams : IMemoryOwner<byte>, IRingStream
{
    // struct msghdr, struct iovec, the client's address, and what else the kernel is told: from which address, and of which size each is
    private const int VectorAt = 56, NameAt = VectorAt + 16, ControlAt = NameAt + 32, ControlLength = 96, Head = 256;

    internal const int Capacity = 65_536;

    private readonly RingDatagramPort _port;
    private readonly byte[] _memory = GC.AllocateUninitializedArray<byte>(Head + Capacity, pinned: true); // the kernel reads all of it where it is
    private readonly SendItem _send;
    private int _length, _size;
    private RingDatagramMark _mark;

    internal RingDatagrams(RingDatagramPort port)
    {
        _port = port;
        _send = new SendItem(this);
    }

    /// <summary>The room: 64 KiB.</summary>
    public Memory<byte> Memory => _memory.AsMemory(Head);

    /// <summary>Its place among the streams of the ring, once it was sent from there.</summary>
    internal int Stream { get; set; } = -1;

    /// <summary>Where it goes, for as long as the ring has it.</summary>
    internal RingDatagramPath Path { get; set; }

    /// <summary>The address of its <see cref="MsgHdr"/>.</summary>
    internal nint Message => RawMemory.AddressOfPinned(_memory);

    internal bool IsSeveral => _length > _size;

    /// <summary>Its sending, for the ring to see to.</summary>
    internal RingWorkItem Sending => _send;

    /// <summary>Says to the kernel what leaves, where to, and from where.</summary>
    internal void Prepare(int length, int size, in RingDatagramPath to, RingDatagramMark mark)
    {
        (_length, _size, _mark) = (length, size, mark);
        to.Remote.CopyTo(_memory.AsSpan(NameAt));
        int control = WriteMark(WriteLocal(to.LocalBytes), to);
        if (length > size)
            control = WriteControl(control, SOL_UDP, UDP_SEGMENT, BitConverter.GetBytes((ushort)size));
        Describe(0, length, to.Remote.Length, control);
    }

    /// <summary>The next datagram alone, from a place on, for a card or a kernel that does not cut them. Gives where the one behind it is.</summary>
    internal int PrepareOne(int at, in RingDatagramPath to)
    {
        int length = Math.Min(_size, _length - at);
        Describe(at, length, to.Remote.Length, WriteMark(WriteLocal(to.LocalBytes), to));
        return at + length;
    }

    internal bool IsLast(int at) => at >= _length;

    private void Describe(int at, int length, int nameLength, int controlLength)
    {
        nint start = Message;
        Unsafe.As<byte, IoVec>(ref _memory[VectorAt]) = new IoVec { iov_base = start + Head + at, iov_len = (nuint)length };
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
    private sealed class SendItem(RingDatagrams datagrams) : RingWorkItem
    {
        public override void Execute() => datagrams._port.SendByRing(datagrams);

        internal override void Refuse() => datagrams._port.Return(datagrams);
    }

    void IRingStream.Completed(StreamOp op, int result, uint flags) => _port.Sent(this, result);

    void IRingStream.RingStopping()
    {
        // Its port sees to it
    }

    /// <summary>Gives the room back, if nothing is to be sent after all. Not once it was sent: it may be another's by then.</summary>
    public void Dispose() => _port.Return(this);
}
