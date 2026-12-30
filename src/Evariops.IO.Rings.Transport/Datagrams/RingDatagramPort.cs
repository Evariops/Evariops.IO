using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// A socket of an endpoint of UDP, on one ring: one operation receives there for as long as it lives. The kernel shares the clients among the ports of an endpoint, and what
/// comes from one always goes to the same.
/// </summary>
[SupportedOSPlatform("linux")]
public sealed class RingDatagramPort : IRingStream, IRingDeferred
{
    private const int MostKept = 64; // rooms that wait to be written to, once a rush is over

    private static readonly TimeSpan s_afterFailure = TimeSpan.FromMilliseconds(100);

    private readonly RingThread _ring;
    private readonly Socket _socket;
    private readonly int _descriptor;
    private readonly IRingDatagramReceiver _receiver;
    private readonly ConnectionHost _host;
    private readonly TaskCompletionSource _over = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ConcurrentQueue<RingDatagrams> _rooms = new();
    private readonly byte[] _message = GC.AllocateArray<byte>(Unsafe.SizeOf<MsgHdr>(), pinned: true); // the kernel looks at it as long as it receives
    private volatile bool _sendsTogether = true;

    // The ring's thread
    private int _stream;
    private DatagramBuffers? _buffers;
    private readonly List<RingDatagrams> _onRing = []; // those that have a place among its streams
    private int _leaving;                              // of those, the kernel has
    private bool _isReceiving, _isDeferred, _isEnding, _isOver;

    internal RingDatagramPort(RingThread ring, Socket socket, IRingDatagramReceiver receiver, ConnectionHost host)
    {
        (_ring, _socket, _receiver, _host) = (ring, socket, receiver, host);
        _descriptor = (int)socket.Handle;
        Unsafe.As<byte, MsgHdr>(ref _message[0]) = new MsgHdr { msg_namelen = DatagramBuffers.NameLength, msg_controllen = DatagramBuffers.ControlLength };
    }

    /// <summary>What the receiver keeps of this port, for the next time that something comes to it.</summary>
    public object? State { get; set; }

    // ---- Its socket ------------------------------------------------------------------------------------------

    /// <summary>
    /// A socket on the address. The first is bound as if it were alone, so that an address in use is refused; the others join it.
    /// </summary>
    internal static Socket Open(IPEndPoint address, bool joins)
    {
        const int SO_REUSEPORT = 15, IP_MTU_DISCOVER = 10, IPV6_MTU_DISCOVER = 23, IPV6_RECVPKTINFO = 49, IP_RECVTOS = 13, IPV6_RECVTCLASS = 66, UDP_GRO = 104;
        const int Probe = 3;                 // whole or not at all, whatever the kernel thinks of the path: who sends datagrams knows their size
        const int BufferSize = 4 * 1024 * 1024; // the kernel gives no more than it is told to (net.core.rmem_max)
        var socket = new Socket(address.AddressFamily, SocketType.Dgram, ProtocolType.Udp);
        try
        {
            (socket.ReceiveBufferSize, socket.SendBufferSize) = (BufferSize, BufferSize);
            bool isAny = address.Address.Equals(IPAddress.Any) || address.Address.Equals(IPAddress.IPv6Any), isIpV6 = address.AddressFamily == AddressFamily.InterNetworkV6;
            if (isIpV6 && isAny)
                socket.DualMode = true;
            if (joins)
                Set(SOL_SOCKET, SO_REUSEPORT, 1);
            socket.Bind(address);
            if (!joins)
                Set(SOL_SOCKET, SO_REUSEPORT, 1);
            TrySet(IPPROTO_IP, IP_MTU_DISCOVER, Probe);
            if (isIpV6)
                TrySet(IPPROTO_IPV6, IPV6_MTU_DISCOVER, Probe);
            if (isAny) // else, there is one address, and all leaves from there
                Set(isIpV6 ? IPPROTO_IPV6 : IPPROTO_IP, isIpV6 ? IPV6_RECVPKTINFO : IP_PKTINFO, 1);
            TrySet(IPPROTO_IP, IP_RECVTOS, 1); // an address of IPv6 takes IPv4 too, perhaps
            if (isIpV6)
                TrySet(IPPROTO_IPV6, IPV6_RECVTCLASS, 1);
            TrySet(SOL_UDP, UDP_GRO, 1);
            return socket;
        }
        catch
        {
            socket.Dispose();
            throw;
        }

        void Set(int level, int name, int value) => socket.SetRawSocketOption(level, name, BitConverter.GetBytes(value));

        void TrySet(int level, int name, int value)
        {
            try
            {
                Set(level, name, value);
            }
            catch (SocketException)
            {
                // A kernel that does not know it does without
            }
        }
    }

    // ---- What comes (the ring's thread) -------------------------------------------------------------------------

    private sealed class Request(RingDatagramPort port, bool begins) : RingWorkItem
    {
        public override void Execute()
        {
            if (begins)
                port.Start();
            else
                port.End();
        }
    }

    internal void Begin() => _ring.Post(new Request(this, begins: true));

    private void Start()
    {
        _stream = _ring.AddStream(this);
        _buffers = DatagramBuffers.Create(_ring.Uring!, out string? refusal);
        if (refusal is not null)
            _host.CallbackFailed(new IOException($"Nothing can be received from {_socket.LocalEndPoint}: the kernel takes no buffers ({refusal})."));
        if (_ring.StreamsStopped || _buffers is null)
            End();
        else
            Receive();
    }

    private void Receive()
    {
        if (_isReceiving || _isEnding)
            return;
        _isReceiving = _ring.Uring!.ReceiveMessagesAlways(_descriptor, _stream, RawMemory.AddressOfPinned(_message), _buffers!.Group);
        if (!_isReceiving)
            ReceiveLater();
    }

    private void ReceiveLater() => RingAlarm.TrySetHere(s_afterFailure, static s => ((RingDatagramPort)s!).Receive(), this)!.OfTheLibrary = true;

    void IRingStream.Completed(StreamOp op, int result, uint flags)
    {
        if (result >= 0)
        {
            int buffer = (int)(flags >> IORING_CQE_BUFFER_SHIFT);
            Take(buffer, result);
            _buffers!.Lend(buffer);
        }

        if ((flags & IORING_CQE_F_MORE) != 0)
            return;
        _isReceiving = false;
        if (_isEnding)
            EndWhenAllLeft();
        else if (result >= 0 || result is -ENOBUFS or -EINTR or -EAGAIN) // the buffers were all given at once, and are back by now
            Receive();
        else
            Fail(result);
    }

    private void Fail(int result)
    {
        _host.CallbackFailed(new IOException($"Nothing was received from {_socket.LocalEndPoint}: {ErrorMessage(-result)}. Trying again in {s_afterFailure.TotalMilliseconds} ms."));
        ReceiveLater();
    }

    private unsafe void Take(int buffer, int length)
    {
        const uint IsCut = 0x20; // MSG_TRUNC
        nint at = _buffers!.AddressOf(buffer);
        io_uring_recvmsg_out head = *(io_uring_recvmsg_out*)at;
        length -= DatagramBuffers.Head;
        if (length <= 0 || (head.flags & IsCut) != 0 || head.namelen > DatagramBuffers.NameLength)
            return;
        ReadOnlySpan<byte> name = RawMemory.Span(at + sizeof(io_uring_recvmsg_out), (int)head.namelen);
        ReadOnlySpan<byte> control = RawMemory.Span(at + sizeof(io_uring_recvmsg_out) + DatagramBuffers.NameLength, (int)Math.Min(head.controllen, DatagramBuffers.ControlLength));
        int size = length;
        ReadOnlySpan<byte> local = ReadControl(control, ref size, out RingDatagramMark mark);
        if (!_isDeferred)
        {
            _isDeferred = true;
            _ring.Defer(this);
        }

        try
        {
            _receiver.Receive(this, RawMemory.Span(at + DatagramBuffers.Head, length), size, mark, new RingDatagramPath(name, local));
        }
        catch (Exception e)
        {
            _host.CallbackFailed(e); // an exception here would end the process: this is a ring's thread
        }
    }

    /// <summary>What the kernel says beside: the size of each when it has put several together, their mark, and the address of this machine, which is given back.</summary>
    private static ReadOnlySpan<byte> ReadControl(ReadOnlySpan<byte> control, ref int size, out RingDatagramMark mark)
    {
        const byte Marks = 3; // of the byte that has them: what is above says how urgent it is
        mark = RingDatagramMark.None;
        const int UDP_GRO = 104;
        int head = Unsafe.SizeOf<CMsgHdr>();
        ReadOnlySpan<byte> local = default;
        while (control.Length > head)
        {
            CMsgHdr one = MemoryMarshal.Read<CMsgHdr>(control);
            if (one.cmsg_len < (nuint)head || one.cmsg_len > (nuint)control.Length)
                break;
            ReadOnlySpan<byte> data = control[head..(int)one.cmsg_len];
            switch (one.cmsg_level, one.cmsg_type)
            {
                case (SOL_UDP, UDP_GRO):
                    size = MemoryMarshal.Read<int>(data);
                    break;
                case (IPPROTO_IP, IP_TOS) or (IPPROTO_IPV6, IPV6_TCLASS): // in a byte, or in the first of an integer
                    mark = (RingDatagramMark)(data[0] & Marks);
                    break;
                case (IPPROTO_IP, IP_PKTINFO):
                    local = data.Slice(4, 4); // struct in_pktinfo: the interface, then the address that answers leave from
                    break;
                case (IPPROTO_IPV6, IPV6_PKTINFO):
                    local = data[..16];
                    break;
            }

            control = control[Math.Min(control.Length, ((int)one.cmsg_len + 7) & ~7)..];
        }

        return local;
    }

    void IRingDeferred.RunDeferred()
    {
        _isDeferred = false;
        try
        {
            _receiver.EndReceive(this);
        }
        catch (Exception e)
        {
            _host.CallbackFailed(e);
        }
    }

    // ---- What leaves (any thread) ----------------------------------------------------------------------------------

    /// <summary>Whether several datagrams leave by one call, and the kernel or the network card cuts them apart: until one of them is found not to.</summary>
    internal bool SendsTogether
    {
        get => _sendsTogether;
        set => _sendsTogether = value;
    }

    /// <summary>Room to write datagrams to, for <see cref="Send"/>. Any thread.</summary>
    public RingDatagrams Rent() => _rooms.TryDequeue(out RingDatagrams? room) ? room : new RingDatagrams(this);

    internal void Return(RingDatagrams room)
    {
        if (room.Stream >= 0 || _rooms.Count < MostKept) // one that the ring knows is not let go: it would keep its place
            _rooms.Enqueue(room);
    }

    /// <summary>
    /// Sends datagrams that lie one behind the other. Any thread: on the ring they leave with what else it has to say, elsewhere at once. One that does not leave is lost, as
    /// it may be on its way.
    /// </summary>
    /// <param name="datagrams">Their room, of this port. It is not the caller's any more.</param>
    /// <param name="length">All their bytes.</param>
    /// <param name="size">Those of each, but for the last, which may have less. No more than 64 leave together.</param>
    /// <param name="to">Where to, and from where: as it came with those that they answer.</param>
    /// <param name="mark">What each says to routers.</param>
    public void Send(RingDatagrams datagrams, int length, int size, in RingDatagramPath to, RingDatagramMark mark = RingDatagramMark.None)
    {
        ArgumentNullException.ThrowIfNull(datagrams);
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)length, (uint)RingDatagrams.Capacity, nameof(length));
        ArgumentOutOfRangeException.ThrowIfLessThan(size, 1);
        datagrams.Prepare(length, size, to, mark);
        if (datagrams.IsSeveral && !_sendsTogether)
        {
            SendEach(datagrams, to);
            Return(datagrams);
        }
        else if (_ring.IsCurrent)
        {
            datagrams.Path = to;
            SendByRing(datagrams);
        }
        else
        {
            SendNow(datagrams, to);
        }
    }

    private void SendNow(RingDatagrams datagrams, in RingDatagramPath to)
    {
        int error = Call(datagrams.Message);
        if (error == EAGAIN) // its queue is full: the ring waits until it is not
        {
            datagrams.Path = to;
            if (_ring.TryPost(datagrams.Sending))
                return;
        }
        else if (error is EIO or EINVAL or EMSGSIZE && datagrams.IsSeveral)
        {
            _sendsTogether = false;
            SendEach(datagrams, to);
        }

        Return(datagrams);
    }

    /// <summary>One system call. Gives what went wrong, or 0.</summary>
    private int Call(nint message)
    {
        bool isHeld = false;
        try
        {
            _socket.SafeHandle.DangerousAddRef(ref isHeld); // another thread may close it meanwhile, and its number be another's
            return sendmsg(_descriptor, message, MSG_DONTWAIT | MSG_NOSIGNAL) >= 0 ? 0 : Marshal.GetLastPInvokeError();
        }
        catch (ObjectDisposedException)
        {
            return ENOTCONN;
        }
        finally
        {
            if (isHeld)
                _socket.SafeHandle.DangerousRelease();
        }
    }

    private void SendEach(RingDatagrams datagrams, in RingDatagramPath to)
    {
        for (int at = 0; !datagrams.IsLast(at);)
        {
            at = datagrams.PrepareOne(at, to);
            Call(datagrams.Message);
        }
    }

    /// <summary>Ring thread.</summary>
    internal void SendByRing(RingDatagrams datagrams)
    {
        if (_isEnding)
        {
            SendNowOrNever(datagrams);
            return;
        }

        if (datagrams.Stream < 0)
        {
            datagrams.Stream = _ring.AddStream(datagrams);
            _onRing.Add(datagrams);
        }

        if (_ring.Uring!.SendDatagrams(_descriptor, datagrams.Stream, datagrams.Message))
            _leaving++;
        else
            Return(datagrams);
    }

    private void SendNowOrNever(RingDatagrams datagrams)
    {
        Call(datagrams.Message);
        Return(datagrams);
    }

    /// <summary>Ring thread: the kernel has done with it.</summary>
    internal void Sent(RingDatagrams datagrams, int result)
    {
        _leaving--;
        if (result is -EIO or -EINVAL or -EMSGSIZE && datagrams.IsSeveral)
        {
            _sendsTogether = false;
            SendEach(datagrams, datagrams.Path);
        }

        Return(datagrams);
        if (_isEnding)
            EndWhenAllLeft();
    }

    // ---- The end ------------------------------------------------------------------------------------------------------

    /// <summary>Any thread. Over once the address is free, for this one.</summary>
    internal Task EndAsync()
    {
        if (!_ring.TryPost(new Request(this, begins: false)))
        {
            _socket.Dispose(); // the ring stopped, and told this one, if it had begun
            _over.TrySetResult();
        }

        return _over.Task;
    }

    void IRingStream.RingStopping()
    {
        End();
        if (_isOver)
            return;
        foreach (RingDatagrams one in _onRing) // the ring waits for nobody's room
            _ring.Uring!.Cancel(one.Stream, StreamOp.Send);
    }

    private void End()
    {
        if (_isEnding)
            return;
        _isEnding = true;
        if (_isReceiving)
            _ring.Uring!.Cancel(_stream, StreamOp.Receive);
        EndWhenAllLeft();
    }

    private void EndWhenAllLeft()
    {
        if (_isReceiving || _leaving > 0 || _isOver)
            return;
        _isOver = true;
        foreach (RingDatagrams one in _onRing)
            _ring.RemoveStream(one.Stream);
        _ring.RemoveStream(_stream);
        _buffers?.Free();
        _socket.Dispose();
        _over.TrySetResult();
    }
}
