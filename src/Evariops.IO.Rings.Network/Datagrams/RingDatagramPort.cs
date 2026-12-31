using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// A socket of an endpoint of UDP, on one ring: one operation receives there for as long as it lives. The kernel shares the clients among the ports of an endpoint, and what
/// comes from one always goes to the same.
/// </summary>
[SupportedOSPlatform("linux")]
public sealed class RingDatagramPort : IRingStream, IRingDeferred, IWatched
{
    private static readonly TimeSpan s_afterFailure = TimeSpan.FromMilliseconds(100);

    private readonly RingThread _ring;
    private readonly Socket _socket;
    private readonly int _descriptor;
    private readonly IRingDatagramReceiver _receiver;
    private readonly ConnectionHost _host;
    private readonly TaskCompletionSource _over = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ConcurrentQueue<DatagramRoom> _rooms = new();
    private readonly byte[] _message = GC.AllocateArray<byte>(Unsafe.SizeOf<MsgHdr>(), pinned: true); // the kernel looks at it as long as it receives
    private volatile bool _sendsTogether = true;

    // The ring's thread
    private int _stream;
    private DatagramBuffers? _buffers;
    private readonly List<DatagramRoom> _onRing = []; // the rooms that have a place among its streams: for as long as they are kept, and not at each datagram (200 instructions)
    private int _leaving, _mostLeaving;               // of those, the kernel has; the most at once, since the last look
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
        _ring.Pool.AddWatched(this);
        if (_ring.StreamsStopped)
            End();
        else
            Receive();
    }

    private void Receive()
    {
        if (_isReceiving || _isEnding)
            return;
        string? refusal = null;
        _buffers ??= DatagramBuffers.Create(_ring.Uring!, out refusal);
        if (_buffers is null) // for want of memory: a port that gave up there was silent for good
        {
            Fail($"the kernel takes no buffers ({refusal})");
            return;
        }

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
            Fail(ErrorMessage(-result));
    }

    private void Fail(string reason)
    {
        _host.CallbackFailed(new IOException($"Nothing was received from {_socket.LocalEndPoint}: {reason}. Trying again in {s_afterFailure.TotalMilliseconds} ms."));
        ReceiveLater();
    }

    private unsafe void Take(int buffer, int length)
    {
        const uint IsCut = 0x20; // MSG_TRUNC
        nint at = _buffers!.AddressOf(buffer);
        io_uring_recvmsg_out head = *(io_uring_recvmsg_out*)at;
        length -= DatagramBuffers.Head;
        if (length <= 0 || (head.flags & IsCut) != 0 || head.namelen > DatagramBuffers.NameLength)
        {
            if ((head.flags & IsCut) != 0)
                Interlocked.Increment(ref _ring.DatagramsNotTaken);
            return;
        }

        ReadOnlySpan<byte> name = RawMemory.Span(at + sizeof(io_uring_recvmsg_out), (int)head.namelen);
        ReadOnlySpan<byte> control = RawMemory.Span(at + sizeof(io_uring_recvmsg_out) + DatagramBuffers.NameLength, (int)Math.Min(head.controllen, DatagramBuffers.ControlLength));
        int size = length;
        ReadOnlySpan<byte> local = ReadControl(control, ref size, out RingDatagramMark mark);
        _ring.DatagramsReceived += length <= size || size <= 0 ? 1 : (length + size - 1) / size;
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

    private DatagramRoom Rent() => _rooms.TryDequeue(out DatagramRoom? room) ? room : new DatagramRoom(this);

    internal void Return(DatagramRoom room) => _rooms.Enqueue(room);

    // ---- The rooms that nobody needs any more ----
    // As many are kept as leave at once. A fixed number (64) had a port with more than that on their way make 64 KiB anew for each datagram

    private static readonly long s_trimEvery = Stopwatch.Frequency * 10;
    private long _nextTrim = Stopwatch.GetTimestamp() + s_trimEvery;

    private sealed class Trim(RingDatagramPort port) : RingWorkItem
    {
        public readonly TaskCompletionSource Done = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override void Execute()
        {
            port.LetGo();
            Done.TrySetResult();
        }
    }

    /// <summary>One ring at a time.</summary>
    void IWatched.Watch(long now)
    {
        if (now >= _nextLook)
        {
            _nextLook = now + s_lookEvery;
            LookForDropped();
        }

        if (now < _nextTrim)
            return;
        _nextTrim = now + s_trimEvery;
        if (!_rooms.IsEmpty)
            _ = LetGoAsync();
    }

    // ---- What the kernel dropped ----
    // It counts what found no room in the socket, and tells it to whoever asks

    private static readonly long s_lookEvery = Stopwatch.Frequency;
    private long _nextLook;
    private uint _dropped; // as of the last look: the kernel's count, which begins again at zero after four billion

    /// <summary>Any thread: the ring that watches, and this one's own as the port ends.</summary>
    private unsafe void LookForDropped()
    {
        const int SO_MEMINFO = 55, Counts = 9, Drops = 8;
        uint* counts = stackalloc uint[Counts];
        int length = Counts * sizeof(uint);
        bool isHeld = false;
        try
        {
            _socket.SafeHandle.DangerousAddRef(ref isHeld); // its ring may close it meanwhile
            if (getsockopt(_descriptor, SOL_SOCKET, SO_MEMINFO, (nint)counts, (nint)(&length)) != 0 || length < Counts * sizeof(uint))
                return;
        }
        catch (ObjectDisposedException)
        {
            return;
        }
        finally
        {
            if (isHeld)
                _socket.SafeHandle.DangerousRelease();
        }

        uint now = counts[Drops];
        for (uint before = Volatile.Read(ref _dropped); (int)(now - before) > 0;) // or another thread asked later, and counted them
        {
            uint seen = Interlocked.CompareExchange(ref _dropped, now, before);
            if (seen == before)
            {
                Interlocked.Add(ref _ring.DatagramsNotTaken, now - before);
                return;
            }

            before = seen;
        }
    }

    /// <summary>Any thread: has its ring look at the rooms.</summary>
    internal Task LetGoAsync()
    {
        var trim = new Trim(this);
        return _ring.TryPost(trim) ? trim.Done.Task : Task.CompletedTask;
    }

    /// <summary>Ring thread: more rooms than ever left at once since the last look go to the collector. A thread that sends by itself makes its one again.</summary>
    private void LetGo()
    {
        for (int over = _rooms.Count + _leaving - _mostLeaving; over > 0 && _rooms.TryDequeue(out DatagramRoom? room); over--)
            Forget(room);
        _mostLeaving = _leaving;
    }

    /// <summary>Ring thread: a room that is kept no more gives its place back.</summary>
    private void Forget(DatagramRoom room)
    {
        if (room.Stream < 0 || _isOver) // which gave them all back
            return;
        _ring.RemoveStream(room.Stream);
        DatagramRoom last = _onRing[^1];
        (_onRing[room.Place], last.Place) = (last, room.Place);
        _onRing.RemoveAt(_onRing.Count - 1);
    }

    /// <summary>Any thread: the kernel ends the operation that receives, as it may by itself (tests).</summary>
    internal void StopReceiving() => _ring.TryPost(new Stop(this));

    private sealed class Stop(RingDatagramPort port) : RingWorkItem
    {
        public override void Execute() => port._ring.Uring!.Cancel(port._stream, StreamOp.Receive);
    }

    /// <summary>The rooms kept for the next datagrams (tests).</summary>
    internal int RoomsKept => _rooms.Count;

    /// <summary>The places taken among the streams of its ring, by it and by others (tests).</summary>
    internal int StreamsOfRing => _ring.StreamCount;

    /// <inheritdoc cref="Send(ReadOnlySpan{byte}, int, in RingDatagramPath, RingDatagramMark)"/>
    public void Send(ReadOnlySpan<byte> datagrams, int size, in RingDatagramPath to) => Send(datagrams, size, to, RingDatagramMark.None);

    /// <summary>
    /// Sends datagrams that lie one behind the other. Any thread: on the ring they leave with what else it has to say, elsewhere at once. One that does not leave is lost, as
    /// it may be on its way. The bytes are the caller's again as soon as this returns.
    /// </summary>
    /// <param name="datagrams">Their bytes: 64 KiB at the most.</param>
    /// <param name="size">Those of each, but for the last, which may have less.</param>
    /// <param name="to">Where to, and from where: as it came with those that they answer.</param>
    /// <param name="mark">What each says to routers.</param>
    public void Send(ReadOnlySpan<byte> datagrams, int size, in RingDatagramPath to, RingDatagramMark mark)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(datagrams.Length, DatagramRoom.Capacity, nameof(datagrams));
        ArgumentOutOfRangeException.ThrowIfLessThan(size, 1);
        DatagramRoom room = Rent();
        datagrams.CopyTo(room.Bytes);
        Send(room, datagrams.Length, size, to, mark);
    }

    /// <summary>
    /// Sends datagrams that <paramref name="write"/> writes where they leave from, one behind the other: it spares a copy to who makes them. Any thread, as the other.
    /// </summary>
    /// <typeparam name="TState">What the function needs.</typeparam>
    /// <param name="length">The most that it writes: 64 KiB at the most.</param>
    /// <param name="size">The bytes of each, but for the last, which may have less.</param>
    /// <param name="to">Where to, and from where: as it came with those that they answer.</param>
    /// <param name="mark">What each says to routers.</param>
    /// <param name="state">What it is given.</param>
    /// <param name="write">Writes them, before this returns, and tells how many bytes there are.</param>
    public void Send<TState>(int length, int size, in RingDatagramPath to, RingDatagramMark mark, TState state, RingDatagramWriter<TState> write)
        where TState : allows ref struct
    {
        ArgumentNullException.ThrowIfNull(write);
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)length, (uint)DatagramRoom.Capacity, nameof(length));
        ArgumentOutOfRangeException.ThrowIfLessThan(size, 1);
        DatagramRoom room = Rent();
        int written = -1;
        try
        {
            Span<byte> bytes = room.Bytes[..length];
            bytes.Clear(); // a count too high sends zeros, and never what another client was sent
            written = write(bytes, state);
            if ((uint)written > (uint)length)
                throw new InvalidOperationException($"{written} bytes cannot have been written: there was room for {length}.");
        }
        finally
        {
            if ((uint)written - 1 >= (uint)length) // it failed, or wrote nothing
                Return(room);
        }

        if (written > 0)
            Send(room, written, size, to, mark);
    }

    /// <summary>
    /// Sends datagrams that <paramref name="write"/> writes where they leave from, and of which it then says where they go. Any thread, as the others.
    /// </summary>
    /// <typeparam name="TState">What the function needs.</typeparam>
    /// <param name="length">The most that it writes: 64 KiB at the most.</param>
    /// <param name="size">The bytes of each, but for the last, which may have less.</param>
    /// <param name="state">What it is given.</param>
    /// <param name="write">Writes them, before this returns, and tells where to, and how many bytes there are.</param>
    public void Send<TState>(int length, int size, TState state, RingAddressedDatagramWriter<TState> write)
        where TState : allows ref struct
    {
        ArgumentNullException.ThrowIfNull(write);
        ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)length, (uint)DatagramRoom.Capacity, nameof(length));
        ArgumentOutOfRangeException.ThrowIfLessThan(size, 1);
        DatagramRoom room = Rent();
        bool leaves = false;
        try
        {
            Span<byte> bytes = room.Bytes[..length];
            bytes.Clear(); // as above. What the last one wrote may be more than it said: its count would not do
            int written = write(bytes, state, out RingDatagramPath to, out RingDatagramMark mark);
            if ((uint)written > (uint)length)
                throw new InvalidOperationException($"{written} bytes cannot have been written: there was room for {length}.");
            if (written == 0)
                return;
            if (to.Remote.IsEmpty)
                throw new InvalidOperationException("It was not told where the datagrams go.");
            leaves = true;
            Send(room, written, size, to, mark);
        }
        finally
        {
            if (!leaves)
                Return(room);
        }
    }

    private void Send(DatagramRoom room, int length, int size, in RingDatagramPath to, RingDatagramMark mark)
    {
        room.Prepare(length, size, to, mark);
        if (room.IsSeveral && !(_sendsTogether && room.IsFew))
        {
            SendEach(room, to);
            Return(room);
        }
        else if (_ring.IsCurrent)
        {
            room.Path = to;
            SendByRing(room);
        }
        else
        {
            SendNow(room, to);
        }
    }

    private void SendNow(DatagramRoom room, in RingDatagramPath to)
    {
        int error = Call(room.Message);
        if (error == EAGAIN) // its queue is full: the ring waits until it is not
        {
            room.Path = to;
            if (_ring.TryPost(room.Sending))
                return;
        }
        else if (IsNotTogether(error, room))
        {
            SendEach(room, to);
            error = 0;
        }

        if (error != 0)
            Lost(room.Count);
        Return(room);
    }

    private void Lost(int count) => Interlocked.Add(ref _ring.DatagramsNotSent, count);

    /// <summary>
    /// Whether they are to leave one by one, for the error that they left with together. A path that cuts none (EIO) says so for those that follow too; datagrams that are too long
    /// say it for themselves alone.
    /// </summary>
    private bool IsNotTogether(int error, DatagramRoom room)
    {
        if (!room.IsSeveral || error is not (EIO or EINVAL or EMSGSIZE))
            return false;
        if (error == EIO)
            _sendsTogether = false;
        return true;
    }

    /// <summary>One system call. Gives what went wrong, or 0.</summary>
    private int Call(nint message)
    {
        bool isHeld = false;
        try
        {
            _socket.SafeHandle.DangerousAddRef(ref isHeld); // another thread may close it meanwhile, and its number be another's
            if (RaceWindow.CallError() is > 0 and var refused)
                return refused;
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

    private void SendEach(DatagramRoom room, in RingDatagramPath to)
    {
        for (int at = 0; !room.IsLast(at);)
        {
            at = room.PrepareOne(at, to);
            if (Call(room.Message) != 0)
                Lost(1);
        }
    }

    /// <summary>Ring thread.</summary>
    internal void SendByRing(DatagramRoom room)
    {
        if (_isEnding)
        {
            if (Call(room.Message) != 0) // now or never
                Lost(room.Count);
            Return(room);
            return;
        }

        if (room.Stream < 0)
        {
            room.Stream = _ring.AddStream(room);
            room.Place = _onRing.Count;
            _onRing.Add(room);
        }

        if (!_ring.Uring!.SendDatagrams(_descriptor, room.Stream, room.Message))
        {
            Lost(room.Count);
            Return(room);
        }
        else if (++_leaving > _mostLeaving)
        {
            _mostLeaving = _leaving;
        }
    }

    /// <summary>Ring thread: the kernel has done with it.</summary>
    internal void Sent(DatagramRoom room, int result)
    {
        _leaving--;
        if (IsNotTogether(-result, room))
            SendEach(room, room.Path);
        else if (result < 0)
            Lost(room.Count);
        Return(room);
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
        foreach (DatagramRoom one in _onRing) // the ring waits for nobody's room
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
        _ring.Pool.RemoveWatched(this);
        LookForDropped();
        foreach (DatagramRoom one in _onRing)
            _ring.RemoveStream(one.Stream);
        _ring.RemoveStream(_stream);
        _buffers?.Free();
        _socket.Dispose();
        _over.TrySetResult();
    }
}
