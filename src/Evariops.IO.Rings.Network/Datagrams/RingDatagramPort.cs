using System.Buffers;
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
    private readonly Received _receives; // the two that are called, by which a report names the code that holds the ring
    private readonly Action<RingDatagramPort> _endsReceiving;
    private readonly ConnectionHost _host;
    private readonly TaskCompletionSource _over = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly RoomStock _rooms; // for the memory that is given
    private readonly byte[] _message = GC.AllocateArray<byte>(Unsafe.SizeOf<MsgHdr>(), pinned: true); // the kernel looks at it as long as it receives
    private volatile bool _sendsTogether = true;

    // The ring's thread
    private int _stream;
    private DatagramBuffers? _buffers;
    private readonly List<DatagramRoom> _onRing = []; // the rooms that have a place among its streams: for as long as they are kept, and not at each datagram (200 instructions)
    private bool _isReceiving, _isDeferred, _isEnding, _isOver;
    private int _given = None, _givenLength; // the buffer that the receiver is given now
    private const int None = -1;
    private readonly Queue<(int Buffer, int Length)> _came = new(); // while a piece of code blocks on the ring: the receiver is given it after that
    private readonly Later _later;
    private bool _isLater, _endsLater; // that is to be seen to; EndReceive too

    private delegate void Received(RingDatagramPort port, Span<byte> datagrams, int size, RingDatagramMark mark, in RingDatagramPath from);

    internal RingDatagramPort(RingThread ring, Socket socket, IRingDatagramReceiver receiver, ConnectionHost host)
    {
        (_ring, _socket, _receiver, _host) = (ring, socket, receiver, host);
        (_receives, _endsReceiving, _later) = (receiver.Receive, receiver.EndReceive, new Later(this));
        _rooms = new RoomStock(ring);
        _descriptor = (int)socket.Handle;
        Unsafe.As<byte, MsgHdr>(ref _message[0]) = new MsgHdr { msg_namelen = DatagramBuffers.NameLength, msg_controllen = DatagramBuffers.ControlLength };
    }

    /// <summary>What the receiver keeps of this port, for the next time that something comes to it.</summary>
    public object? State { get; set; }

    /// <summary>
    /// A moment (<see cref="System.Diagnostics.Stopwatch.GetTimestamp"/>) by which what the receiver is given now had come, as had what the ring took in with it for other sockets
    /// (<see cref="IRingConnection.CameBefore"/>). To be asked while it is given.
    /// </summary>
    public long CameBefore => _ring.TookInAt;

    /// <summary>
    /// For the receiver, while it is given datagrams, and once for those: they stay where the kernel wrote them for as long as it likes, and nobody copies them. It is for who cannot read them now, as another thread has to do
    /// with their client. The ring goes on with other memory meanwhile. Null: 256 are kept already, and what follows may as well be lost.
    /// </summary>
    /// <returns>All of the bytes that it is given. It is disposed of once they are read, by any thread: as long as it is not, this has 64 KB in memory, however few came.</returns>
    /// <exception cref="InvalidOperationException">The receiver is given nothing now, or has kept it already.</exception>
    public IMemoryOwner<byte>? TryKeep()
    {
        if (!_ring.IsCurrent || _given == None)
            throw new InvalidOperationException("Datagrams are kept by the receiver, once, while it is given them.");
        IMemoryOwner<byte>? kept = _buffers!.TryKeep(_given, _givenLength);
        if (kept is not null)
            _given = None;
        return kept;
    }

    /// <summary>
    /// Has <paramref name="action"/> run by the ring of this port once <paramref name="after"/> has passed, as the receiver is: a protocol over UDP has its times to keep, and no other thread is woken for them.
    /// From the thread of that ring alone, as while it runs the receiver: null on any other, for the caller to set a timer of its own. As for every <see cref="RingAlarm"/>, one of a ring that stops never runs,
    /// and an exception that escapes the action stops the process.
    /// </summary>
    public RingAlarm? TrySetAlarm(TimeSpan after, Action<object?> action, object? state = null) => _ring.IsCurrent ? RingAlarm.TrySetHere(after, action, state) : null;

    /// <summary>
    /// Any thread: has <paramref name="action"/> run by the ring of this port, once it has handled what it has at hand, as the code that serves the connections of TCP is. It may be the application's: a piece that
    /// holds the ring for long keeps its sockets waiting meanwhile, and has those that follow run by the thread pool for a time. So are all once the ring has stopped. An exception that escapes the action stops
    /// the process.
    /// </summary>
    public void Serve(Action<object?> action, object? state = null)
    {
        ArgumentNullException.ThrowIfNull(action);
        if (!_ring.IsCurrent)
        {
            if (!_ring.TryPost(new Served(this, action, state)))
                ThreadPool.UnsafeQueueUserWorkItem(action, state, preferLocal: false);
        }
        else if (_ring.TakesStreamCode)
        {
            _ring.RunSoon(action, state, context: null, request: false);
        }
        else
        {
            ThreadPool.UnsafeQueueUserWorkItem(action, state, preferLocal: false);
        }
    }

    private sealed class Served(RingDatagramPort port, Action<object?> action, object? state) : RingWorkItem
    {
        public override void Execute() => port.Serve(action, state);
    }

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
            if (_ring.IsBlocked)
            {
                _came.Enqueue((buffer, result));
                SeeToItLater();
            }
            else
            {
                Take(buffer, result);
                _buffers!.Lend(buffer);
            }
        }

        if ((flags & IORING_CQE_F_MORE) != 0)
            return;
        _isReceiving = false;
        if (_isEnding)
            EndWhenAllLeft();
        else if (_isLater)
            return; // the buffers are not back yet: asked for more, the kernel would say at once that it has none
        else if (result >= 0 || result is -ENOBUFS or -EINTR or -EAGAIN) // the buffers were all given at once, and are back by now
            Receive();
        else
            Fail(ErrorMessage(-result));
    }

    // ---- While a piece of code blocks on the ring ----
    // The ring goes on with its sockets from inside that wait (RingThread.ServeWhileBlocked), and runs no code of the application there. The receiver is such code: it was given datagrams on top of a request
    // that waited with a lock, which it took once more, and had the same RingLocal. What comes meanwhile stays where the kernel wrote it, and is given once that piece has returned; behind it, the socket keeps the rest

    private sealed class Later(RingDatagramPort port) : RingWorkItem
    {
        public override void Execute() => port.SeeToIt();

        internal override bool RunsCode => true;
    }

    private void SeeToItLater()
    {
        if (_isLater)
            return;
        _isLater = true;
        _ring.SetAside(_later);
    }

    private void SeeToIt()
    {
        _isLater = false;
        if (_isOver)
            return;
        while (_came.TryDequeue(out (int Buffer, int Length) one))
        {
            Take(one.Buffer, one.Length);
            _buffers!.Lend(one.Buffer);
        }

        if (_endsLater)
        {
            _endsLater = false;
            EndReceive();
        }

        if (_isEnding)
            EndWhenAllLeft();
        else
            Receive();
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

        (_given, _givenLength) = (buffer, length);
        RingThread.OuterPiece outer = _ring.EnterCode(_receives);
        try
        {
            _receiver.Receive(this, RawMemory.Span(at + DatagramBuffers.Head, length), size, mark, new RingDatagramPath(name, local));
        }
        catch (Exception e)
        {
            _host.CallbackFailed(e); // an exception here would end the process: this is a ring's thread
        }
        finally
        {
            _ring.LeaveCode(outer);
            _given = None;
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
        if (!_ring.IsBlocked)
        {
            EndReceive();
            return;
        }

        _endsLater = true;
        SeeToItLater();
    }

    private void EndReceive()
    {
        RingThread.OuterPiece outer = _ring.EnterCode(_endsReceiving);
        try
        {
            _receiver.EndReceive(this);
        }
        catch (Exception e)
        {
            _host.CallbackFailed(e);
        }
        finally
        {
            _ring.LeaveCode(outer);
        }
    }

    // ---- What leaves (any thread) ----------------------------------------------------------------------------------

    /// <summary>Whether several datagrams leave by one call, and the kernel or the network card cuts them apart: until one of them is found not to.</summary>
    internal bool SendsTogether
    {
        get => _sendsTogether;
        set => _sendsTogether = value;
    }

    /// <summary>Any thread, once for each room: nobody reads its bytes any more, whether they left or not.</summary>
    internal void Return(DatagramRoom room)
    {
        if (_ring.IsCurrent && _ring.IsBlocked) // what disposes of the memory is the application's
            ThreadPool.UnsafeQueueUserWorkItem(static r => r._port.LetGo(r.room), (_port: this, room), preferLocal: false);
        else
            LetGo(room);
    }

    private void LetGo(DatagramRoom room)
    {
        try
        {
            room.Release();
        }
        catch (Exception e)
        {
            _host.CallbackFailed(e); // the memory is the application's. An exception here would end the process: this may be a ring's thread
        }

        _rooms.Return(room);
    }

    // ---- The rooms that nobody needs any more ----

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
        if (RoomsKept > 0 || HasSpareBuffers)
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

    /// <summary>Ring thread: more rooms than ever left at once since the last look go to the collector, and so does the memory that the receiver kept no more of.</summary>
    private void LetGo()
    {
        _buffers?.LetGo();
        while (_rooms.LetGo() is { } room)
            Forget(room);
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

    /// <summary>Any thread: about, whether it has memory for what the receiver may keep.</summary>
    internal bool HasSpareBuffers => _buffers is { HasSpare: true };

    /// <summary>The rooms kept for the next datagrams (tests).</summary>
    internal int RoomsKept => _rooms.Kept;

    /// <summary>The places taken among the streams of its ring, by it and by others (tests).</summary>
    internal int StreamsOfRing => _ring.StreamCount;

    /// <inheritdoc cref="Send(ReadOnlySpan{byte}, int, in RingDatagramPath, RingDatagramMark)"/>
    public int Send(ReadOnlySpan<byte> datagrams, int size, in RingDatagramPath to) => Send(datagrams, size, to, RingDatagramMark.None);

    /// <summary>
    /// Sends datagrams that lie one behind the other, now and from where they are, without a copy: by one system call, on any thread. The bytes are the caller's again as soon as this returns.
    /// </summary>
    /// <remarks>
    /// Nothing is kept for later. When the socket is full, what did not leave is said, and is the caller's: to have the port wait in its place, give it the memory
    /// (<see cref="Send(IMemoryOwner{byte}, int, int, in RingDatagramPath, RingDatagramMark)"/>).
    /// </remarks>
    /// <param name="datagrams">Their bytes: 64 KiB at the most.</param>
    /// <param name="size">Those of each, but for the last, which may have less.</param>
    /// <param name="to">Where to, and from where: as it came with those that they answer.</param>
    /// <param name="mark">What each says to routers.</param>
    /// <returns>
    /// The bytes that left: all of them, or those of the datagrams that the socket had room for, none perhaps. One that the network refuses has left, and is lost, as it may be on its way.
    /// </returns>
    public unsafe int Send(ReadOnlySpan<byte> datagrams, int size, in RingDatagramPath to, RingDatagramMark mark)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(datagrams.Length, DatagramHead.Most, nameof(datagrams));
        ArgumentOutOfRangeException.ThrowIfLessThan(size, 1);
        ThrowIfToNobody(to);
        nint* head = stackalloc nint[(DatagramHead.Length + sizeof(nint) - 1) / sizeof(nint)];
        fixed (byte* bytes = datagrams)
        {
            int error = SendNow((nint)head, (nint)bytes, datagrams.Length, size, to, mark, out int left);
            if (error is not (0 or EAGAIN))
                Lost(DatagramHead.Count(datagrams.Length, size));
            return error == EAGAIN ? left : datagrams.Length;
        }
    }

    /// <summary>
    /// Sends datagrams from the memory that they were made in, one behind the other, without a copy. <b>That memory is given, not lent</b>: whoever sends it does not touch it any more, nor disposes it. The port
    /// disposes it once, when nobody reads it any more, whether the datagrams left or not: at once for a thread that sends by itself, later on the ring, where they leave with what else it has to say. If the socket is
    /// full, they wait there until it is not. If this throws, the memory was disposed too. Any thread, as the other.
    /// </summary>
    /// <remarks>
    /// Nothing of another client can be in it, for it was never the library's.
    /// </remarks>
    /// <param name="memory">The datagrams, from its first byte on. Its <see cref="IDisposable.Dispose"/> may run on a ring: it does not block. If it throws, <see cref="RingTransportOptions.Failed"/> is told.</param>
    /// <param name="length">Their bytes: 64 KiB at the most. What is behind is not sent.</param>
    /// <param name="size">Those of each, but for the last, which may have less.</param>
    /// <param name="to">Where to, and from where: as it came with those that they answer.</param>
    /// <param name="mark">What each says to routers.</param>
    public void Send(IMemoryOwner<byte> memory, int length, int size, in RingDatagramPath to, RingDatagramMark mark)
    {
        ArgumentNullException.ThrowIfNull(memory);
        DatagramRoom room;
        MemoryHandle pinned = default;
        try
        {
            Memory<byte> all = memory.Memory;
            ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)length, (uint)Math.Min(all.Length, DatagramHead.Most), nameof(length));
            ArgumentOutOfRangeException.ThrowIfLessThan(size, 1);
            ThrowIfToNobody(to);
            pinned = all.Pin();
            room = _rooms.Rent(this);
        }
        catch
        {
            pinned.Dispose();
            memory.Dispose();
            throw;
        }

        room.Take(memory, pinned, length, size, mark);
        if (_ring.IsCurrent)
            SendWithBatch(room, to);
        else
            SendNow(room, to);
    }

    private static void ThrowIfToNobody(in RingDatagramPath to)
    {
        if (to.Remote.IsEmpty)
            throw new ArgumentException("It does not say where the datagrams go.", nameof(to));
    }

    /// <summary>Whether they leave by one call, to be cut apart behind it.</summary>
    private bool LeavesTogether(int length, int size) => length <= size || (_sendsTogether && DatagramHead.TakesTogether(length, size));

    private void SendWithBatch(DatagramRoom room, in RingDatagramPath to)
    {
        if (!LeavesTogether(room.Length, room.Size))
        {
            SendNow(room, to);
            return;
        }

        DatagramHead.Write(room.Message, room.Bytes, room.Length, room.Size, to, room.Mark);
        room.Path = to;
        SendByRing(room);
    }

    /// <summary>Any thread: what is left of them.</summary>
    private void SendNow(DatagramRoom room, in RingDatagramPath to)
    {
        int error = SendNow(room.Message, room.Bytes + room.Sent, room.Length - room.Sent, room.Size, to, room.Mark, out int left);
        room.Sent += left;
        if (error == EAGAIN) // the socket is full: the ring waits until it is not, with what the kernel was told last
        {
            room.Path = to;
            if (_ring.IsCurrent)
            {
                SendByRing(room);
                return;
            }

            if (_ring.TryPost(room.Sending))
                return;
        }

        if (error != 0)
            Lost(room.Count);
        Return(room);
    }

    /// <summary>Any thread: sends them by a call, or by one each. Gives what went wrong, or 0; EAGAIN: the socket is full, and <paramref name="left"/> bytes left before that.</summary>
    private int SendNow(nint head, nint bytes, int length, int size, in RingDatagramPath to, RingDatagramMark mark, out int left)
    {
        left = 0;
        if (LeavesTogether(length, size))
        {
            DatagramHead.Write(head, bytes, length, size, to, mark);
            int error = Call(head);
            if (!IsNotTogether(error, length, size))
                return error;
        }

        while (left < length)
        {
            int one = Math.Min(size, length - left);
            DatagramHead.Write(head, bytes + left, one, size, to, mark);
            switch (Call(head))
            {
                case 0:
                    break;
                case EAGAIN:
                    return EAGAIN;
                default:
                    Lost(1);
                    break;
            }

            left += one;
        }

        return 0;
    }

    private void Lost(int count) => Interlocked.Add(ref _ring.DatagramsNotSent, count);

    /// <summary>
    /// Whether they are to leave one by one, for the error that they left with together. A path that cuts none (EIO) says so for those that follow too; datagrams that are too long
    /// say it for themselves alone.
    /// </summary>
    private bool IsNotTogether(int error, int length, int size)
    {
        if (length <= size || error is not (EIO or EINVAL or EMSGSIZE))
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

    /// <summary>Ring thread.</summary>
    internal void SendByRing(DatagramRoom room)
    {
        _ring.SendsShort();
        if (_isEnding) // now or never
        {
            if (SendNow(room.Message, room.Bytes + room.Sent, room.Length - room.Sent, room.Size, room.Path, room.Mark, out int left) != 0)
            {
                room.Sent += left;
                Lost(room.Count);
            }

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
        else
        {
            _rooms.Leaves();
        }
    }

    /// <summary>Ring thread: the kernel has done with it.</summary>
    internal void Sent(DatagramRoom room, int result)
    {
        _rooms.Left();
        int asked = DatagramHead.BytesOf(room.Message);
        if (result < 0 && IsNotTogether(-result, asked, room.Size))
            asked = 0; // none of them left
        else if (result < 0)
            Lost(DatagramHead.Count(asked, room.Size));
        room.Sent += asked;
        if (room.Sent < room.Length)
            SendNow(room, room.Path); // the others, one by one
        else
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
        if (_came.Count > 0 && _ring.IsBlocked) // the code that blocks may wait for this very end: what came is lost, as what comes from here on
        {
            Interlocked.Add(ref _ring.DatagramsNotTaken, _came.Count);
            _came.Clear();
        }

        if (_isReceiving || _rooms.Leaving > 0 || _came.Count > 0 || _isOver)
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
