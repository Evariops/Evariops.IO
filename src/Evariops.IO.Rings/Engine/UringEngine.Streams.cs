using System.Runtime.CompilerServices;
using Evariops.IO.Rings.Interop;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings;

// The operations of sockets (RingThread.Streams). Nothing bounds how many a ring has: a submission queue they fill is
// handed to the kernel on the way, and each is told apart by its id, which names its stream and what it asked.
internal sealed partial class UringEngine
{
    /// <summary>The ids of the streams' operations start here, above every other.</summary>
    internal const ulong StreamBase = 1UL << 40;
    internal const int StreamOpShift = 32;

    // A ring that carries sockets: a burst of their completions fits in its queue (past it the kernel keeps them on a list,
    // and ends the receives that stay armed)
    private const uint StreamSubmissions = 256;
    private const uint StreamCompletions = 4096;

    /// <summary>Whether sockets live on this ring now: what is built is then submitted at each call to the kernel.</summary>
    public bool CarriesStreams;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ulong StreamData(int stream, StreamOp op) => StreamBase | ((ulong)op << StreamOpShift) | (uint)stream;

    internal static StreamOp OpOf(ulong userData) => (StreamOp)((userData >> StreamOpShift) & 0xF);

    /// <summary>Receives until the stream ends or no buffer is left, one completion each time, into the buffers of the ring (<see cref="ReceiveBuffers"/>).</summary>
    public bool ReceiveAlways(int fd, int stream) =>
        PrepStream(IORING_OP_RECV, fd, 0, 0, 0, StreamData(stream, StreamOp.Receive), IORING_RECV_MULTISHOT, IOSQE_BUFFER_SELECT);

    /// <summary>The same, once: nothing is left to be cancelled for what comes next to go elsewhere. <paramref name="isEmpty"/>: the socket has nothing yet, as the last completion said, and the kernel does not try in vain.</summary>
    public bool ReceiveOnce(int fd, int stream, bool isEmpty) =>
        PrepStream(IORING_OP_RECV, fd, 0, 0, 0, StreamData(stream, StreamOp.Receive), isEmpty ? IORING_RECVSEND_POLL_FIRST : (ushort)0, IOSQE_BUFFER_SELECT);

    /// <summary>
    /// Receives where the reader wants it: one completion, with what had come, up to <paramref name="length"/> bytes. <paramref name="isEmpty"/>: as for <see cref="ReceiveOnce"/>.
    /// </summary>
    /// <remarks>
    /// The kernel is never asked for the whole (MSG_WAITALL), here or to send. It tries each time that the socket is ready, 127 times at most, then has a thread of its own wait for the rest, which sleeps there for as long as the peer
    /// is slow, and nothing bounds how many: a client that sent its body by pieces of 100 bytes cost one.
    /// </remarks>
    public bool ReceiveInto(int fd, int stream, nint address, int length, bool isEmpty) =>
        PrepStream(IORING_OP_RECV, fd, (ulong)address, (uint)length, 0, StreamData(stream, StreamOp.Receive), isEmpty ? IORING_RECVSEND_POLL_FIRST : (ushort)0);

    /// <summary>
    /// Receives once, into memory of the stream's own: the socket is known to have something (<see cref="AwaitBytes"/>).
    /// </summary>
    public bool Receive(int fd, int stream, nint address, int length) =>
        PrepStream(IORING_OP_RECV, fd, (ulong)address, (uint)length, 0, StreamData(stream, StreamOp.Receive));

    /// <summary>Sends a buffer: one completion, with what the socket took, once it took something, or the stream failed.</summary>
    public bool Send(int fd, int stream, nint address, int length) =>
        PrepStream(IORING_OP_SEND, fd, (ulong)address, (uint)length, MSG_NOSIGNAL, StreamData(stream, StreamOp.Send));

    /// <summary>The same of several buffers, as the <paramref name="count"/> vectors at <paramref name="vectors"/> describe them, which the kernel copies as it takes the entry (Linux 6.17): they may come from <see cref="Scratch"/>.</summary>
    public bool SendVectors(int fd, int stream, nint vectors, int count) =>
        PrepStream(IORING_OP_SEND, fd, (ulong)vectors, (uint)count, MSG_NOSIGNAL, StreamData(stream, StreamOp.Send), IORING_SEND_VECTORIZED);

    /// <summary>Sends datagrams: one completion, once they left or did not. <paramref name="message"/>, a <see cref="MsgHdr"/>, stays where it is until then.</summary>
    public bool SendDatagrams(int fd, int stream, nint message) =>
        PrepStream(IORING_OP_SENDMSG, fd, (ulong)message, 1, MSG_NOSIGNAL, StreamData(stream, StreamOp.Send));

    /// <summary>
    /// Receives messages until the socket fails or the buffers of <paramref name="group"/> run out, one completion each time. <paramref name="message"/>, a <see cref="MsgHdr"/> that
    /// stays where it is, says how much room each buffer keeps for the name and the control (Linux 6.0).
    /// </summary>
    public unsafe bool ReceiveMessagesAlways(int fd, int stream, nint message, ushort group)
    {
        uint slot = _sqLocalTail & _sqMask;
        if (!PrepStream(IORING_OP_RECVMSG, fd, (ulong)message, 1, 0, StreamData(stream, StreamOp.Receive), IORING_RECV_MULTISHOT, IOSQE_BUFFER_SELECT))
            return false;
        _sqes[slot].buf_index = group; // the same place
        return true;
    }

    /// <summary>One completion, once the socket takes bytes again.</summary>
    public bool AwaitRoom(int fd, int stream) => PrepStream(IORING_OP_POLL_ADD, fd, 0, 0, POLLOUT, StreamData(stream, StreamOp.Room));

    /// <summary>One completion, once the socket has bytes, or its end.</summary>
    public bool AwaitBytes(int fd, int stream) => PrepStream(IORING_OP_POLL_ADD, fd, 0, 0, POLLIN, StreamData(stream, StreamOp.Bytes));

    /// <summary>One completion per connection accepted, until it fails.</summary>
    public bool AcceptAlways(int fd, int stream) =>
        PrepStream(IORING_OP_ACCEPT, fd, 0, 0, SOCK_CLOEXEC, StreamData(stream, StreamOp.Accept), IORING_ACCEPT_MULTISHOT);

    /// <summary>One connection, and no other before it is asked again.</summary>
    public bool AcceptOnce(int fd, int stream) =>
        PrepStream(IORING_OP_ACCEPT, fd, 0, 0, SOCK_CLOEXEC, StreamData(stream, StreamOp.Accept));

    /// <summary>One completion, once the socket is connected or cannot be: <paramref name="address"/>, a sockaddr, comes from <see cref="Scratch"/>.</summary>
    public bool Connect(int fd, int stream, nint address, int length) =>
        PrepStream(IORING_OP_CONNECT, fd, (ulong)address, 0, 0, StreamData(stream, StreamOp.Connect), offset: (ulong)length);

    // ---- Ending an operation ----------------------------------------------------------------------------------
    // The kernel does not find an operation that is between two tries: its socket was ready, it waits for its turn to look again, then goes on as if nothing had been asked. That of a receive that waits for
    // a whole body, as bytes come, was never told. So the kernel's answer is read, and it is asked again for as long as the operation has not ended. Nothing is asked for one that has: that would be for good

    internal const ulong CancelMark = 1UL << (StreamOpShift + 4); // the id of that answer: the operation's, with this
    private const int OneAsked = 1 << 8;
    private int[] _streamOps = [];                                 // by stream: those of its operations that the kernel has, a bit each, and above, those that it was asked to end
    private readonly List<ulong> _missed = [];                     // those to ask about again: it did not find them, or took no more

    /// <summary>Asks the kernel to end an operation, whose completion then comes, whatever it is doing: if the kernel takes nothing more, it is asked again before the ring sleeps. False when there is none, or its completion has come already.</summary>
    public bool Cancel(int stream, StreamOp op)
    {
        if ((uint)stream >= (uint)_streamOps.Length || (_streamOps[stream] & (1 << (int)op)) == 0)
            return false;
        _streamOps[stream] |= OneAsked << (int)op;
        if (!AskEnd(StreamData(stream, op)))
            _missed.Add(StreamData(stream, op));
        return true;
    }

    private bool AskEnd(ulong operation) =>
        PrepStream(IORING_OP_ASYNC_CANCEL, -1, RaceWindow.Misses(OpOf(operation)) ? CancelMark : operation, 0, 0, operation | CancelMark);

    /// <summary>What the kernel says of an operation of a stream: false when it is of one that it was asked to end, which nobody else needs to know.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool IsOfStream(ulong userData, int result, uint flags)
    {
        if ((userData & CancelMark) != 0)
        {
            if (result == -ENOENT)
                _missed.Add(userData & ~CancelMark);
            return false;
        }

        if ((flags & IORING_CQE_F_MORE) == 0)
            _streamOps[(int)(uint)userData] &= ~((OneAsked | 1) << (int)OpOf(userData));
        return true;
    }

    /// <summary>Once all that the kernel said is read: an operation that did end has said so before the answer that it was not found.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void AskMissedAgain()
    {
        int kept = 0;
        for (int i = 0; i < _missed.Count; i++)
        {
            ulong operation = _missed[i];
            if ((_streamOps[(int)(uint)operation] & (OneAsked << (int)OpOf(operation))) != 0 && !AskEnd(operation))
                _missed[kept++] = operation;
        }

        _missed.RemoveRange(kept, _missed.Count - kept);
    }

    /// <summary>Fills one entry; false when the kernel takes nothing more (it is out of memory).</summary>
    private unsafe bool PrepStream(byte opcode, int fd, ulong address, uint length, uint opFlags, ulong userData, ushort modifiers = 0, byte sqeFlags = 0, ulong offset = 0)
    {
        uint slot = _sqLocalTail & _sqMask;
        if (RaceWindow.Refuses(userData) || Prep(opcode, fd, address, length, offset, opFlags, userData, 0, sqeFlags) < 0) // the buffers' group is 0, the only one
            return false;
        _sqes[slot].ioprio = modifiers;
        _unsubmitted++;
        if ((userData & CancelMark) == 0)
        {
            int stream = (int)(uint)userData;
            if (stream >= _streamOps.Length)
                Array.Resize(ref _streamOps, Math.Max(64, stream * 2));
            _streamOps[stream] |= 1 << (int)OpOf(userData);
        }

        return true;
    }

    // ---- What an entry points to, until it is submitted ---------------------------------------------------

    private const int ScratchSize = 64 * 1024;
    private nint _scratch;
    private int _scratchUsed;

    /// <summary>
    /// Memory for the vectors of a send, or for an address: the kernel copies them as it takes the entry
    /// (IORING_FEAT_SUBMIT_STABLE), so all of it is free again once nothing waits to be submitted. 0: none is left, the
    /// kernel takes no entry.
    /// </summary>
    public nint Scratch(int bytes)
    {
        if (_scratch == 0)
            _scratch = RawMemory.AlignedAlloc(ScratchSize, 64);
        if (_scratchUsed + bytes > ScratchSize)
            Submit();
        if (_unsubmitted == 0)
            _scratchUsed = 0;
        if (_scratchUsed + bytes > ScratchSize)
            return 0;
        nint at = _scratch + _scratchUsed;
        _scratchUsed += (bytes + 15) & ~15;
        return at;
    }

    // ---- The buffers receives take ------------------------------------------------------------------------

    /// <summary>
    /// Lends the ring of buffers at <paramref name="address"/> to the kernel (the ring's receives choose from it).
    /// <paramref name="incremental"/>: a buffer is filled by several receives. False when the kernel refuses.
    /// </summary>
    public bool RegisterReceiveBuffers(nint address, int entries, bool incremental, ushort group = 0)
    {
        if (RaceWindow.RefusesBuffers())
            return false;
        io_uring_buf_reg registration = new() { ring_addr = (ulong)address, ring_entries = (uint)entries, bgid = group, flags = incremental ? IOU_PBUF_RING_INC : (ushort)0 };
        return io_uring_register(_fd, IORING_REGISTER_PBUF_RING, new Span<io_uring_buf_reg>(ref registration)) == 0;
    }

    private ushort _groups; // those of the ports of UDP, each of which has its own: 0 is that of the connections

    /// <summary>A group of buffers that is nobody's.</summary>
    public ushort NextGroup() => ++_groups == 0 ? ++_groups : _groups;

    /// <summary>The kernel holds the buffers of <paramref name="group"/> no more.</summary>
    public void UnregisterReceiveBuffers(ushort group)
    {
        io_uring_buf_reg registration = new() { bgid = group };
        io_uring_register(_fd, IORING_UNREGISTER_PBUF_RING, new Span<io_uring_buf_reg>(ref registration));
    }

    private void FreeStreams()
    {
        RawMemory.AlignedFree(_scratch);
        _scratch = 0;
    }
}
