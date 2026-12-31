using System.Net;
using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Network;

/// <summary>An address of UDP that the rings receive from (<see cref="RingTransport.Bind"/>). Disposing it ends that: what was given to be sent leaves first.</summary>
public interface IRingDatagramEndpoint : IAsyncDisposable
{
    /// <summary>The address.</summary>
    IPEndPoint Address { get; }
}

/// <summary>
/// Takes what comes to an address of UDP. It is called on the rings, by several at once, each for its own port: it does not block there, and what computes for long goes
/// elsewhere, since a ring that is held serves nobody else.
/// </summary>
[SupportedOSPlatform("linux")]
public interface IRingDatagramReceiver
{
    /// <summary>Something has come: a datagram, or several of one client side by side, that the kernel has put together.</summary>
    /// <param name="port">The port of that ring, by which to answer.</param>
    /// <param name="datagrams">Their bytes. They may be written over, and are another's once this returns.</param>
    /// <param name="size">The bytes of each, but for the last, which may have less.</param>
    /// <param name="mark">What the routers on their way say, of each of them.</param>
    /// <param name="from">Who sent them, and to which address of this machine.</param>
    void Receive(RingDatagramPort port, Span<byte> datagrams, int size, RingDatagramMark mark, in RingDatagramPath from);

    /// <summary>All that had come to that port was given: what several datagrams are to have as one answer is best sent now.</summary>
    /// <param name="port">The port.</param>
    void EndReceive(RingDatagramPort port);
}

/// <summary>
/// Writes datagrams where they leave from (<see cref="RingDatagramPort.Send{TState}(int, int, in RingDatagramPath, RingDatagramMark, TState, RingDatagramWriter{TState})"/>). The room is there while this runs, and for this alone: nothing keeps a <see cref="Span{T}"/> longer, so that no
/// byte of one client can get to another.
/// </summary>
/// <typeparam name="TState">What it needs.</typeparam>
/// <param name="room">Zeros, for as many bytes as were asked for.</param>
/// <param name="state">What was given with it.</param>
/// <returns>The bytes written, from the first on. None: nothing is sent.</returns>
public delegate int RingDatagramWriter<TState>(Span<byte> room, TState state) where TState : allows ref struct;

/// <summary>
/// The same, for who knows where the datagrams go only once they are written: a path that changes, a mark that depends on what is in them.
/// </summary>
/// <typeparam name="TState">What it needs.</typeparam>
/// <param name="room">Zeros, for as many bytes as were asked for.</param>
/// <param name="state">What was given with it.</param>
/// <param name="to">Where to, and from where. It is looked at only if something was written.</param>
/// <param name="mark">What each says to routers.</param>
/// <returns>The bytes written, from the first on. None: nothing is sent.</returns>
public delegate int RingAddressedDatagramWriter<TState>(Span<byte> room, TState state, out RingDatagramPath to, out RingDatagramMark mark) where TState : allows ref struct;
