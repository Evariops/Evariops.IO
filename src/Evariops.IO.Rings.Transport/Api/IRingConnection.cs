using System.IO.Pipelines;
using System.Net;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// A connection on a ring. What it receives is read where the kernel put it, and what is written is sent by the ring, or by the thread that flushes when it
/// is another. Its code is resumed on the ring when it can be: it does not block there. A peer that resets it is read as one that closes it.
/// </summary>
public interface IRingConnection : IDuplexPipe, IAsyncDisposable
{
    /// <summary>The address of this side; null once the peer is gone.</summary>
    IPEndPoint? LocalAddress { get; }

    /// <summary>The address of the peer; null once it is gone, unless it was asked for before.</summary>
    IPEndPoint? RemoteAddress { get; }

    /// <summary>Cancelled once nothing more is received: the peer ended its side or left, or the connection was cut.</summary>
    CancellationToken Closed { get; }

    /// <summary>
    /// Ends this side, and this side only: what was written is sent, then the peer is told that nothing more comes. What it still sends is to be
    /// read, up to its end, before the connection is disposed, or the connection is to be cut (<see cref="Abort"/>). A socket that is closed on bytes that nobody read resets the
    /// connection, and its peer may lose what it has not read yet.
    /// </summary>
    void EndSending();

    /// <summary>Cuts the connection, from any thread: its peer sees a reset, and who reads it here an <see cref="OperationCanceledException"/>.</summary>
    /// <param name="reason">The message of that exception.</param>
    void Abort(string reason);
}
