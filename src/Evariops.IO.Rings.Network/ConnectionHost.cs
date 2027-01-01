using System.Net;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// The server whose connections these are, as they see it: who is told of what goes wrong, and by which exceptions it knows how a connection ended. This one is a server of one's own; Kestrel's library has its own.
/// </summary>
internal class ConnectionHost(Action<Exception>? failed) : IDisposable
{
    /// <summary>Whether a peer that resets its connection is read as one that closes it, unless the connection says otherwise (<see cref="RingConnection.EndsOnReset"/>).</summary>
    public virtual bool EndsOnReset => true;

    /// <summary>Whether it asks its connections how long they have kept their thread (<see cref="RingConnection.ThreadSince"/>).</summary>
    public virtual bool CountsThreadTime => false;

    /// <summary>A callback of the application on the end of a connection threw. The connection ends all the same.</summary>
    public virtual void CallbackFailed(Exception failure) => Tell(failure);

    public virtual void Refused(EndPoint endPoint, string reason, double milliseconds) =>
        Tell(new IOException($"A connection to {endPoint} could not be accepted: {reason}. Trying again in {milliseconds} ms."));

    /// <summary>Connections rush in, and no other ring could join those that accept them.</summary>
    public virtual void NotJoined(EndPoint endPoint, Exception cause) =>
        Tell(new IOException($"No other ring could join those that accept the connections to {endPoint}, which go on without it: {cause.Message}", cause));

    /// <summary>
    /// Code held a ring for long, or still does: it computes, or waits where no ring can know. The connections that live there wait with it, for good perhaps. On the thread pool: that
    /// code may have the lock that a log needs, and the ring that saw it would wait as well.
    /// </summary>
    public virtual void RingHeld(int ring, TimeSpan held, string? code, object? request, bool isOver) =>
        Tell(new TimeoutException($"Code{(code is null ? "" : $" in {code}")} {(isOver ? "held" : "has held")} ring {ring} for {held.TotalMilliseconds:F0} ms{(isOver ? ": its connections waited meanwhile" : ", and still does: its connections wait")}."));

    /// <summary>The connection was cut from this side: what its reader gets.</summary>
    public virtual Exception Cut(string reason) => new ConnectionCutException(reason);

    /// <summary>The peer has left: it reset the connection, or is lost (<see cref="WasReset"/>, <see cref="IsLost"/>).</summary>
    public virtual Exception Left(string how, Exception cause) => new PeerLeftException(how, cause);

    /// <summary>On the thread pool: the ring goes on.</summary>
    private void Tell(Exception failure)
    {
        if (failed is not null)
            System.Threading.ThreadPool.UnsafeQueueUserWorkItem(static t => t.failed(t.failure), (failed, failure), preferLocal: false);
    }

    public virtual void Dispose()
    {
    }

    public const string WasReset = "The peer reset the connection.";
    public const string IsLost = "The peer is lost: its machine, or its network, answers no more.";

    private sealed class ConnectionCutException(string message) : OperationCanceledException(message);

    private sealed class PeerLeftException(string how, Exception cause) : IOException(how, cause);
}
