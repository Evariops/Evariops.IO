namespace Evariops.IO.Rings.Network;

/// <summary>The settings of connections on the rings.</summary>
public sealed class RingTransportOptions
{
    /// <summary>The pool whose rings carry the connections; null, <see cref="RingPool.Shared"/>. Files read with the same pool are read by the ring of the request.</summary>
    public RingPool? Pool { get; set; }

    /// <summary>
    /// Whether the code that waits for a connection always goes on on the thread pool, rather than on the ring where that is faster. For code that
    /// blocks: a ring that is held serves none of its connections.
    /// </summary>
    public bool ResumeOnThreadPool { get; set; }

    /// <summary>The bytes received and not read yet, past which a connection stops receiving: 1 MiB by default. Null or 0: no limit.</summary>
    public long? MaxReadBufferSize { get; set; } = 1024 * 1024;

    /// <summary>The bytes written and not sent yet, past which a flush waits: 64 KiB by default. Null or 0: no limit.</summary>
    public long? MaxWriteBufferSize { get; set; } = 64 * 1024;

    /// <summary>
    /// The bytes that the kernel holds of a connection without having sent them, past which it takes no more (<c>TCP_NOTSENT_LOWAT</c>). What is on its way does not count, and is as much as the path takes.
    /// Null, the default, or 0: as many as it likes, some megabytes for a peer that does not read.
    /// </summary>
    public int? MaxUnsentSize { get; set; }

    /// <summary>
    /// The connections that wait for the server, 512 by default: the kernel keeps that many. The rings take up to as many from it before <see cref="IRingListener.AcceptAsync"/> gives
    /// them, and receive nothing from one that was not given. A server that calls it no more thus holds a bounded number of them, and none of what they send.
    /// </summary>
    public int Backlog { get; set; } = 512;

    /// <summary>Whether small pieces leave at once (<c>TCP_NODELAY</c>): true by default.</summary>
    public bool NoDelay { get; set; } = true;

    /// <summary>
    /// How long a connection that was disposed goes on with a peer that takes nothing of what is left to send: it is cut then, and its disposal ends. One that is slow takes all the time that
    /// it needs. TCP itself counts (<c>TCP_USER_TIMEOUT</c>), as it asks the peer now and then whether it has room: the cut may come somewhat later. 60 s by default; null or 0: no limit, and the
    /// peer alone decides.
    /// </summary>
    public TimeSpan? CloseTimeout { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// The rings that receive the datagrams of an address, at most (<see cref="RingTransport.Bind"/>): null, the default, or 0, all of them. They are chosen as the address is bound, for a client's datagrams
    /// always come to the same one: each has its thread from then on, and room for 2 MiB.
    /// </summary>
    public int? MaxDatagramPorts { get; set; }

    /// <summary>
    /// Told of what goes wrong and is no client's doing: a connection that could not be accepted for want of descriptors or of memory (it is tried again a
    /// little later), a ring that could not join those that accept when connections rush in (said once for each address), a callback on
    /// <see cref="IRingConnection.Closed"/> that threw, or code that held a ring for a second or more, or still does (a <see cref="TimeoutException"/>): the connections
    /// of that ring wait meanwhile. Called on a ring, or on the thread pool: it does not block.
    /// </summary>
    public Action<Exception>? Failed { get; set; }
}
