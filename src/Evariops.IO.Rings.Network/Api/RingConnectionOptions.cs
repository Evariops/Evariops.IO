namespace Evariops.IO.Rings.Network;

/// <summary>The settings of connections on the rings, whoever serves them: a server of one's own (<see cref="RingTransportOptions"/>), or Kestrel (<c>RingKestrelOptions</c>).</summary>
public abstract class RingConnectionOptions
{
    internal RingConnectionOptions()
    {
    }

    /// <summary>The pool whose rings carry the connections; null, <see cref="RingPool.Shared"/>. The files that are read with the same pool while a request is served are then read by the ring of that request.</summary>
    public RingPool? Pool { get; set; }

    /// <summary>
    /// Whether the code that waits for a connection always goes on on the thread pool, rather than on the ring where that is faster. For code that blocks, or computes for long: a ring that is held serves none of its
    /// connections.
    /// </summary>
    public bool ResumeOnThreadPool { get; set; }

    /// <summary>The bytes received and not read yet, past which a connection stops receiving, until half of them are read: 1 MiB by default. Null or 0: no limit.</summary>
    public long? MaxReadBufferSize { get; set; } = 1024 * 1024;

    /// <summary>The bytes written and not sent yet, past which a flush waits, until half of them are sent: 64 KiB by default. Null or 0: no limit.</summary>
    public long? MaxWriteBufferSize { get; set; } = 64 * 1024;

    /// <summary>
    /// The bytes that the kernel holds of a connection without having sent them, past which it takes no more (<c>TCP_NOTSENT_LOWAT</c>). What is on its way does not count, and is as much as the path takes.
    /// Null, the default, or 0: as many as it likes, some megabytes for a peer that does not read.
    /// </summary>
    public int? MaxUnsentSize { get; set; }

    /// <summary>
    /// The connections that wait to be accepted, for each address, 512 by default: the kernel keeps that many. The rings take up to as many from it before the server has them (<see cref="IRingListener.AcceptAsync"/>), and receive
    /// nothing from one that it has not. A server that accepts no more thus holds a bounded number of them, and none of what they send.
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
    /// How long a peer may be silent before its machine is asked whether it is there: three times, a third of that apart. One that is not, for it lost its power or its network, never says so, and its connection stayed
    /// for good. It is told as one that resets its connection is, two minutes after it was heard last with the default of 60 s. One that is there and says nothing, or reads nothing, is not concerned. The kernel
    /// counts, and asks (<c>SO_KEEPALIVE</c>); with something on its way to the peer, it gives up after about as long (<c>TCP_RTO_MAX_MS</c>), and not after a quarter of an hour. Null or 0: nobody asks. From 1 s to 9 h.
    /// </summary>
    public TimeSpan? KeepAlive { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>The same in whole seconds, 0 for none.</summary>
    internal int KeepAliveSeconds => SecondsOf(KeepAlive);

    internal static int SecondsOf(TimeSpan? time) => time is { } given && given > TimeSpan.Zero ? (int)Math.Clamp(Math.Ceiling(given.TotalSeconds), 1, 32_767) : 0;
}
