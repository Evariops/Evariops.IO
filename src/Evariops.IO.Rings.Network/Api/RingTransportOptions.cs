namespace Evariops.IO.Rings.Network;

/// <summary>The settings of a <see cref="RingTransport"/>.</summary>
public sealed class RingTransportOptions : RingConnectionOptions
{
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
