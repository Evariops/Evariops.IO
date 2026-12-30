namespace Evariops.IO.Rings.Transport;

/// <summary>What the header of a datagram says to routers, and what they say there (ECN, RFC 3168): one that fills up marks those that may be marked, where it would drop others.</summary>
public enum RingDatagramMark : byte
{
    /// <summary>It is not to be marked.</summary>
    None = 0,

    /// <summary>It may be: ECT(1).</summary>
    Capable1 = 1,

    /// <summary>It may be: ECT(0), which is what is used.</summary>
    Capable = 2,

    /// <summary>A router has marked it: it fills up.</summary>
    Congested = 3,
}
