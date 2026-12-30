using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// The two ends of a datagram: the client's address, and that of this machine which it was sent to. An answer leaves from there, as the client expects, though the machine has
/// others.
/// </summary>
public readonly struct RingDatagramPath
{
    private const int MostRemote = 32, MostLocal = 16;

    [InlineArray(MostRemote)]
    private struct RemoteBuffer
    {
        private byte _first;
    }

    [InlineArray(MostLocal)]
    private struct LocalBuffer
    {
        private byte _first;
    }

    private readonly RemoteBuffer _remote; // as the kernel has it, a sockaddr_in or a sockaddr_in6, and zeros behind it
    private readonly LocalBuffer _local;   // of IPv6, or of IPv4 in its first four bytes
    private readonly byte _remoteLength, _localLength;

    /// <summary>A path to a client, from whichever address the system chooses.</summary>
    /// <param name="remote">The client's address.</param>
    public RingDatagramPath(SocketAddress remote)
        : this((remote ?? throw new ArgumentNullException(nameof(remote))).Buffer.Span[..remote.Size], default)
    {
    }

    internal RingDatagramPath(ReadOnlySpan<byte> remote, ReadOnlySpan<byte> local)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(remote.Length, MostRemote);
        remote.CopyTo(_remote);
        local.CopyTo(_local);
        (_remoteLength, _localLength) = ((byte)remote.Length, (byte)local.Length);
    }

    /// <summary>The client's address, as the system has it (<see cref="SocketAddress"/>).</summary>
    [UnscopedRef]
    public ReadOnlySpan<byte> Remote => ((ReadOnlySpan<byte>)_remote)[.._remoteLength];

    /// <summary>The address of this machine, 4 or 16 bytes; none when the system is to choose, which it does for an endpoint that has one address alone.</summary>
    [UnscopedRef]
    internal ReadOnlySpan<byte> LocalBytes => ((ReadOnlySpan<byte>)_local)[.._localLength];

    /// <summary>Whether it is of IPv4, as itself or within IPv6 (::ffff:0:0/96).</summary>
    internal bool IsIpV4 => _remoteLength <= 16 || Remote.Slice(8, 12).SequenceEqual((ReadOnlySpan<byte>)[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF]);

    /// <summary>The client's address.</summary>
    public IPEndPoint RemoteAddress
    {
        get
        {
            bool isIpV6 = _remoteLength > 16;
            var address = new SocketAddress(isIpV6 ? AddressFamily.InterNetworkV6 : AddressFamily.InterNetwork, _remoteLength);
            Remote.CopyTo(address.Buffer.Span);
            return (IPEndPoint)new IPEndPoint(isIpV6 ? IPAddress.IPv6Any : IPAddress.Any, 0).Create(address);
        }
    }

    /// <summary>The address of this machine that the client sends to, or null: that of the endpoint.</summary>
    public IPAddress? LocalAddress => _localLength == 0 ? null : new IPAddress(LocalBytes);

    /// <summary>Whether both are of the same client.</summary>
    /// <param name="other">The other path.</param>
    public bool HasSameRemote(in RingDatagramPath other) => ((ReadOnlySpan<byte>)_remote).SequenceEqual(other._remote);
}
