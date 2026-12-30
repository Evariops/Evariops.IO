using System.Net;

namespace Evariops.IO.Rings.Transport;

/// <summary>A connection that is no web framework's: what Kestrel's has beside this is in Evariops.IO.Rings.Kestrel.</summary>
internal sealed partial class RingConnection : IRingConnection
{
    private IPEndPoint? _remote;

    public IPEndPoint? LocalAddress => ReadEndPoint(remote: false);

    public IPEndPoint? RemoteAddress => _remote ??= ReadEndPoint(remote: true);

    public CancellationToken Closed { get; private set; }

    partial void Made() => Closed = _closed.Token;

    void IRingConnection.EndSending() => EndSending();

    void IRingConnection.Abort(string reason) => CutFor(new ConnectionAbortedException(reason));

    internal void Abort(ConnectionAbortedException reason) => CutFor(reason);

    public ValueTask DisposeAsync() => EndAsync();

    /// <summary>To a server of one's own, a peer that resets its connection has left as one that closes it: no exception says so.</summary>
    internal bool EndsOnReset => true;

    /// <summary>The records of TLS look like any other bytes here.</summary>
    internal bool HasRecords => false;
}
