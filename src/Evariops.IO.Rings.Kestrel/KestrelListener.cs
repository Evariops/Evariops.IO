using System.Net;
using System.Runtime.Versioning;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// An address Kestrel listens on, by a listener of the rings: each connection is given what Kestrel wants of one. Kestrel waits by this in the place of the listener's own wait, with the same state: no task is
/// made in between, and its loop goes on where that one would.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class KestrelListener(RingListener listener, KestrelListenerHost host) : IConnectionListener, IValueTaskSource<ConnectionContext?>
{
    private readonly IValueTaskSource<IRingConnection?> _waits = listener;

    /// <summary>What accepts them.</summary>
    internal RingListener Rings => listener;

    public EndPoint EndPoint => listener.EndPoint;

    public ValueTask<ConnectionContext?> AcceptAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.CanBeCanceled)
            return AcceptCancellable(cancellationToken); // Kestrel gives no token
        short version = listener.Version;
        ValueTask<IRingConnection?> accepting = listener.AcceptAsync(CancellationToken.None);
        return accepting.IsCompletedSuccessfully ? new(Of(accepting.Result)) : new(this, version);
    }

    private async ValueTask<ConnectionContext?> AcceptCancellable(CancellationToken cancellationToken) => Of(await listener.AcceptAsync(cancellationToken).ConfigureAwait(false));

    private KestrelConnection? Of(IRingConnection? connection) => connection is RingConnection accepted ? new KestrelConnection(accepted, host.Memory) : null;

    ValueTaskSourceStatus IValueTaskSource<ConnectionContext?>.GetStatus(short token) => _waits.GetStatus(token);

    void IValueTaskSource<ConnectionContext?>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _waits.OnCompleted(continuation, state, token, flags);

    ConnectionContext? IValueTaskSource<ConnectionContext?>.GetResult(short token) => Of(_waits.GetResult(token));

    public ValueTask UnbindAsync(CancellationToken cancellationToken = default) => listener.UnbindAsync(cancellationToken);

    public ValueTask DisposeAsync() => listener.DisposeAsync();
}
