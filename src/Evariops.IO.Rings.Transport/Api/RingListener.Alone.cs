using System.Net;

namespace Evariops.IO.Rings.Transport;

internal sealed partial class RingListener : IRingListener
{
    IPEndPoint IRingListener.Address => (IPEndPoint)EndPoint;

    ValueTask<IRingConnection?> IRingListener.AcceptAsync() => AcceptAsync(CancellationToken.None);

    ValueTask IRingListener.UnbindAsync() => UnbindAsync(CancellationToken.None);
}

/// <summary>What the server gives a listener: who is told of what goes wrong.</summary>
internal sealed class ListenerHost(Action<Exception>? failed) : IDisposable
{
    public void CallbackFailed(Exception failure) => Tell(failure);

    public void Refused(EndPoint endPoint, string reason, double milliseconds) =>
        Tell(new IOException($"A connection to {endPoint} could not be accepted: {reason}. Trying again in {milliseconds} ms."));

    /// <summary>On the thread pool: the ring goes on.</summary>
    private void Tell(Exception failure)
    {
        if (failed is not null)
            System.Threading.ThreadPool.UnsafeQueueUserWorkItem(static t => t.failed(t.failure), (failed, failure), preferLocal: false);
    }

    public void Dispose()
    {
    }
}
