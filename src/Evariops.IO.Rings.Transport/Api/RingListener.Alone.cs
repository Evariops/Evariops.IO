using System.Net;
using System.Net.Sockets;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Transport;

internal sealed partial class RingListener : IRingListener
{
    IPEndPoint IRingListener.Address => (IPEndPoint)EndPoint;

    ValueTask<IRingConnection?> IRingListener.AcceptAsync() => AcceptAsync(CancellationToken.None);

    ValueTask IRingListener.UnbindAsync() => UnbindAsync(CancellationToken.None);

    static partial void Prepare(Socket socket, RingTransportOptions options)
    {
        const int TCP_NOTSENT_LOWAT = 25;
        if (options.MaxUnsentSize is { } unsent and > 0)
            socket.SetRawSocketOption(IPPROTO_TCP, TCP_NOTSENT_LOWAT, BitConverter.GetBytes(unsent));
    }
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
