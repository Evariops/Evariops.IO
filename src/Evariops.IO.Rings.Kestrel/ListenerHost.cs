using System.Buffers;
using System.Net;
using Microsoft.Extensions.Logging;

namespace Evariops.IO.Rings.Transport;

/// <summary>What Kestrel gives a listener: the memory it asked for, and its log.</summary>
internal sealed partial class ListenerHost(MemoryPool<byte> memory, ILogger log) : IDisposable
{
    public MemoryPool<byte> Memory => memory;

    /// <summary>A callback of the application on the end of a connection threw. The connection ends all the same.</summary>
    public void CallbackFailed(Exception failure) => ClosedCallbackFailed(log, failure);

    public void Refused(EndPoint endPoint, string reason, double milliseconds) => Refused(log, endPoint, reason, milliseconds);

    public void Dispose() => memory.Dispose();

    [LoggerMessage(1, LogLevel.Warning, "A connection to {EndPoint} could not be accepted: {Reason}. Trying again in {Milliseconds} ms.")]
    private static partial void Refused(ILogger log, EndPoint endPoint, string reason, double milliseconds);

    [LoggerMessage(2, LogLevel.Error, "A callback registered on ConnectionClosed threw.")]
    private static partial void ClosedCallbackFailed(ILogger log, Exception failure);
}
