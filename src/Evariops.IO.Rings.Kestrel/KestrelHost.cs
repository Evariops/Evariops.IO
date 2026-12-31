using System.Buffers;
using System.Net;
using Microsoft.Extensions.Logging;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>Kestrel, as the connections see it: it knows how one ended by the exceptions of ASP.NET Core, and expects one of a peer that resets it.</summary>
internal class KestrelHost() : ConnectionHost(failed: null)
{
    /// <summary>That of the connections that requests make: whoever has one is <see cref="RingStream"/>, and nobody registers on their end.</summary>
    public static readonly KestrelHost OfCalls = new();

    public override bool EndsOnReset => false;

    public override Exception Cut(string reason) => new ConnectionAbortedException(reason);

    public override Exception Reset(Exception cause) => new ConnectionResetException(WasReset, cause);
}

/// <summary>What Kestrel gives a listener beside that: the memory it asked for, and its log.</summary>
internal sealed partial class KestrelListenerHost(MemoryPool<byte> memory, ILogger log) : KestrelHost
{
    public MemoryPool<byte> Memory => memory;

    /// <summary>Its connections take turns on the thread pool (<see cref="RingRequests"/>).</summary>
    public override bool CountsThreadTime => true;

    public override void CallbackFailed(Exception failure) => ClosedCallbackFailed(log, failure);

    public override void Refused(EndPoint endPoint, string reason, double milliseconds) => Refused(log, endPoint, reason, milliseconds);

    public override void NotJoined(EndPoint endPoint, Exception cause) => NotJoined(log, cause, endPoint);

    public override void Dispose() => memory.Dispose();

    [LoggerMessage(1, LogLevel.Warning, "A connection to {EndPoint} could not be accepted: {Reason}. Trying again in {Milliseconds} ms.")]
    private static partial void Refused(ILogger log, EndPoint endPoint, string reason, double milliseconds);

    [LoggerMessage(2, LogLevel.Error, "A callback registered on ConnectionClosed threw.")]
    private static partial void ClosedCallbackFailed(ILogger log, Exception failure);

    [LoggerMessage(3, LogLevel.Warning, "No other ring could join those that accept the connections to {EndPoint}, which go on without it.")]
    private static partial void NotJoined(ILogger log, Exception cause, EndPoint endPoint);
}
