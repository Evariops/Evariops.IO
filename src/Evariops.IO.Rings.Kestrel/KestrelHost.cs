using System.Buffers;
using System.Net;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.Logging;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>Kestrel, as the connections see it: it knows how one ended by the exceptions of ASP.NET Core, and expects one of a peer that resets it.</summary>
internal class KestrelHost() : ConnectionHost(failed: null)
{
    /// <summary>That of the connections that requests make: whoever has one is <see cref="RingStream"/>, and nobody registers on their end.</summary>
    public static readonly KestrelHost OfCalls = new();

    public override bool EndsOnReset => false;

    public override Exception Cut(string reason) => new ConnectionAbortedException(reason);

    public override Exception Left(string how, Exception cause) => new ConnectionResetException(how, cause);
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

    public override void RingHeld(int ring, TimeSpan held, string? code, object? request, bool isOver)
    {
        string which = (code is null ? "" : $" in {code}") + (NameOf(request) is { } name ? $" for the request {name}" : "");
        ThreadPool.UnsafeQueueUserWorkItem(static t =>
        {
            if (t.isOver)
                Held(t.log, t.which, t.ring, t.Milliseconds);
            else
                StillHeld(t.log, t.which, t.ring, t.Milliseconds);
        }, (log, which, ring, Milliseconds: (long)held.TotalMilliseconds, isOver), preferLocal: false);
    }

    /// <summary>
    /// Any thread: a request, by its endpoint, or by its method and its path when it has none. Read from what the server keeps, and not through its <see cref="HttpContext"/>, whose properties write to it:
    /// another ring asks while the request runs.
    /// </summary>
    public static string? NameOf(object? request)
    {
        if (request is not IFeatureCollection features)
            return request as string;
        if (features.Get<IEndpointFeature>()?.Endpoint?.DisplayName is { Length: > 0 } endpoint)
            return endpoint;
        return features.Get<IHttpRequestFeature>() is { Method.Length: > 0, Path: { Length: > 0 } path } asked ? $"{asked.Method} {Clean(path)}" : null;
    }

    /// <summary>What a client sent: it does not begin a line of its own in the log, nor fill it.</summary>
    private static string Clean(string path)
    {
        const int Longest = 100;
        string cut = path.Length > Longest ? path[..Longest] + "…" : path;
        return string.Create(cut.Length, cut, static (to, from) =>
        {
            for (int i = 0; i < to.Length; i++)
                to[i] = char.IsControl(from[i]) || from[i] is '\u2028' or '\u2029' ? '?' : from[i];
        });
    }

    public override void Dispose() => memory.Dispose();

    [LoggerMessage(1, LogLevel.Warning, "A connection to {EndPoint} could not be accepted: {Reason}. Trying again in {Milliseconds} ms.")]
    private static partial void Refused(ILogger log, EndPoint endPoint, string reason, double milliseconds);

    [LoggerMessage(2, LogLevel.Error, "A callback registered on ConnectionClosed threw.")]
    private static partial void ClosedCallbackFailed(ILogger log, Exception failure);

    [LoggerMessage(5, LogLevel.Warning, "Code{Which} has held ring {Ring} for {Milliseconds} ms, and still does: it computes, or waits where the ring is not told. The connections that live there wait. "
        + "The stack of the thread \"Evariops.IO ring {Ring} (code)\" says where it is.")]
    private static partial void StillHeld(ILogger log, string which, int ring, long milliseconds);

    [LoggerMessage(6, LogLevel.Warning, "Code{Which} held ring {Ring} for {Milliseconds} ms: it computed, or waited where the ring is not told. The connections that live there waited meanwhile.")]
    private static partial void Held(ILogger log, string which, int ring, long milliseconds);

    [LoggerMessage(3, LogLevel.Warning, "No other ring could join those that accept the connections to {EndPoint}, which go on without it.")]
    private static partial void NotJoined(ILogger log, Exception cause, EndPoint endPoint);
}
