using System.Runtime.Versioning;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// The first piece of the application's pipeline: a request that a ring serves runs with the ring's context for requests.
/// One that awaits comes back to its ring, and one that blocks does not hold it (RingRequestContext). Only the application's
/// code, and only once it awaits: the server's own code, which leaves such contexts at each await, would go to the thread
/// pool each time (a third fewer connections of one request).
/// </summary>
internal sealed class RingRequests : IStartupFilter
{
    public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next) => app =>
    {
        if (OperatingSystem.IsLinux())
            app.Use(OnTheRing);
        next(app);
    };

    /// <summary>On the thread pool, the requests of HTTP/2 are queued one by one: their connection does not wait for them, nor follows them.</summary>
    [SupportedOSPlatform("linux")]
    private static RequestDelegate OnTheRing(RequestDelegate application) =>
        context => RingThread.Current is { HostsRequests: true } ring ? Serve(ring, application, context)
            : HttpProtocol.IsHttp2(context.Request.Protocol) || HttpProtocol.IsHttp3(context.Request.Protocol) ? application(context)
            : ServeElsewhere(application, context);

    /// <summary>The connection that a request of HTTP/1 came by; null on Kestrel's own sockets.</summary>
    [SupportedOSPlatform("linux")]
    private static RingConnection? Find(HttpContext context) => (context.Features.Get<IRingConnectionFeature>() as KestrelConnection)?.Connection;

    /// <summary>The context of its requests; null when it does not serve on a ring.</summary>
    [SupportedOSPlatform("linux")]
    private static RingRequestContext? RequestsOf(RingConnection? connection, HttpContext context)
    {
        if (connection is not { ServesOnRing: true })
            return null;
        connection.Requests.Server = context.Features;
        return connection.Requests;
    }

    // ---- The turn of a connection on the thread pool ----------------------------------------------------
    // Where processors are few, a peer sends its next request before the thread that answered has gone back to the pool: the ring received it, the server finds it there, and goes on. Requests that
    // block followed each other so on the only thread of a small container, and the other connections waited until the pool made another (0.6 s; 0.1 s with Kestrel's sockets, which receive on
    // the pool itself). A connection that had its turn queues behind the others before its next request

    /// <summary>In milliseconds, by the system's coarse clock. Most requests take a hundredth of it: they never queue again.</summary>
    private const int Turn = 10;

    [SupportedOSPlatform("linux")]
    private static Task ServeElsewhere(RequestDelegate application, HttpContext context)
    {
        if (Find(context) is not { } connection)
            return application(context);
        RingRequestContext? requests = RequestsOf(connection, context);
        requests?.Begin();
        Task? request = null;
        try
        {
            long since = connection.ThreadSince();
            request = Environment.TickCount64 - since > Turn ? ServeAfterOthers(connection, application, context) : ServeInTurn(since, connection, application, context);
        }
        finally
        {
            requests?.Follow(request);
        }

        return request;
    }

    /// <summary>On this thread, which the connection has had from <paramref name="since"/> on.</summary>
    [SupportedOSPlatform("linux")]
    private static Task ServeInTurn(long since, RingConnection connection, RequestDelegate application, HttpContext context)
    {
        Task? request = null;
        try
        {
            return request = application(context);
        }
        finally
        {
            if (request is null or { IsCompleted: true }) // otherwise it left this thread, and may go on on another already
                connection.KeptThread(since);
        }
    }

    /// <summary>It goes on once the pool has taken what was queued before.</summary>
    [SupportedOSPlatform("linux")]
    private static async Task ServeAfterOthers(RingConnection connection, RequestDelegate application, HttpContext context)
    {
        await Task.Yield(); // at the end of the pool's queue: there is no context here
        await ServeInTurn(Environment.TickCount64, connection, application, context);
    }

    [SupportedOSPlatform("linux")]
    private static Task Serve(RingThread ring, RequestDelegate application, HttpContext context)
    {
        SynchronizationContext? outer = SynchronizationContext.Current;
        // The features of HTTP/1 are what serves the connection: its requests all have the same
        // That of its connection, which may live on another ring: this one then serves it as a guest, with a context of its own
        RingRequestContext requests = ring.Serving is { } serving && serving.Server == context.Features ? serving : RequestsOf(Find(context), context) ?? ring.RequestContext;
        SynchronizationContext.SetSynchronizationContext(ring.ContextFor(requests));
        Task? request = null;
        requests.Begin();
        try
        {
            request = application(context);
        }
        finally
        {
            // Not over: the server awaits it from here with the context, and goes on where it ends
            bool isOver = request is null || request.IsCompleted;
            if (ring.AsksWhatHeldIt && KestrelListenerHost.NameOf(context.Features) is { } name)
                ring.HeldFor(name);
            if (isOver)
                SynchronizationContext.SetSynchronizationContext(outer);
            requests.Follow(isOver ? null : request);
        }

        return request;
    }
}
