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

    /// <summary>The context of the connection that a request of HTTP/1 came by; null when it does not serve on a ring.</summary>
    [SupportedOSPlatform("linux")]
    private static RingRequestContext? Find(HttpContext context)
    {
        if (context.Features.Get<IRingConnectionFeature>() is not KestrelConnection { Connection: { ServesOnRing: true } connection })
            return null;
        connection.Requests.Server = context.Features;
        return connection.Requests;
    }

    [SupportedOSPlatform("linux")]
    private static Task ServeElsewhere(RequestDelegate application, HttpContext context)
    {
        RingRequestContext? requests = Find(context);
        requests?.Begin();
        Task? request = null;
        try
        {
            request = PoolTurn.IsOver(context.Features) ? ServeAfterOthers(application, context) : application(context);
        }
        finally
        {
            requests?.Follow(request);
        }

        return request;
    }

    [SupportedOSPlatform("linux")]
    private static async Task ServeAfterOthers(RequestDelegate application, HttpContext context)
    {
        await PoolTurn.Queue();
        await application(context);
    }

    [SupportedOSPlatform("linux")]
    private static Task Serve(RingThread ring, RequestDelegate application, HttpContext context)
    {
        SynchronizationContext? outer = SynchronizationContext.Current;
        // The features of HTTP/1 are what serves the connection: its requests all have the same
        // That of its connection, which may live on another ring: this one then serves it as a guest, with a context of its own
        RingRequestContext requests = ring.Serving is { } serving && serving.Server == context.Features ? serving : Find(context) ?? ring.RequestContext;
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
            if (isOver)
                SynchronizationContext.SetSynchronizationContext(outer);
            requests.Follow(isOver ? null : request);
        }

        return request;
    }
}
