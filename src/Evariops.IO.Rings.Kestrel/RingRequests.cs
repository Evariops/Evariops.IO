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

    [SupportedOSPlatform("linux")]
    private static RequestDelegate OnTheRing(RequestDelegate application) =>
        context => RingThread.Current is { HostsRequests: true } ring ? Serve(ring, application, context)
            : HadItsTurn(context) ? ServeAfterOthers(application, context)
            : application(context);

    /// <summary>HTTP/1.1: its requests follow each other on a thread, and its features are the connection itself. Those of HTTP/2 are queued one by one.</summary>
    [SupportedOSPlatform("linux")]
    private static bool HadItsTurn(HttpContext context) => HttpProtocol.IsHttp11(context.Request.Protocol) && PoolTurn.IsOver(context.Features);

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
        SynchronizationContext.SetSynchronizationContext(ring.RequestContext);
        Task request;
        try
        {
            request = application(context);
        }
        catch
        {
            SynchronizationContext.SetSynchronizationContext(outer);
            throw;
        }

        // Not over: the server awaits it from here with the context, and goes on where it ends
        if (request.IsCompleted)
            SynchronizationContext.SetSynchronizationContext(outer);
        return request;
    }
}
