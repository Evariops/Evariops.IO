using System.IO.Pipelines;
using System.Runtime.Versioning;
using Evariops.IO.Rings;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace Evariops.IO.Rings.Kestrel
{
    /// <summary>Sends files as responses: piece by piece, each as <see cref="RingFileSource"/> finds best.</summary>
    [SupportedOSPlatform("linux")]
    [SupportedOSPlatform("windows10.0.26100")]
    [SupportedOSPlatform("macos14.4")]
    internal static class RingFiles
    {
        /// <summary>
        /// Sends that part of <paramref name="source"/>, and disposes it. <paramref name="untilAborted"/>: the token is the end of
        /// the request, and as with the framework's own, a peer that leaves is no error of the application.
        /// </summary>
        public static async Task Send(HttpContext context, IHttpResponseBodyFeature body, RingFileSource source, long offset, long count, CancellationToken cancellationToken, bool untilAborted = false)
        {
            using RingFileSource used = source;
            try
            {
                await body.StartAsync(cancellationToken); // the memory of the response is the connection's from there on
                // The server's own object: HttpContext.Request keeps what it found for one thread, and the application may read
                // the body of the request from another meanwhile. One of the two then found nothing, now and then
                IHttpRequestFeature request = context.Features.GetRequiredFeature<IHttpRequestFeature>();
                if (count == 0 || HttpMethods.IsHead(request.Method))
                    return;

                PipeWriter writer = body.Writer;
                if (count >= RingFileSource.WorthSending && source.IsCachedBySystem)
                    source.Direct = DirectOutput(context, request);
                while (count > 0)
                {
                    int length = await source.Write(writer, offset, count, RingFileSource.Piece, cancellationToken);
                    offset += length;
                    count -= length;
                    if (OperatingSystem.IsLinux())
                        source.ReadAhead(offset, count);
                    FlushResult flushed = await writer.FlushAsync(cancellationToken);
                    if (flushed.IsCompleted)
                        return; // the peer is gone
                }
            }
            catch (OperationCanceledException) when (untilAborted)
            {
            }
        }

        /// <summary>
        /// The connection's output, when the response's bytes go to it as they are written: HTTP/1.1, in clear, with a
        /// length (without one, the server writes the chunks' in between). What else may be in between, it finds by itself.
        /// </summary>
        internal static RingOutput? DirectOutput(HttpContext context, IHttpRequestFeature request) =>
            OperatingSystem.IsLinux() && context.Response.ContentLength is not null
            && (HttpProtocol.IsHttp11(request.Protocol) || HttpProtocol.IsHttp10(request.Protocol))
            && context.Features.Get<ITlsConnectionFeature>() is null
                ? (context.Features.Get<IRingConnectionFeature>() as KestrelConnection)?.Connection.Direct
                : null;
    }
}

namespace Microsoft.AspNetCore.Builder
{
    /// <summary>Files, and large pieces of memory, sent by the rings.</summary>
    public static class RingFilesApplicationBuilderExtensions
    {
        /// <summary>
        /// The files that what follows sends (<c>UseStaticFiles</c>, <c>Results.File</c>, <c>SendFileAsync</c>) leave from the
        /// system's cache when they are there and large, without a copy, and are read into the memory that is sent otherwise,
        /// by a ring when a disk is to be waited for. A piece of memory of 128 KiB or more written to the response's stream
        /// (<c>Results.Bytes</c>, <c>Body.WriteAsync</c>) leaves without a copy too; as for any stream, leave it alone until
        /// the write ends. Put it before <c>UseStaticFiles</c>, and before what changes the responses (compression). It does
        /// nothing but on Linux.
        /// </summary>
        /// <param name="app">The application.</param>
        public static IApplicationBuilder UseRingFiles(this IApplicationBuilder app)
        {
            ArgumentNullException.ThrowIfNull(app);
            if (!OperatingSystem.IsLinux())
                return app;
            RingPool? pool = app.ApplicationServices.GetService<IOptions<Evariops.IO.Rings.Kestrel.RingTransportOptions>>()?.Value.Pool;
            return app.Use(next => context =>
            {
                if (OperatingSystem.IsLinux() && context.Features.Get<IHttpResponseBodyFeature>() is { } body)
                    context.Features.Set<IHttpResponseBodyFeature>(new RingBody(context, body, pool));
                return next(context);
            });
        }
    }
}

namespace Microsoft.AspNetCore.Http
{
    /// <summary>Files of a ring as responses.</summary>
    [SupportedOSPlatform("linux")]
    [SupportedOSPlatform("windows10.0.26100")]
    [SupportedOSPlatform("macos14.4")]
    public static class RingFileHttpResponseExtensions
    {
        /// <summary>
        /// Sends a part of a file that the application keeps open. A buffered one (<c>buffered: true</c>) leaves from the
        /// system's cache when it is there; otherwise it is read by a ring straight into the memory that is sent. Set
        /// <see cref="HttpResponse.ContentLength"/> first, as for any response whose length is known.
        /// </summary>
        /// <param name="response">The response.</param>
        /// <param name="file">The file, open for reading.</param>
        /// <param name="offset">The first byte to send.</param>
        /// <param name="count">How many; null, all up to the end of the file.</param>
        /// <param name="cancellationToken">Stops it; without one, the end of the request does.</param>
        public static Task SendFileAsync(this HttpResponse response, RingFile file, long offset = 0, long? count = null, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(response);
            ArgumentNullException.ThrowIfNull(file);
            ArgumentOutOfRangeException.ThrowIfNegative(offset);
            if (count is { } asked)
                ArgumentOutOfRangeException.ThrowIfNegative(asked, nameof(count));
            else
                ArgumentOutOfRangeException.ThrowIfGreaterThan(offset, file.Length);
            HttpContext context = response.HttpContext;
            IHttpResponseBodyFeature body = context.Features.GetRequiredFeature<IHttpResponseBodyFeature>();
            bool untilAborted = !cancellationToken.CanBeCanceled;
            return RingFiles.Send(context, body, new RingFileSource(file), offset, count ?? file.Length - offset, untilAborted ? context.RequestAborted : cancellationToken, untilAborted);
        }
    }
}
