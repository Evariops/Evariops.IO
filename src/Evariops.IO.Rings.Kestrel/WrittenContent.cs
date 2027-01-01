using System.Net;
using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// A content that the application writes, or a part of it (JSON: its converters and its properties), as .NET's code sends it: in the middle of a call, and perhaps after a wait (a
/// connection to make, a redirection, the server's word to go on). The application's code then has the context of its request, which tells the ring if it blocks. What is
/// around it stays in the request after the call, and reads as it does.
/// </summary>
[SupportedOSPlatform("linux")]
internal static class WrittenContent
{
    /// <summary>Whether .NET sends it by itself, from memory that it was given; or whether it is already one of those made here, for a request that is sent again.</summary>
    public static bool IsDotNets(HttpContent? content) =>
        content is null || content.GetType() is var type
        && (type == typeof(StringContent) || type == typeof(ByteArrayContent) || type == typeof(ReadOnlyMemoryContent) || type == typeof(FormUrlEncodedContent)
            || type == typeof(Any) || type == typeof(Whole));

    /// <summary>
    /// Over HTTP/2, .NET lets an answer come before the end of a content, unless it is of one of its own classes: what is around one of those is of one too.
    /// </summary>
    public static HttpContent Around(HttpContent content) =>
        content is ByteArrayContent or StreamContent or MultipartContent or ReadOnlyMemoryContent ? new Whole(content) : new Any(content);

    private static void CopyHeaders(HttpContent from, HttpContent to)
    {
        if (from.GetType() == typeof(System.Net.Http.Json.JsonContent) && from.Headers is { NonValidated.Count: 1, ContentType: { } type })
        {
            to.Headers.ContentType = type; // as it is: nothing to write, nor to read again
            return;
        }

        foreach (var header in from.Headers.NonValidated)
        {
            if (header.Value.Count == 1)
                to.Headers.TryAddWithoutValidation(header.Key, header.Value.ToString());
            else
                to.Headers.TryAddWithoutValidation(header.Key, header.Value);
        }
    }

    private static Task Write(HttpContent content, Stream stream, TransportContext? context, CancellationToken cancellationToken) =>
        RingRequestContext.InTheApplication(static s => s.content.CopyToAsync(s.stream, s.context, s.cancellationToken), (content, stream, context, cancellationToken));

    private static bool Measure(HttpContent content, out long length)
    {
        long? known = RingRequestContext.InTheApplication(static content => content.Headers.ContentLength, content);
        length = known ?? 0;
        return known is not null;
    }

    private sealed class Any : HttpContent
    {
        private readonly HttpContent _content;

        public Any(HttpContent content) => CopyHeaders(_content = content, this);

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) => Write(_content, stream, context, CancellationToken.None);

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context, CancellationToken cancellationToken) => Write(_content, stream, context, cancellationToken);

        protected override Task<Stream> CreateContentReadStreamAsync(CancellationToken cancellationToken) => _content.ReadAsStreamAsync(cancellationToken);

        protected override bool TryComputeLength(out long length) => Measure(_content, out length);

        protected override void Dispose(bool disposing)
        {
            if (disposing)
                _content.Dispose();
            base.Dispose(disposing);
        }
    }

    private sealed class Whole : ByteArrayContent
    {
        private readonly HttpContent _content;

        public Whole(HttpContent content)
            : base([]) => CopyHeaders(_content = content, this);

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) => Write(_content, stream, context, CancellationToken.None);

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context, CancellationToken cancellationToken) => Write(_content, stream, context, cancellationToken);

        protected override Task<Stream> CreateContentReadStreamAsync(CancellationToken cancellationToken) => _content.ReadAsStreamAsync(cancellationToken);

        protected override bool TryComputeLength(out long length) => Measure(_content, out length);

        protected override void Dispose(bool disposing)
        {
            if (disposing)
                _content.Dispose();
            base.Dispose(disposing);
        }
    }
}
