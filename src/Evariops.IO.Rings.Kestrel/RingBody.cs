using System.IO.Pipelines;
using System.Runtime.Versioning;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// The body of a response, and its stream: the server's own, but for what leaves without a copy. Files are sent by
/// <see cref="RingFiles"/>. Memory written to the stream is sent from where it is, unless it is kept back for what comes next (<see cref="RingOutput.LeavesAtOnce"/>): the caller of a stream
/// leaves that memory alone until its write ends, and this one ends once the kernel took the bytes.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RingBody(HttpContext context, IHttpResponseBodyFeature body, RingPool? pool) : Stream, IHttpResponseBodyFeature
{
    public Task SendFileAsync(string path, long offset, long? count, CancellationToken cancellationToken = default)
    {
        if (RingFileSource.TryOpen(path, pool) is not { } source)
            return body.SendFileAsync(path, offset, count, cancellationToken);
        long length = source.Length;
        if (offset < 0 || offset > length || count < 0 || count > length - offset)
        {
            source.Dispose();
            return body.SendFileAsync(path, offset, count, cancellationToken); // it says what is wrong
        }

        return RingFiles.Send(context, body, source, offset, count ?? length - offset, cancellationToken);
    }

    // ---- Memory of the application ------------------------------------------------------------------------

    public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) =>
        buffer.Length >= RingOutput.LeavesAtOnce && !cancellationToken.IsCancellationRequested && DirectOutput(buffer.Length) is { } output
            ? Lend(output, buffer, cancellationToken)
            : body.Stream.WriteAsync(buffer, cancellationToken);

    /// <summary>The connection's output, for a piece that the response may hold: what is longer than announced is the server's to refuse, before the response begins.</summary>
    private RingOutput? DirectOutput(int length) =>
        context.Features.Get<IHttpRequestFeature>() is { } request && !HttpMethods.IsHead(request.Method) && context.Response.ContentLength >= length
            ? RingFiles.DirectOutput(context, request)
            : null;

    // Each await comes back to the context of the request: where there is one, .NET hands what wants none to the thread pool
    private async ValueTask Lend(RingOutput output, ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken)
    {
        await body.StartAsync(cancellationToken); // the memory of the response is the connection's from there on
        if (!output.TryWriteMemory(body.Writer, buffer))
        {
            await body.Stream.WriteAsync(buffer, cancellationToken);
            return;
        }

        bool isFlushed = false;
        try
        {
            await body.Writer.FlushAsync(cancellationToken);
            isFlushed = true;
        }
        finally
        {
            await output.EndLent(isFlushed);
        }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override IAsyncResult BeginWrite(byte[] buffer, int offset, int count, AsyncCallback? callback, object? state) =>
        TaskToAsyncResult.Begin(WriteAsync(buffer, offset, count, CancellationToken.None), callback, state);

    public override void EndWrite(IAsyncResult asyncResult) => TaskToAsyncResult.End(asyncResult);

    // ---- The server's own ---------------------------------------------------------------------------------

    /// <summary>A body that the application put in place of the server's keeps its own stream: its bytes go elsewhere first.</summary>
    public Stream Stream => ReferenceEquals(body, context.Features) ? this : body.Stream;

    public PipeWriter Writer => body.Writer;

    public void DisableBuffering() => body.DisableBuffering();

    public Task StartAsync(CancellationToken cancellationToken = default) => body.StartAsync(cancellationToken);

    public Task CompleteAsync() => body.CompleteAsync();

    public override void Write(byte[] buffer, int offset, int count) => body.Stream.Write(buffer, offset, count);

    public override void Flush() => body.Stream.Flush();

    public override Task FlushAsync(CancellationToken cancellationToken) => body.Stream.FlushAsync(cancellationToken);

    public override bool CanRead => body.Stream.CanRead;

    public override bool CanSeek => body.Stream.CanSeek;

    public override bool CanWrite => body.Stream.CanWrite;

    public override long Length => body.Stream.Length;

    public override long Position
    {
        get => body.Stream.Position;
        set => body.Stream.Position = value;
    }

    public override int Read(byte[] buffer, int offset, int count) => body.Stream.Read(buffer, offset, count);

    public override long Seek(long offset, SeekOrigin origin) => body.Stream.Seek(offset, origin);

    public override void SetLength(long value) => body.Stream.SetLength(value);
}
