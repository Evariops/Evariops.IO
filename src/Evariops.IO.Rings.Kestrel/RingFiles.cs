using System.IO.Pipelines;
using System.Runtime.Versioning;
using Evariops.IO.Rings;
using Evariops.IO.Rings.Interop;
using Evariops.IO.Rings.Kestrel;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Kestrel
{
    /// <summary>
    /// Sends files as responses. A large piece that the system holds in its cache leaves from there: nobody reads it, and
    /// nobody copies it. Any other piece is read into the very memory that is sent: at once when it is cached, by a ring when
    /// a disk is to be waited for.
    /// </summary>
    [SupportedOSPlatform("linux")]
    [SupportedOSPlatform("windows10.0.26100")]
    internal static class RingFiles
    {
        /// <summary>From there on the kernel's calls to send pages cost less than to copy them (32 KiB: 7 % more; 64 KiB: 21 % less).</summary>
        private const int WorthSending = 48 * 1024;

        /// <summary>One look at the cache is good for that much: a slow peer takes its time, and the cache changes.</summary>
        private const int Piece = 1024 * 1024;

        /// <summary>What is read at once: a block of the connection (Block.Large).</summary>
        private const int ReadSize = 64 * 1024;

        /// <summary>The system reads ahead, and forgets, by about that much: one byte tells for the others.</summary>
        private const int Sample = 128 * 1024;

        /// <summary>Sends that part of <paramref name="source"/>, and disposes it.</summary>
        public static async Task Send(HttpContext context, IHttpResponseBodyFeature body, Source source, long offset, long count, CancellationToken cancellationToken)
        {
            using Source used = source;
            await body.StartAsync(cancellationToken); // the memory of the response is the connection's from there on
            if (count == 0 || HttpMethods.IsHead(context.Request.Method))
                return;

            PipeWriter writer = body.Writer;
            RingOutput? output = count >= WorthSending && source.IsCachedBySystem ? DirectOutput(context) : null;
            while (count > 0)
            {
                int length = (int)Math.Min(count, Piece);
                if (output is not null && OperatingSystem.IsLinux() && length >= WorthSending && IsCached(source, offset, length))
                {
                    if (!output.TryWriteFile(writer, source.Handle, offset, length))
                    {
                        output = null;
                        continue;
                    }
                }
                else
                {
                    length = await Read(writer, source, offset, (int)Math.Min(count, ReadSize), cancellationToken);
                }

                offset += length;
                count -= length;
                FlushResult flushed = await writer.FlushAsync(cancellationToken);
                if (flushed.IsCompleted)
                    return; // the peer is gone
            }
        }

        /// <summary>
        /// The connection's output, when the response's bytes go to it as they are written: HTTP/1.1, in clear, with a
        /// length (without one, the server writes the chunks' in between). What else may be in between, it finds by itself.
        /// </summary>
        private static RingOutput? DirectOutput(HttpContext context) =>
            OperatingSystem.IsLinux() && context.Response.ContentLength is not null
            && (HttpProtocol.IsHttp11(context.Request.Protocol) || HttpProtocol.IsHttp10(context.Request.Protocol))
            && context.Features.Get<ITlsConnectionFeature>() is null
                ? (context.Features.Get<IRingConnectionFeature>() as RingConnection)?.Direct
                : null;

        private static unsafe bool IsCached(Source source, long offset, int length)
        {
            byte seen;
            for (long at = offset, end = offset + length; at < end; at += Sample)
            {
                if (!source.TryReadCached((nint)(&seen), 1, at, out int read) || read == 0)
                    return false;
            }

            return source.TryReadCached((nint)(&seen), 1, offset + length - 1, out int last) && last == 1;
        }

        private static ValueTask<int> Read(PipeWriter writer, Source source, long offset, int length, CancellationToken cancellationToken)
        {
            // A file that bypasses the cache is read by whole sectors: into a block of its own, which begins on a page
            int alignment = source.Alignment;
            Memory<byte> memory = writer.GetMemory(alignment == 1 ? length : ReadSize);
            if (alignment == 1)
            {
                memory = memory[..length];
                int read = ReadCached(source, memory, offset);
                if (read > 0)
                {
                    writer.Advance(read);
                    return new ValueTask<int>(read);
                }

                if (read == 0)
                    return ValueTask.FromException<int>(Shorter(source));
            }

            return Wait(writer, source, memory, offset, length, cancellationToken);
        }

        private static unsafe int ReadCached(Source source, Memory<byte> memory, long offset)
        {
            fixed (byte* address = memory.Span)
                return source.TryReadCached((nint)address, memory.Length, offset, out int read) ? read : -1;
        }

        private static async ValueTask<int> Wait(PipeWriter writer, Source source, Memory<byte> memory, long offset, int length, CancellationToken cancellationToken)
        {
            RingFile file = source.File;
            int alignment = file.Alignment;
            int before = (int)(offset & (alignment - 1)); // read with it, and left out
            int read;
            if (alignment == 1)
            {
                read = await file.ReadAsync(offset, memory, cancellationToken);
            }
            else if (before == 0 && IsAligned(memory, alignment) && length <= (memory.Length & -alignment))
            {
                read = Math.Min(length, await file.ReadAsync(offset, memory[..((length + alignment - 1) & -alignment)], cancellationToken));
            }
            else
            {
                length = Math.Min(length, ReadSize - before);
                using IoLease lease = await file.ReadAsync(offset - before, (before + length + alignment - 1) & -alignment, cancellationToken);
                read = Math.Clamp(lease.Length - before, 0, length);
                lease.Memory.Slice(Math.Min(before, lease.Length), read).CopyTo(memory);
            }

            if (read == 0)
                throw Shorter(source);
            writer.Advance(read);
            return read;
        }

        private static unsafe bool IsAligned(Memory<byte> memory, int alignment)
        {
            using System.Buffers.MemoryHandle pinned = memory.Pin();
            return ((nint)pinned.Pointer & (alignment - 1)) == 0;
        }

        private static EndOfStreamException Shorter(Source source) => new($"'{source.Path}' ends before the bytes that were to be sent.");
    }

    /// <summary>A file to send: one that the application keeps open, or one opened for a response and closed after it.</summary>
    [SupportedOSPlatform("linux")]
    [SupportedOSPlatform("windows10.0.26100")]
    internal sealed class Source : IDisposable
    {
        private readonly RingPool? _pool;
        private readonly bool _isOurs;
        private RingFile? _file;
        public readonly SafeFileHandle Handle;
        public readonly string Path;
        public readonly int Alignment;

        public Source(RingFile file)
        {
            _file = file;
            Handle = file.Handle;
            Path = file.Path;
            Alignment = file.Alignment;
        }

        private Source(SafeFileHandle handle, string path, RingPool? pool)
        {
            Handle = handle;
            Path = path;
            Alignment = 1;
            _pool = pool;
            _isOurs = true;
        }

        /// <summary>Null when it cannot be opened: whoever asked says why better.</summary>
        [SupportedOSPlatform("linux")]
        public static Source? TryOpen(string path, RingPool? pool)
        {
            int descriptor = Linux.open(path, Linux.O_RDONLY | Linux.O_CLOEXEC, 0);
            return descriptor < 0 ? null : new Source(new SafeFileHandle(descriptor, ownsHandle: true), path, pool);
        }

        /// <summary>What reads it when a disk is to be waited for.</summary>
        public RingFile File => _file ??= new RingFile(Handle, Path, unbuffered: false, _pool);

        public bool IsCachedBySystem => Alignment == 1 && OperatingSystem.IsLinux();

        /// <summary>Reads what the system's cache holds: false when nothing of it is there. 0 bytes is the end of the file.</summary>
        public bool TryReadCached(nint address, int length, long offset, out int read)
        {
            read = 0;
            if (!OperatingSystem.IsLinux())
                return false;
            bool held = false;
            Handle.DangerousAddRef(ref held);
            read = (int)Linux.ReadCached((int)Handle.DangerousGetHandle(), address, length, offset);
            Handle.DangerousRelease();
            return read >= 0;
        }

        /// <summary>The pieces that wait to be sent keep it open for themselves.</summary>
        public void Dispose()
        {
            if (!_isOurs)
                return;
            _file?.Dispose();
            Handle.Dispose();
        }
    }

    /// <summary>The body of a response, whose files are sent by <see cref="RingFiles"/>; the rest is the server's.</summary>
    [SupportedOSPlatform("linux")]
    internal sealed class RingBody(HttpContext context, IHttpResponseBodyFeature body, RingPool? pool) : IHttpResponseBodyFeature
    {
        public Stream Stream => body.Stream;

        public PipeWriter Writer => body.Writer;

        public void DisableBuffering() => body.DisableBuffering();

        public Task StartAsync(CancellationToken cancellationToken = default) => body.StartAsync(cancellationToken);

        public Task CompleteAsync() => body.CompleteAsync();

        public Task SendFileAsync(string path, long offset, long? count, CancellationToken cancellationToken = default)
        {
            if (Source.TryOpen(path, pool) is not { } source)
                return body.SendFileAsync(path, offset, count, cancellationToken);
            long length = -1;
            try
            {
                length = RandomAccess.GetLength(source.Handle);
            }
            catch (Exception e) when (e is IOException or NotSupportedException or UnauthorizedAccessException)
            {
                // Not a file with a length: the server's way
            }

            if (length < 0 || offset < 0 || offset > length || count < 0 || count > length - offset)
            {
                source.Dispose();
                return body.SendFileAsync(path, offset, count, cancellationToken); // it says what is wrong
            }

            return RingFiles.Send(context, body, source, offset, count ?? length - offset, cancellationToken);
        }
    }
}

namespace Microsoft.AspNetCore.Builder
{
    /// <summary>Files sent by the rings.</summary>
    public static class RingFilesApplicationBuilderExtensions
    {
        /// <summary>
        /// The files that what follows sends (<c>UseStaticFiles</c>, <c>Results.File</c>, <c>SendFileAsync</c>) leave from the
        /// system's cache when they are there and large, without a copy, and are read into the memory that is sent otherwise,
        /// by a ring when a disk is to be waited for. Put it before <c>UseStaticFiles</c>, and before what changes the
        /// responses (compression). It does nothing but on Linux.
        /// </summary>
        /// <param name="app">The application.</param>
        public static IApplicationBuilder UseRingFiles(this IApplicationBuilder app)
        {
            ArgumentNullException.ThrowIfNull(app);
            if (!OperatingSystem.IsLinux())
                return app;
            RingPool? pool = app.ApplicationServices.GetService<IOptions<RingTransportOptions>>()?.Value.Pool;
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
            Task sent = RingFiles.Send(context, body, new Source(file), offset, count ?? file.Length - offset, cancellationToken.CanBeCanceled ? cancellationToken : context.RequestAborted);
            return cancellationToken.CanBeCanceled || sent.IsCompletedSuccessfully ? sent : UntilAborted(sent);
        }

        /// <summary>As the framework's own: a peer that leaves is no error of the application.</summary>
        private static async Task UntilAborted(Task sent)
        {
            try
            {
                await sent;
            }
            catch (OperationCanceledException)
            {
            }
        }
    }
}
