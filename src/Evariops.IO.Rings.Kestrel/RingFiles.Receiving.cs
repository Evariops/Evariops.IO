using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.Versioning;
using Evariops.IO.Rings;
using Evariops.IO.Rings.Kestrel;

namespace Evariops.IO.Rings.Kestrel
{
    internal static partial class RingFiles
    {
        /// <summary>
        /// Writes what <paramref name="body"/> gives into a file, from where it was received. What comes during a write leaves
        /// with the next one, in one operation: the system writes each on a thread of its own, and costs less the fewer they are.
        /// </summary>
        public static async Task<long> Receive(PipeReader body, RingFile file, long offset, CancellationToken cancellationToken)
        {
            long at = offset;
            while (true)
            {
                ReadResult read = await body.ReadAsync(cancellationToken);
                ReadOnlySequence<byte> left = read.Buffer;
                try
                {
                    ThrowIfCanceled(read);
                    while (!left.IsEmpty)
                    {
                        int written = await file.WritePiecesAsync(at, left, cancellationToken);
                        at += written;
                        left = left.Slice(written);
                    }
                }
                finally
                {
                    body.AdvanceTo(left.Start);
                }

                if (read.IsCompleted)
                    return at - offset;
            }
        }

        /// <summary>The same for a file that bypasses the system's cache: by whole sectors, from memory that begins on one.</summary>
        public static async Task<long> ReceiveBySectors(PipeReader body, RingFile file, long offset, CancellationToken cancellationToken)
        {
            await using RingWriter writer = file.CreateWriter(offset, parallelism: 1, WriterBuffers, WriterBufferSize);
            while (true)
            {
                ReadResult read = await body.ReadAsync(cancellationToken);
                try
                {
                    ThrowIfCanceled(read);
                    foreach (ReadOnlyMemory<byte> piece in read.Buffer)
                        await writer.WriteAsync(piece, cancellationToken);
                }
                finally
                {
                    body.AdvanceTo(read.Buffer.End);
                }

                if (read.IsCompleted)
                    break;
            }

            await writer.CompleteAsync();
            return writer.Position - offset;
        }

        private const int WriterBuffers = 4, WriterBufferSize = 256 * 1024;

        private static void ThrowIfCanceled(ReadResult read)
        {
            if (read.IsCanceled)
                throw new OperationCanceledException("The read of the request's body was cancelled.");
        }
    }
}

namespace Microsoft.AspNetCore.Http
{
    /// <summary>Requests received into files of a ring.</summary>
    [SupportedOSPlatform("linux")]
    [SupportedOSPlatform("windows10.0.26100")]
    public static class RingFileHttpRequestExtensions
    {
        /// <summary>
        /// Writes the body of the request into a file, from the memory it was received in, and returns its length. The file
        /// grows as needed and is never cut: open one with <see cref="FileMode.Create"/> to keep nothing of an earlier content.
        /// A client that leaves before the end makes it fail, with the start of the body in the file. As with any write, the
        /// bytes are on the disk after <see cref="RingFile.FlushAsync(CancellationToken)"/>.
        /// </summary>
        /// <param name="request">The request, whose body nothing has read.</param>
        /// <param name="file">The file, open for writing: buffered (<c>buffered: true</c>), unless its content should bypass the system's cache.</param>
        /// <param name="offset">Where the body begins in the file: a multiple of <see cref="RingFile.Alignment"/> for one that is not buffered.</param>
        /// <param name="cancellationToken">Stops it.</param>
        public static Task<long> ReceiveFileAsync(this HttpRequest request, RingFile file, long offset = 0, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(request);
            ArgumentNullException.ThrowIfNull(file);
            ArgumentOutOfRangeException.ThrowIfNegative(offset);
            return file.Unbuffered ? RingFiles.ReceiveBySectors(request.BodyReader, file, offset, cancellationToken)
                : RingFiles.Receive(request.BodyReader, file, offset, cancellationToken);
        }
    }
}
