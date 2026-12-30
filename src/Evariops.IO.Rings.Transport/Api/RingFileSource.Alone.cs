using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Transport;

/// <summary>What a server of one's own does with it. Kestrel's library has it for itself.</summary>
public sealed partial class RingFileSource
{
    /// <summary>
    /// Writes the next piece of a part of the file to a connection, after what was written before, and tells its length. It leaves with the next flush of <see cref="IRingConnection"/>'s output, which is to follow
    /// each piece: that is what waits for a peer that takes its time.
    /// </summary>
    /// <remarks>
    /// Only for bytes that the peer is to get as they are in the file: neither encrypted nor cut in frames. A file that is written to while it is sent arrives as a mix of both contents, and one that becomes shorter
    /// ends the connection, which its peer sees reset: files are to be replaced, by renaming another. This may be disposed before the piece has left.
    /// </remarks>
    /// <param name="connection">The connection.</param>
    /// <param name="offset">The first byte of what is left to send.</param>
    /// <param name="count">How many are left to send, all pieces together: 1 at least.</param>
    /// <param name="most">The longest piece: 1 MiB at the most. A server that bounds the time that a flush takes has slow clients take shorter ones; from 48 KiB on they leave without a copy.</param>
    /// <param name="cancellationToken">Gives up the wait for the disk.</param>
    /// <returns>The length of the piece: 1 byte at least.</returns>
    /// <exception cref="EndOfStreamException">The file ends before: it is shorter than it was.</exception>
    [SupportedOSPlatform("linux")]
    public ValueTask<int> WriteAsync(IRingConnection connection, long offset, long count, int most = Piece, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(most);
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<int>(cancellationToken);
        Direct = (connection as RingConnection)?.Direct;
        ValueTask<int> writing = Write(connection.Output, offset, count, Math.Min(most, Piece), cancellationToken);
        if (!writing.IsCompletedSuccessfully)
            return writing; // what comes next is asked for already
        int length = writing.Result;
        ReadAhead(offset + length, count - length);
        return new ValueTask<int>(length);
    }
}
