using System.IO.Pipelines;
using System.Net;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// A connection on a ring. What it receives is read where the kernel put it, and what is written is sent by the ring, or by the thread that flushes when it
/// is another. Its code is resumed on the ring when it can be: it does not block there. A peer that resets it is read as one that closes it.
/// </summary>
/// <remarks>
/// Disposing it sends what was written, then ends both sides. That lasts as long as the peer goes on taking what is left; one that takes nothing any more is cut after
/// <see cref="RingTransportOptions.CloseTimeout"/>, and <see cref="Abort"/> ends it at once.
/// </remarks>
public interface IRingConnection : IDuplexPipe, IAsyncDisposable
{
    /// <summary>The address of this side; null once the peer is gone.</summary>
    IPEndPoint? LocalAddress { get; }

    /// <summary>The address of the peer; null once it is gone, unless it was asked for before.</summary>
    IPEndPoint? RemoteAddress { get; }

    /// <summary>
    /// The bytes that the peer has acknowledged so far, by what the kernel knows; null once the connection is over. While a flush waits, they grow for a peer that is slow, and not for one that takes nothing: that is
    /// how a server tells whom to cut. They may be read on any thread. Each time asks the kernel: now and then, and not for each response.
    /// </summary>
    /// <remarks>
    /// The peer's kernel acknowledges what it has room for, before its application reads it. One whose application reads slowly makes room by large steps, of half its buffer: some hundreds of kilobytes may be read
    /// between two of them.
    /// </remarks>
    long? BytesAcknowledged { get; }

    /// <summary>Cancelled once nothing more is received: the peer ended its side or left, or the connection was cut.</summary>
    CancellationToken Closed { get; }

    /// <summary>
    /// Sends memory from where it is, without a copy, after what was written to <see cref="IDuplexPipe.Output"/> and with it: a head written there leaves in the same call. Below
    /// 128 KiB a copy costs less, and it is copied.
    /// </summary>
    /// <remarks>
    /// The memory is left alone until this ends, as for any write that is awaited. This ends once nobody reads that memory any more, and never before, however the connection ends meanwhile: it can be
    /// filled again at once. It is a flush: nothing else is written until then, and <see cref="PipeWriter.CancelPendingFlush"/> does not shorten it.
    /// </remarks>
    /// <param name="memory">What is sent.</param>
    /// <param name="cancellationToken">Gives the write up. Its peer has a part of it by then, and would take what comes next for the rest: the connection is cut.</param>
    /// <returns>What a flush gives (<see cref="FlushResult.IsCompleted"/>: the connection has ended).</returns>
    ValueTask<FlushResult> WriteLentAsync(ReadOnlyMemory<byte> memory, CancellationToken cancellationToken = default);

    /// <summary>The same for several pieces, that leave one behind the other: frames, each with its head. They are copied if they have less than 128 KiB together, or less than 4 KiB each as a mean.</summary>
    /// <param name="pieces">What is sent. The pieces themselves are left alone until this ends, and not this list of them.</param>
    /// <param name="cancellationToken">Gives the write up, and cuts the connection.</param>
    /// <returns>What a flush gives (<see cref="FlushResult.IsCompleted"/>: the connection has ended).</returns>
    /// <inheritdoc cref="WriteLentAsync(ReadOnlyMemory{byte}, CancellationToken)" path="/remarks"/>
    ValueTask<FlushResult> WriteLentAsync(ReadOnlySpan<ReadOnlyMemory<byte>> pieces, CancellationToken cancellationToken = default);

    /// <summary>
    /// Ends this side, and this side only: what was written is sent, then the peer is told that nothing more comes. What it still sends is to be
    /// read, up to its end, before the connection is disposed, or the connection is to be cut (<see cref="Abort"/>). A socket that is closed on bytes that nobody read resets the
    /// connection, and its peer may lose what it has not read yet.
    /// </summary>
    void EndSending();

    /// <summary>Cuts the connection, from any thread: its peer sees a reset, and who reads it here an <see cref="OperationCanceledException"/>.</summary>
    /// <param name="reason">The message of that exception.</param>
    void Abort(string reason);
}
