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

    /// <summary>
    /// The bytes that the peer has sent and that came so far, by what the kernel knows, read here or not yet; null once the connection is over. While a read waits (<see cref="ReadIntoAsync"/>, which says nothing before
    /// all of it came, or one of <see cref="IDuplexPipe.Input"/>), they grow for a peer that is slow, and not for one that sends nothing: that is how a server tells whom to cut. They may be read on any thread. Each time
    /// asks the kernel: now and then, and not for each request.
    /// </summary>
    /// <remarks>
    /// A server that reads nothing for a while makes its peer wait once the kernel has no more room: they stop growing then, and the peer is not to blame. The kernel may count the end of what it sends for one more.
    /// </remarks>
    long? BytesReceived { get; }

    /// <summary>
    /// A moment (<see cref="System.Diagnostics.Stopwatch.GetTimestamp"/>) by which all that can be read now had come, as had what its ring took in with it for other connections. What a server finds out after that
    /// moment was so while each of these peers waited for its answer: whether a file has changed, for instance, is asked once for all of them, and none gets what was no longer true when it asked.
    /// </summary>
    long CameBefore { get; }

    /// <summary>Cancelled once nothing more is received: the peer ended its side or left, or the connection was cut.</summary>
    CancellationToken Closed { get; }

    /// <summary>
    /// Fills memory with what the peer sends. What comes from now on, however short, the kernel writes there: nothing is copied but what had come before this was called. For a body whose length is known. What
    /// comes behind it is read from <see cref="IDuplexPipe.Input"/>, as before, where the kernel wrote it.
    /// </summary>
    /// <remarks>
    /// The memory is left alone until this ends, as for any read that is awaited. This ends once nobody writes there any more, and never before, however the connection ends meanwhile. It is a read: nothing else is read until then,
    /// what the last one gave was let go (<see cref="PipeReader.AdvanceTo(SequencePosition)"/>), and <see cref="PipeReader.CancelPendingRead"/> does not shorten it.
    /// </remarks>
    /// <param name="destination">Where the bytes go.</param>
    /// <param name="cancellationToken">Gives the read up. Nothing is lost by that: what had come is read again, by the next read.</param>
    /// <returns>The length of <paramref name="destination"/>; less if the peer ended its side before that, or left.</returns>
    ValueTask<int> ReadIntoAsync(Memory<byte> destination, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends memory from where it is, without a copy, however short it is, after what was written to <see cref="IDuplexPipe.Output"/> and with it: a head written there leaves in the same call.
    /// </summary>
    /// <remarks>
    /// The memory is left alone until this ends, as for any write that is awaited. This ends once nobody reads that memory any more, and never before, however the connection ends meanwhile: it can be
    /// filled again at once. It is a flush: nothing else is written until then, and <see cref="PipeWriter.CancelPendingFlush"/> does not shorten it. Many short answers that are to leave together are best made in
    /// the memory of <see cref="IDuplexPipe.Output"/>, which is sent from where it is as well.
    /// </remarks>
    /// <param name="memory">What is sent.</param>
    /// <param name="cancellationToken">Gives the write up. Its peer has a part of it by then, and would take what comes next for the rest: the connection is cut.</param>
    /// <returns>What a flush gives (<see cref="FlushResult.IsCompleted"/>: the connection has ended).</returns>
    ValueTask<FlushResult> WriteLentAsync(ReadOnlyMemory<byte> memory, CancellationToken cancellationToken = default);

    /// <summary>The same for several pieces, that leave one behind the other: frames, each with its head. A call to the kernel takes a thousand of them.</summary>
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
