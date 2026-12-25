using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Runtime.Versioning;
using Microsoft.AspNetCore.Connections;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// A connection that a request made, as the client that speaks over it wants it: a stream, with one reader and one writer
/// at a time, which another thread may close under both. It is how <see cref="HttpClient"/> gives a call up.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class RingStream(RingConnection connection) : Stream
{
    /// <summary>What was written before the stream is closed is still sent, to a peer that takes it within this time.</summary>
    private static readonly TimeSpan s_lingers = TimeSpan.FromSeconds(5);

    // Each direction belongs to whoever is at work there. If the stream is closed meanwhile, that one ends its direction as
    // it leaves; otherwise the one that closes does
    private const int Free = 0, Busy = 1, Closed = 2;
    private int _reader, _writer;

    private readonly PipeReader _input = connection.Input;
    private readonly PipeWriter _output = connection.Output;

    private static void Enter(ref int side, string what)
    {
        int seen = Interlocked.CompareExchange(ref side, Busy, Free);
        if (seen == Free)
            return;
        ObjectDisposedException.ThrowIf(seen == Closed, typeof(RingStream));
        throw new InvalidOperationException($"Concurrent {what} are not supported.");
    }

    /// <summary>False when the stream was closed meanwhile: the direction is to be ended here.</summary>
    private static bool Leave(ref int side) => Interlocked.CompareExchange(ref side, Free, Busy) == Busy;

    // ---- Reading ------------------------------------------------------------------------------------------

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Enter(ref _reader, "reads");
        int count = 0;
        try
        {
            if (!_input.TryRead(out ReadResult read))
                read = await _input.ReadAsync(cancellationToken).ConfigureAwait(false);
            ReadOnlySequence<byte> bytes = read.Buffer;
            if (bytes.Length > buffer.Length)
                bytes = bytes.Slice(0, buffer.Length); // none, for one that only waits for bytes: they stay
            count = (int)bytes.Length;
            bytes.CopyTo(buffer.Span);
            _input.AdvanceTo(bytes.End);
        }
        catch (ConnectionAbortedException e)
        {
            throw new IOException(e.Message, e); // that one says "cancelled", to HttpClient: nobody cancelled anything
        }
        finally
        {
            if (!Leave(ref _reader))
            {
                _input.Complete();
                ThrowClosed();
            }
        }

        return count;
    }

    // ---- Writing ------------------------------------------------------------------------------------------

    /// <summary>Ends once the bytes are the connection's to send, and fewer than its limit wait to be.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Enter(ref _writer, "writes");
        try
        {
            FlushResult flushed = buffer.Length >= RingOutput.WorthLending
                ? (await connection.Direct.WriteLent(_output, buffer, cancellationToken).ConfigureAwait(false))!.Value
                : await _output.WriteAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (flushed.IsCompleted)
                throw new IOException(connection.Reason?.Message ?? "The connection ended.", connection.Reason);
        }
        finally
        {
            if (!Leave(ref _writer))
            {
                _output.Complete();
                ThrowClosed();
            }
        }
    }

    public override void Flush()
    {
    }

    public override Task FlushAsync(CancellationToken cancellationToken) =>
        cancellationToken.IsCancellationRequested ? Task.FromCanceled(cancellationToken) : Task.CompletedTask;

    private static void ThrowClosed() => throw new IOException("The connection was closed meanwhile.");

    // ---- The end ------------------------------------------------------------------------------------------

    /// <summary>A client that forgets the stream: its connection would live for as long as its peer wants, for the ring knows it.</summary>
    ~RingStream() => Dispose(disposing: false);

    protected override void Dispose(bool disposing)
    {
        int writer = Interlocked.Exchange(ref _writer, Closed);
        if (!disposing || writer == Busy) // what the peer got is not the whole of it: it must see that
            connection.Abort(new ConnectionAbortedException("The call was given up."));
        switch (Interlocked.Exchange(ref _reader, Closed))
        {
            case Free:
                _input.Complete();
                break;
            case Busy:
                _input.CancelPendingRead();
                break;
        }

        if (writer != Free)
            return;
        _output.Complete();
        if (disposing && !Ended.IsCompleted)
            _ = CutLater();
    }

    private Task Ended => ((IRingConnectionFeature)connection).Ended;

    private async Task CutLater()
    {
        try
        {
            await Ended.WaitAsync(s_lingers).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            connection.Abort(new ConnectionAbortedException("The peer did not take what was left to send."));
        }
    }

    // ---- The rest of a stream -------------------------------------------------------------------------------

    public override bool CanRead => Volatile.Read(ref _reader) != Closed;

    public override bool CanWrite => Volatile.Read(ref _writer) != Closed;

    public override bool CanSeek => false;

    public override long Length => throw new NotSupportedException();

    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        ValidateBufferArguments(buffer, offset, count);
        return WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();
    }

    public override int Read(byte[] buffer, int offset, int count) => Wait(ReadAsync(buffer, offset, count, CancellationToken.None));

    public override void Write(byte[] buffer, int offset, int count) => Wait(Waited(WriteAsync(buffer, offset, count, CancellationToken.None)));

    private static async Task<bool> Waited(Task task)
    {
        await task.ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// The application reads an answer without await. On the connection's own ring, the ring must be told of the wait, which is
    /// for bytes that it receives (<see cref="RingRequestContext"/>): code that left its request's context would hold it for good.
    /// </summary>
    private T Wait<T>(Task<T> task)
    {
        SynchronizationContext? outer = SynchronizationContext.Current;
        if (task.IsCompleted || !connection.Ring.IsCurrent || outer is RingRequestContext)
            return task.GetAwaiter().GetResult();
        SynchronizationContext.SetSynchronizationContext(connection.Ring.RequestContext);
        try
        {
            return task.GetAwaiter().GetResult();
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(outer);
        }
    }
}
