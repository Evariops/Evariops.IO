using System.Buffers;
using System.Threading.Tasks.Sources;
using static DiskRing.Interop.Native;

namespace DiskRing;

internal enum OpKind : byte
{
    Read,
    Write,
    Flush,
}

/// <summary>
/// One pooled I/O operation and its awaitable. Recycled once its result is read (or by its target), so a
/// steady stream of operations allocates nothing.
/// </summary>
internal sealed unsafe class IoOp : RingWorkItem, IValueTaskSource, IValueTaskSource<int>, IValueTaskSource<IoLease>
{
    public readonly RingThread Ring;
    public RingCompletionCore Core;

    public OpKind Kind;
    public bool WantsBuffer;          // read into a slab buffer of the ring
    public RingFile? File;
    public long Offset;
    public int Length;
    public int Buffer = -1;           // slab buffer, -1 when the caller provides the memory
    public byte* Address;             // caller memory when Buffer == -1
    public MemoryHandle Pin;
    public bool WriteThrough;
    public int FlushMode;
    public bool AfterPreceding;
    public IOpTarget? Target;
    public int Tag;
    public int Result;                // HRESULT
    public int Bytes;
    public bool Done;
    public int InflightId = -1;
    public CancellationToken CancellationToken;
    public CancellationTokenRegistration Registration;

    public IoOp(RingThread ring) => Ring = ring;

    public bool Succeeded => Result >= 0;

    /// <summary>An operation requested from outside the ring arrives here, on the ring thread.</summary>
    public override void Execute() => Ring.Issue(this);

    /// <summary>Ring thread: the operation finished (or could not start).</summary>
    public void Complete(int hr, int bytes)
    {
        Result = hr;
        Bytes = bytes;
        Done = true;
        Pin.Dispose();
        Pin = default;
        if (CancellationToken.CanBeCanceled)
            Registration.Unregister();

        if (Target is { } target)
        {
            target.OnOpCompleted(this);
            return;
        }

        if (hr < 0)
            Core.SetException(ToException());
        else
            Core.SetResult();
    }

    public Exception ToException()
    {
        if (Result == HRESULT_OPERATION_ABORTED && CancellationToken.IsCancellationRequested)
            return new OperationCanceledException(CancellationToken);
        return new IoRingException(Result, Offset);
    }

    /// <summary>Clears the operation before it goes back to a pool.</summary>
    public void Reset()
    {
        File = null;
        Target = null;
        Buffer = -1;
        Address = null;
        WantsBuffer = false;
        WriteThrough = false;
        AfterPreceding = false;
        Done = false;
        Result = 0;
        Bytes = 0;
        Tag = 0;
        CancellationToken = default;
        Registration = default;
        Core.Reset();
    }

    public void RequestCancel() => Ring.Post(new CancelItem(this, Core.Version));

    // ---- IValueTaskSource -----------------------------------------------------------------------

    public ValueTaskSourceStatus GetStatus(short token) => Core.GetStatus(token);

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        Core.OnCompleted(Ring, continuation, state, token, flags);

    void IValueTaskSource.GetResult(short token)
    {
        Core.Validate(token);
        try
        {
            Core.ThrowIfFailed();
        }
        finally
        {
            Ring.Recycle(this);
        }
    }

    int IValueTaskSource<int>.GetResult(short token)
    {
        Core.Validate(token);
        try
        {
            Core.ThrowIfFailed();
            return Bytes;
        }
        finally
        {
            Ring.Recycle(this);
        }
    }

    IoLease IValueTaskSource<IoLease>.GetResult(short token)
    {
        Core.Validate(token);
        int buffer = Buffer;
        Buffer = -1;
        try
        {
            if (!Succeeded && buffer >= 0)
                Ring.ReleaseBuffer(buffer);
            Core.ThrowIfFailed();
            return new IoLease(Ring, buffer, Offset, Bytes);
        }
        finally
        {
            Ring.Recycle(this);
        }
    }

    private sealed class CancelItem(IoOp op, short version) : RingWorkItem
    {
        public override void Execute() => op.Ring.Cancel(op, version);
    }
}
