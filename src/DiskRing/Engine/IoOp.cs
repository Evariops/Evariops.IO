using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Tasks.Sources;
using static DiskRing.Interop.Native;

namespace DiskRing;

internal enum OpKind : byte
{
    Read,
    Write,
    Flush,
    ReadScatter,
    WriteGather,
}

/// <summary>
/// One pooled I/O operation and its awaitable. Recycled once its result is read (or by its target), so a
/// steady stream of operations allocates nothing.
/// </summary>
internal sealed unsafe class IoOp : RingWorkItem, IValueTaskSource, IValueTaskSource<int>, IValueTaskSource<IoLease>, IThreadPoolWorkItem
{
    public readonly RingThread Ring;
    public RingCompletionCore Core;

    public OpKind Kind;
    public bool WantsBuffer;          // read into a slab buffer of the ring
    public RingFile? File;
    public long Offset;
    public int Length;
    public int Buffer = -1;           // slab buffer, -1 when the caller provides the memory
    public int Slot = -1;             // chunk of a scan window (the memory is then Address)
    public bool Direct;               // completed by a synchronous call on the ring thread (see RingThread.TryDirect)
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

    // scatter/gather: page addresses (pinned array, reused) and the pins that keep the pages in place
    private ulong[]? _segments;
    private MemoryHandle[]? _pagePins;
    private int _pinned;

    public IoOp(RingThread ring) => Ring = ring;

    public bool Succeeded => Result >= 0;

    /// <summary>Reads into chunk <paramref name="slot"/> of a scan window.</summary>
    public void UseChunk(ScanWindow window, int slot)
    {
        Slot = slot;
        Address = window.Pointer(slot);
    }

    /// <summary>
    /// Pins each 4 KiB page and points <see cref="Address"/> at their list: one address per page on Windows
    /// (FILE_SEGMENT_ELEMENT[]), one iovec (address, 4096) per page on Linux.
    /// </summary>
    public void SetPages(ReadOnlySpan<Memory<byte>> pages)
    {
        int stride = OperatingSystem.IsLinux() ? 2 : 1;
        if (_segments is null || _segments.Length < pages.Length * stride)
        {
            int capacity = Math.Max(16, (int)System.Numerics.BitOperations.RoundUpToPowerOf2((uint)pages.Length));
            _segments = GC.AllocateUninitializedArray<ulong>(capacity * stride, pinned: true);
            _pagePins = new MemoryHandle[capacity];
        }

        for (int i = 0; i < pages.Length; i++)
        {
            if (pages[i].Length != 4096)
                ThrowBadPage(i);
            MemoryHandle pin = pages[i].Pin();
            _pagePins![_pinned++] = pin;
            if (((nint)pin.Pointer & 4095) != 0)
                ThrowBadPage(i);
            _segments[i * stride] = (ulong)pin.Pointer;
            if (stride == 2)
                _segments[i * 2 + 1] = 4096;
        }

        Address = (byte*)Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(_segments));
    }

    private static void ThrowBadPage(int index) =>
        throw new ArgumentException($"Page {index} must be exactly 4096 bytes and 4 KiB-aligned (use RingMemory).");

    public void UnpinPages()
    {
        for (int i = 0; i < _pinned; i++)
        {
            _pagePins![i].Dispose();
            _pagePins[i] = default;
        }

        _pinned = 0;
    }

    /// <summary>An operation requested from outside the ring arrives here, on the ring thread.</summary>
    public override void Execute()
    {
        Note(Ev.Execute);
        if (!Ring.IsCurrent)
            throw new InvalidOperationException($"I/O operation of ring {Ring.Index} executed on ring {RingThread.Current?.Index}.");
        if (File is null)
            throw new InvalidOperationException($"A reset I/O operation was executed on ring {Ring.Index} (version {Core.Version}). Last reset:{Environment.NewLine}{LastReset}");
        Ring.IssuePosted(this);
    }

    // Diagnostics for lifetime bugs: DISKRING_TRACE_OPS=1 records where each operation was last reset, and
    // keeps a cheap history of its last 64 events (event, version, thread, in-flight id).
    internal static readonly bool TraceResets = Environment.GetEnvironmentVariable("DISKRING_TRACE_OPS") == "1";
    internal string? LastReset;

    internal enum Ev : byte { Rent = 1, Post, Execute, Start, Complete, OnCompleted, GetResult, Recycle, Pending }

    private readonly long[]? _history = TraceResets ? new long[64] : null;
    private int _historyCount;

    internal void Note(Ev e)
    {
        if (_history is null)
            return;
        int i = Interlocked.Increment(ref _historyCount) - 1;
        _history[i & 63] = (long)e | ((long)(ushort)Core.Version << 8) | ((long)(Environment.CurrentManagedThreadId & 0xFFFF) << 24)
            | ((long)(ushort)InflightId << 40) | ((long)(RingThread.Current?.Index ?? 0xFF) << 56);
    }

    internal string History()
    {
        if (_history is null)
            return "(set DISKRING_TRACE_OPS=1 for the history)";
        var lines = new System.Text.StringBuilder();
        int count = Volatile.Read(ref _historyCount);
        for (int i = Math.Max(0, count - 64); i < count; i++)
        {
            long h = _history[i & 63];
            lines.Append($"{Environment.NewLine}  #{i} {(Ev)(h & 0xFF)} v{(ushort)(h >> 8)} thread {(h >> 24) & 0xFFFF} id {(short)((h >> 40) & 0xFFFF)} ring {(h >> 56) & 0xFF}");
        }

        return lines.ToString();
    }

    /// <summary>Ring thread: the operation finished (or could not start).</summary>
    public void Complete(int hr, int bytes)
    {
        Note(Ev.Complete);
        if (Done)
            throw new InvalidOperationException($"I/O operation completed twice (ring {Ring.Index}, offset {Offset}).{History()}");
        Result = hr;
        Bytes = bytes;
        Done = true;
        Pin.Dispose();
        Pin = default;
        if (_pinned != 0)
            UnpinPages();
        if (CancellationToken.CanBeCanceled)
            Registration.Unregister();

        if (Target is { } target)
        {
            target.OnOpCompleted(this);
            return;
        }

        try
        {
            if (hr < 0)
                Core.SetException(ToException(), Ring, this);
            else
                Core.SetResult(Ring, this);
        }
        catch (InvalidOperationException e) when (TraceResets)
        {
            throw new InvalidOperationException(e.Message + History(), e);
        }
    }

    /// <summary>Thread pool: the awaiter's continuation, when the ring handed it over instead of running it inline.</summary>
    void IThreadPoolWorkItem.Execute()
    {
        Ring.NoteShedRun();
        Core.RunQueued();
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
        Slot = -1;
        Direct = false;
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

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        Note(Ev.OnCompleted);
        Core.OnCompleted(Ring, continuation, state, token, flags);
    }

    void IValueTaskSource.GetResult(short token)
    {
        Note(Ev.GetResult);
        Core.ValidateCompleted(token); // a pending operation must never be recycled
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
        Note(Ev.GetResult);
        Core.ValidateCompleted(token); // a pending operation must never be recycled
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
        Note(Ev.GetResult);
        Core.ValidateCompleted(token); // a pending operation must never be recycled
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
