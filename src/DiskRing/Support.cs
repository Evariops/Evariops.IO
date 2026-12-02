using System.Buffers;
using System.Runtime.InteropServices;

namespace DiskRing;

public sealed class IoRingException : IOException
{
    public IoRingException(int hresult, long offset)
        : base(Describe(hresult, offset))
    {
        HResult = hresult;
        Offset = offset;
    }

    /// <summary>File offset of the failed operation, or -1 for ring-level failures.</summary>
    public long Offset { get; }

    private static string Describe(int hresult, long offset)
    {
        string reason = Marshal.GetExceptionForHR(hresult)?.Message ?? "unknown error";
        return offset >= 0
            ? $"I/O ring operation at offset {offset} failed (0x{hresult:X8}): {reason}"
            : $"I/O ring call failed (0x{hresult:X8}): {reason}";
    }
}

/// <summary>Exposes a slot of native memory as <see cref="Memory{T}"/> (already pinned, Pin is free).</summary>
/// <summary>
/// Read-ahead memory of one sequential scan: a few large sector-aligned chunks, owned by the scan while it
/// runs. Scans do not use the ring's lease buffers, so a pool tuned for small random reads still scans in
/// large requests (measured with the default pool: 4.8 GB/s in 64 KiB requests, 9.7 GB/s and a fifth of the
/// CPU in 1 MiB requests).
/// </summary>
internal sealed unsafe class ScanWindow
{
    public const int DefaultChunk = 1 << 20;
    public const int MaxChunk = 8 << 20;
    private const int TargetBytes = 8 << 20;

    private byte* _memory;
    private readonly NativeMemoryManager?[] _managers;
    private readonly int[] _free;
    private int _freeCount;

    public ScanWindow(int chunkSize, int count)
    {
        ChunkSize = chunkSize;
        Count = count;
        _memory = (byte*)NativeMemory.AlignedAlloc((nuint)chunkSize * (nuint)count, 4096);
        _managers = new NativeMemoryManager?[count];
        _free = new int[count];
        for (int i = count - 1; i >= 0; i--)
            _free[_freeCount++] = i;
    }

    ~ScanWindow() => Free(); // a scan that was never disposed

    public int ChunkSize { get; }

    public int Count { get; }

    /// <summary>Requests in flight for a chunk size: about 8 MiB of read-ahead, between 4 and 32 requests.</summary>
    public static int DepthFor(int chunkSize) => Math.Clamp(TargetBytes / chunkSize, 4, 32);

    /// <summary>Chunks of a window: its depth, plus the chunk the consumer is looking at.</summary>
    public static int CountFor(int chunkSize) => DepthFor(chunkSize) + 1;

    public byte* Pointer(int slot) => _memory + (nint)slot * ChunkSize;

    public NativeMemoryManager Manager(int slot) => _managers[slot] ??= new NativeMemoryManager(Pointer(slot), ChunkSize);

    /// <summary>A free chunk, if any: chunks the consumer still holds are not free yet.</summary>
    public bool TryTake(out int slot)
    {
        lock (_free)
        {
            if (_freeCount == 0)
            {
                slot = -1;
                return false;
            }

            slot = _free[--_freeCount];
            return true;
        }
    }

    public void Return(int slot)
    {
        lock (_free)
            _free[_freeCount++] = slot;
    }

    public void Free()
    {
        byte* memory = _memory;
        _memory = null;
        if (memory is not null)
            NativeMemory.AlignedFree(memory);
        GC.SuppressFinalize(this);
    }
}

internal sealed unsafe class NativeMemoryManager(byte* pointer, int length) : MemoryManager<byte>
{
    public override Span<byte> GetSpan() => new(pointer, length);

    public override MemoryHandle Pin(int elementIndex = 0) => new(pointer + elementIndex);

    public override void Unpin()
    {
    }

    protected override void Dispose(bool disposing)
    {
    }
}
