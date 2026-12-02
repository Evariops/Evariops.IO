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
