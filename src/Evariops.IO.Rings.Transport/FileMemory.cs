using System.Buffers;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// Stands for the bytes of a file that nobody reads: the server gets it from its transport in place of memory, says how much
/// of it was written, and hands it back (<see cref="RingOutput.TryWriteFile"/>). There is nothing behind it.
/// </summary>
internal sealed class FileMemory : MemoryManager<byte>
{
    private static readonly FileMemory s_instance = new();

    public static Memory<byte> OfLength(int length) => s_instance.CreateMemory(length);

    public static bool Is(Memory<byte> memory) => MemoryMarshal.TryGetMemoryManager<byte, FileMemory>(memory, out _);

    public override Span<byte> GetSpan() => throw new InvalidOperationException("These bytes are in a file: nobody read them.");

    public override MemoryHandle Pin(int elementIndex = 0) => throw new InvalidOperationException("These bytes are in a file: nobody read them.");

    public override void Unpin()
    {
    }

    protected override void Dispose(bool disposing)
    {
    }
}
