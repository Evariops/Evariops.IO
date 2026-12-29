using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// The buffers that a port of UDP receives into. Each takes one datagram, or as many as the kernel puts together: it has room for the largest, and the pages that nothing is
/// written to cost nothing. They are read as soon as they come, and go back at once: a few are enough.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed unsafe class DatagramBuffers
{
    /// <summary>What the kernel puts before the bytes: how much there is of each, the client's address, and what else it has to say.</summary>
    public const int NameLength = 32, ControlLength = 128, Head = 16 + NameLength + ControlLength;

    private const int Entries = 32, Size = Head + 65_536; // a power of 2; and no datagram is larger, nor are those that come together

    private readonly UringEngine _uring;
    private readonly io_uring_buf* _entries;
    private readonly nint _memory;
    private readonly byte[] _keeps = GC.AllocateUninitializedArray<byte>(Entries * Size, pinned: true);
    private ushort _tail;

    private DatagramBuffers(UringEngine uring, ushort group, nint entries)
    {
        (_uring, Group, _memory) = (uring, group, RawMemory.AddressOfPinned(_keeps));
        _entries = (io_uring_buf*)entries;
        for (int i = 0; i < Entries; i++)
            Lend(i);
    }

    public ushort Group { get; }

    /// <summary>Ring thread: null when the kernel refuses, and why.</summary>
    public static DatagramBuffers? Create(UringEngine uring, out string? refusal)
    {
        refusal = null;
        nuint page = (nuint)Environment.SystemPageSize;
        nint entries = RawMemory.AlignedAlloc(page, page);
        RawMemory.Clear(entries, page);
        ushort group = uring.NextGroup();
        if (uring.RegisterReceiveBuffers(entries, Entries, incremental: false, group))
            return new DatagramBuffers(uring, group, entries);
        refusal = Linux.ErrorMessage(Marshal.GetLastPInvokeError());
        RawMemory.AlignedFree(entries);
        return null;
    }

    public nint AddressOf(int buffer) => _memory + buffer * Size;

    /// <summary>Ring thread: the kernel may write there again.</summary>
    public void Lend(int buffer)
    {
        io_uring_buf* entry = &_entries[_tail & (Entries - 1)];
        entry->addr = (ulong)AddressOf(buffer); // field by field: the tail lives in the first entry
        entry->len = Size;
        entry->bid = (ushort)buffer;
        Volatile.Write(ref _entries->tail, ++_tail);
    }

    /// <summary>Ring thread, once the kernel receives no more.</summary>
    public void Free()
    {
        _uring.UnregisterReceiveBuffers(Group);
        RawMemory.AlignedFree((nint)_entries);
    }
}
