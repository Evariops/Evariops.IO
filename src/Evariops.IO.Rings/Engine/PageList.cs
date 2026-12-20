using System.Buffers;
using System.Numerics;

namespace Evariops.IO.Rings;

/// <summary>
/// The segment list of a scatter/gather operation and the pins that keep its pages in place. Made at the first
/// scatter/gather of an operation and kept with it: its pinned array is reused by the next ones.
/// </summary>
internal sealed class PageList
{
    private ulong[] _segments = [];
    private MemoryHandle[] _pins = [];
    private int _pinned;

    /// <summary>Entries in the segment list: one per page on Windows, one per run of contiguous pages on Linux.</summary>
    public int Count { get; private set; }

    /// <summary>The address of the segment list (allocated on the pinned heap: it never moves).</summary>
    public nint Address { get; private set; }

    /// <summary>
    /// Pins each 4 KiB page and lists them: one address per page on Windows (FILE_SEGMENT_ELEMENT[]); on Linux one
    /// iovec per run of pages that follow each other in memory (pages of one RingMemory block are one iovec, which
    /// also keeps the request under the device's segment limit).
    /// </summary>
    public void Set(ReadOnlySpan<Memory<byte>> pages)
    {
        bool linux = OperatingSystem.IsLinux();
        int stride = linux ? 2 : 1;
        if (_segments.Length < pages.Length * stride)
        {
            int capacity = Math.Max(16, (int)BitOperations.RoundUpToPowerOf2((uint)pages.Length));
            _segments = GC.AllocateUninitializedArray<ulong>(capacity * stride, pinned: true);
            _pins = new MemoryHandle[capacity];
        }

        ulong[] segments = _segments;
        int count = 0;
        for (int i = 0; i < pages.Length; i++)
        {
            if (pages[i].Length != 4096)
                ThrowBadPage(i);
            MemoryHandle pin = pages[i].Pin();
            _pins[_pinned++] = pin;
            if ((RawMemory.Address(ref pin) & 4095) != 0)
                ThrowBadPage(i);
            ulong address = (ulong)RawMemory.Address(ref pin);
            if (!linux)
            {
                segments[count++] = address;
            }
            else if (count > 0 && segments[count * 2 - 2] + segments[count * 2 - 1] == address)
            {
                segments[count * 2 - 1] += 4096; // contiguous with the previous run
            }
            else
            {
                segments[count * 2] = address;
                segments[count * 2 + 1] = 4096;
                count++;
            }
        }

        Count = count;
        Address = RawMemory.AddressOfPinned(segments);
    }

    /// <summary>Releases the pins (the operation completed, or could not be prepared).</summary>
    public void Unpin()
    {
        for (int i = 0; i < _pinned; i++)
        {
            _pins[i].Dispose();
            _pins[i] = default;
        }

        _pinned = 0;
        Count = 0;
        if (_pins.Length > KeptPages)
        {
            _segments = []; // after an unusually large scatter/gather: the next one allocates again
            _pins = [];
        }
    }

    /// <summary>Pages of segment list kept between operations (1 MiB of pages).</summary>
    private const int KeptPages = 256;

    private static void ThrowBadPage(int index) =>
        throw new ArgumentException($"Page {index} must be exactly 4096 bytes and 4 KiB-aligned (use RingMemory).");
}
