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

        if (linux && count > MaxSegments)
            ThrowTooManySegments(count);
        Count = count;
        Address = RawMemory.AddressOfPinned(segments);
    }

    /// <summary>
    /// Linux: pins the pieces of a sequence, of any length and place, and lists them, one iovec per run that is contiguous.
    /// Returns the bytes listed: not all of them when they make more runs than one operation carries.
    /// </summary>
    public int Set(in ReadOnlySequence<byte> pieces)
    {
        int count = 0, bytes = 0;
        foreach (ReadOnlyMemory<byte> piece in pieces)
        {
            if (piece.IsEmpty)
                continue;
            if (piece.Length > int.MaxValue - bytes)
                break;
            if (_pinned == _pins.Length)
                GrowPieces();
            MemoryHandle pin = piece.Pin();
            _pins[_pinned++] = pin;
            ulong address = (ulong)RawMemory.Address(ref pin);
            if (count > 0 && _segments[count * 2 - 2] + _segments[count * 2 - 1] == address)
            {
                _segments[count * 2 - 1] += (ulong)piece.Length;
            }
            else
            {
                if (count == MaxSegments)
                    break;
                _segments[count * 2] = address;
                _segments[count * 2 + 1] = (ulong)piece.Length;
                count++;
            }

            bytes += piece.Length;
        }

        Count = count;
        Address = RawMemory.AddressOfPinned(_segments);
        return bytes;
    }

    private void GrowPieces()
    {
        int capacity = Math.Max(16, _pins.Length * 2);
        ulong[] segments = GC.AllocateUninitializedArray<ulong>(capacity * 2, pinned: true);
        _segments.CopyTo(segments);
        _segments = segments;
        Array.Resize(ref _pins, capacity);
    }

    /// <summary>
    /// Drops the first <paramref name="bytes"/>, written already, or fewer: on Windows an entry is a whole page, and the one
    /// that was written in part is written again. <see cref="Address"/> is then what is left. Returns the bytes dropped.
    /// </summary>
    public int Skip(int bytes)
    {
        if (!OperatingSystem.IsLinux())
        {
            int pages = bytes / 4096;
            Count -= pages;
            Address += pages * sizeof(ulong);
            return pages * 4096;
        }

        int dropped = bytes;
        ulong[] segments = _segments;
        int first = (int)(Address - RawMemory.AddressOfPinned(segments)) / 16;
        while ((ulong)bytes >= segments[first * 2 + 1])
        {
            bytes -= (int)segments[first * 2 + 1];
            first++;
            Count--;
        }

        segments[first * 2] += (ulong)bytes;
        segments[first * 2 + 1] -= (ulong)bytes;
        Address = RawMemory.AddressOfPinned(segments) + first * 16;
        return dropped;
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

    /// <summary>Runs of contiguous pages in one operation (UIO_MAXIOV): the kernel refuses more with a bare EINVAL.</summary>
    private const int MaxSegments = 1024;

    private static void ThrowTooManySegments(int count) =>
        throw new ArgumentException($"The pages make {count:N0} separate runs of memory: one operation carries at most {MaxSegments:N0} on Linux. Take them from fewer blocks of RingMemory, or issue several operations.", "pages");

    private static void ThrowBadPage(int index) =>
        throw new ArgumentException($"Page {index} must be exactly 4096 bytes and 4 KiB-aligned (use RingMemory).");
}
