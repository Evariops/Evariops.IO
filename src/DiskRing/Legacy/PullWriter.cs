using System.Buffers;

namespace DiskRing;

/// <summary>
/// Sequential write-behind: fill buffers in place, each full buffer goes to the device while you fill
/// the next. Up to <see cref="PullRing.Depth"/> buffers are in flight. Unaligned tails are carried over
/// so unbuffered files accept any write pattern.
/// </summary>
internal sealed class PullWriter : IBufferWriter<byte>, IDisposable
{
    private readonly PullRing _ring;
    private readonly RingFile _file;
    private long _position;   // file offset of the current buffer
    private int _slot = -1;
    private int _filled;
    private bool _completed;

    internal PullWriter(PullRing ring, RingFile file, long offset)
    {
        if ((offset & file.AlignmentMask) != 0 || offset < 0)
            throw new ArgumentException($"Offset must be a non-negative multiple of {file.Alignment}.", nameof(offset));
        if (ring.Depth < 2)
            throw new ArgumentException("A writer needs a ring of depth 2 or more.", nameof(ring));
        _ring = ring;
        _file = file;
        _position = offset;
    }

    /// <summary>File offset of the next byte written.</summary>
    public long Position => _position + _filled;

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        EnsureSpace(sizeHint);
        return _ring.SlotSpan(_slot).Slice(_filled);
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureSpace(sizeHint);
        return _ring.SlotMemory(_slot).Slice(_filled);
    }

    public void Advance(int count)
    {
        if (_slot < 0 || (uint)count > (uint)(_ring.BufferSize - _filled))
            throw new ArgumentOutOfRangeException(nameof(count));
        _filled += count;
        if (_filled == _ring.BufferSize)
            Rotate();
    }

    /// <summary>Writes what is left, waits for every write and, if asked, makes them durable.</summary>
    public void Complete(bool flushToDisk = false)
    {
        if (_completed)
            return;
        _completed = true;

        long end = Position;
        long paddedEnd = end;
        long lengthBefore = 0;
        if (_slot >= 0)
        {
            if (_filled > 0)
            {
                int ioLength = (_filled + _file.Alignment - 1) & -_file.Alignment;
                _ring.SlotSpan(_slot)[_filled..ioLength].Clear();
                paddedEnd = _position + ioLength;
                if (paddedEnd != end)
                    lengthBefore = _file.Length;
                _ring.PrepareWrite(_file, _position, _slot, ioLength);
            }
            else
            {
                _ring.Release(_slot);
            }

            _slot = -1;
        }

        _ring.Flush(_file, flushToDisk);

        // Unbuffered writes are sector-sized: trim the zero padding if it grew the file.
        if (paddedEnd != end && paddedEnd > lengthBefore)
            _file.SetLength(Math.Max(lengthBefore, end));
    }

    public void Dispose() => Complete();

    private void EnsureSpace(int sizeHint)
    {
        ObjectDisposedException.ThrowIf(_completed, this);
        if (sizeHint > _ring.BufferSize)
            throw new ArgumentOutOfRangeException(nameof(sizeHint), sizeHint, $"Cannot exceed the ring buffer size ({_ring.BufferSize}).");
        if (_slot < 0)
        {
            _slot = _ring.RentForWrite();
            _filled = 0;
        }
        else if (_ring.BufferSize - _filled < Math.Max(sizeHint, 1))
        {
            Rotate();
        }
    }

    // Queue the aligned part of the current buffer, carry the unaligned tail into the next one.
    private void Rotate()
    {
        int aligned = _filled & -_file.Alignment;
        int tail = _filled - aligned;
        Span<byte> carry = stackalloc byte[tail];
        _ring.SlotSpan(_slot).Slice(aligned, tail).CopyTo(carry);

        if (aligned > 0)
            _ring.PrepareWrite(_file, _position, _slot, aligned);
        else
            _ring.Release(_slot);

        _position += aligned;
        _slot = _ring.RentForWrite();
        carry.CopyTo(_ring.SlotSpan(_slot));
        _filled = tail;
    }
}
