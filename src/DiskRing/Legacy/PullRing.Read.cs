namespace DiskRing;

internal sealed unsafe partial class PullRing
{
    /// <summary>
    /// Reads one block at each offset, keeping up to <see cref="Depth"/> reads in flight. Blocks are
    /// yielded in completion order; <see cref="PullBlock.Index"/> tells which offset each one answers.
    /// </summary>
    /// <remarks><c>length</c>: bytes per block (default: <see cref="BufferSize"/>).</remarks>
    /// <remarks>A block's data is valid until the next iteration. Nothing is allocated.</remarks>
    public PullBlockReader Read(RingFile file, ReadOnlySpan<long> offsets, int length = 0)
    {
        ArgumentNullException.ThrowIfNull(file);
        ThrowIfDisposed();
        if (length == 0)
            length = _bufferSize;
        if ((uint)length > (uint)_bufferSize)
            throw new ArgumentOutOfRangeException(nameof(length), length, $"A block cannot exceed the ring buffer size ({_bufferSize}).");
        return new PullBlockReader(this, file, offsets, length);
    }

    /// <summary>
    /// Reads <paramref name="length"/> bytes from <paramref name="offset"/> (to end of file when -1) in
    /// <see cref="BufferSize"/> chunks, with up to <see cref="Depth"/> chunks in flight, yielded in file order.
    /// </summary>
    public PullScanReader Scan(RingFile file, long offset = 0, long length = -1)
    {
        ArgumentNullException.ThrowIfNull(file);
        ThrowIfDisposed();
        long end = length < 0 ? file.Length : offset + length;
        return new PullScanReader(this, file, offset, end);
    }

    internal PullBlock GetBlock(int slot, long limit = long.MaxValue)
    {
        ref Slot s = ref SlotRef(slot);
        int bytes = (int)Math.Min(s.Bytes, limit);
        return new PullBlock(s.Tag, s.Offset, new ReadOnlySpan<byte>(SlotPointer(slot), bytes));
    }
}

/// <summary>One completed read. Valid until the enumeration moves on.</summary>
internal readonly ref struct PullBlock
{
    internal PullBlock(int index, long offset, ReadOnlySpan<byte> data)
    {
        Index = index;
        Offset = offset;
        Data = data;
    }

    /// <summary>Index of the request (offset index for <see cref="PullRing.Read"/>, chunk number for <see cref="PullRing.Scan"/>).</summary>
    public int Index { get; }

    public long Offset { get; }

    public ReadOnlySpan<byte> Data { get; }
}

/// <summary>Random reads, sliding window of <see cref="PullRing.Depth"/>, completion order.</summary>
internal ref struct PullBlockReader
{
    private readonly PullRing _ring;
    private readonly RingFile _file;
    private readonly ReadOnlySpan<long> _offsets;
    private readonly int _length;
    private int _next;
    private int _outstanding;
    private int _current;
    private bool _started;

    internal PullBlockReader(PullRing ring, RingFile file, ReadOnlySpan<long> offsets, int length)
    {
        _ring = ring;
        _file = file;
        _offsets = offsets;
        _length = length;
        _current = -1;
    }

    public readonly PullBlockReader GetEnumerator() => this;

    public readonly PullBlock Current => _ring.GetBlock(_current);

    public bool MoveNext()
    {
        PullRing ring = _ring;
        if (!_started)
        {
            ring.BeginReader(PullRing.ReaderMode.Unordered);
            _started = true;
        }

        if (_current >= 0)
        {
            ring.Release(_current);
            _current = -1;
        }

        ReadOnlySpan<long> offsets = _offsets;
        while (_next < offsets.Length && ring.TryRent(out int slot))
        {
            ring.PrepareRead(_file, offsets[_next], slot, _length, _next);
            _next++;
            _outstanding++;
        }

        if (_outstanding == 0)
            return false;

        _current = ring.TakeCompletedRead();
        _outstanding--;
        ring.ThrowIfReadFailed(_current);
        return true;
    }

    /// <summary>Stops issuing, waits for the reads still in flight and gives their buffers back.</summary>
    public void Dispose()
    {
        if (!_started)
            return;

        PullRing ring = _ring;
        if (_current >= 0)
        {
            ring.Release(_current);
            _current = -1;
        }

        while (_outstanding > 0)
        {
            ring.Release(ring.TakeCompletedRead());
            _outstanding--;
        }

        ring.EndReader();
        _started = false;
    }
}

/// <summary>Sequential read-ahead of <see cref="PullRing.Depth"/> chunks, file order.</summary>
internal ref struct PullScanReader
{
    private readonly PullRing _ring;
    private readonly RingFile _file;
    private readonly long _end;
    private readonly int _chunk;
    private long _next;
    private int _issued;
    private int _head;
    private int _count;
    private int _current;
    private bool _started;

    internal PullScanReader(PullRing ring, RingFile file, long offset, long end)
    {
        _ring = ring;
        _file = file;
        _next = offset;
        _end = end;
        _chunk = ring.BufferSize;
        _current = -1;
    }

    public readonly PullScanReader GetEnumerator() => this;

    public readonly PullBlock Current
    {
        get
        {
            ref PullRing.Slot s = ref _ring.SlotRef(_current);
            return _ring.GetBlock(_current, _end - s.Offset);
        }
    }

    public bool MoveNext()
    {
        PullRing ring = _ring;
        if (!_started)
        {
            ring.BeginReader(PullRing.ReaderMode.Ordered);
            _started = true;
        }

        if (_current >= 0)
        {
            ring.Release(_current);
            _current = -1;
        }

        // The ring's queue doubles as our issue-order FIFO (capacity = depth = max outstanding).
        int[] fifo = ring.Queue;
        int depth = fifo.Length;
        while (_next < _end && ring.TryRent(out int slot))
        {
            long remaining = _end - _next;
            int length = remaining >= _chunk ? _chunk : AlignUp((int)remaining, _file.Alignment);
            ring.PrepareRead(_file, _next, slot, length, _issued++);
            int tail = _head + _count;
            fifo[tail >= depth ? tail - depth : tail] = slot;
            _count++;
            _next += length;
        }

        if (_count == 0)
            return false;

        int head = fifo[_head];
        if (++_head == depth)
            _head = 0;
        _count--;
        _current = head;
        ring.WaitForRead(head);
        ring.ThrowIfReadFailed(head);
        return true;
    }

    public void Dispose()
    {
        if (!_started)
            return;

        PullRing ring = _ring;
        if (_current >= 0)
        {
            ring.Release(_current);
            _current = -1;
        }

        int[] fifo = ring.Queue;
        while (_count > 0)
        {
            int slot = fifo[_head];
            if (++_head == fifo.Length)
                _head = 0;
            _count--;
            ring.WaitForRead(slot);
            ring.Release(slot);
        }

        ring.EndReader();
        _started = false;
    }

    private static int AlignUp(int value, int alignment) => (value + alignment - 1) & -alignment;
}
