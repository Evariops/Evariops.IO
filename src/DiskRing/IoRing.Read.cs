namespace DiskRing;

public sealed unsafe partial class IoRing
{
    /// <summary>
    /// Reads one block at each offset, keeping up to <see cref="Depth"/> reads in flight. Blocks are
    /// yielded in completion order; <see cref="Block.Index"/> tells which offset each one answers.
    /// </summary>
    /// <param name="length">Bytes per block (default: <see cref="BufferSize"/>).</param>
    /// <remarks>A block's data is valid until the next iteration. Nothing is allocated.</remarks>
    public BlockReader Read(RingFile file, ReadOnlySpan<long> offsets, int length = 0)
    {
        ArgumentNullException.ThrowIfNull(file);
        ThrowIfDisposed();
        if (length == 0)
            length = _bufferSize;
        if ((uint)length > (uint)_bufferSize)
            throw new ArgumentOutOfRangeException(nameof(length), length, $"A block cannot exceed the ring buffer size ({_bufferSize}).");
        return new BlockReader(this, file, offsets, length);
    }

    /// <summary>
    /// Reads <paramref name="length"/> bytes from <paramref name="offset"/> (to end of file when -1) in
    /// <see cref="BufferSize"/> chunks, with up to <see cref="Depth"/> chunks in flight, yielded in file order.
    /// </summary>
    public ScanReader Scan(RingFile file, long offset = 0, long length = -1)
    {
        ArgumentNullException.ThrowIfNull(file);
        ThrowIfDisposed();
        long end = length < 0 ? file.Length : offset + length;
        return new ScanReader(this, file, offset, end);
    }

    internal Block GetBlock(int slot, long limit = long.MaxValue)
    {
        ref Slot s = ref SlotRef(slot);
        int bytes = (int)Math.Min(s.Bytes, limit);
        return new Block(s.Tag, s.Offset, new ReadOnlySpan<byte>(SlotPointer(slot), bytes));
    }
}

/// <summary>One completed read. Valid until the enumeration moves on.</summary>
public readonly ref struct Block
{
    internal Block(int index, long offset, ReadOnlySpan<byte> data)
    {
        Index = index;
        Offset = offset;
        Data = data;
    }

    /// <summary>Index of the request (offset index for <see cref="IoRing.Read"/>, chunk number for <see cref="IoRing.Scan"/>).</summary>
    public int Index { get; }

    public long Offset { get; }

    public ReadOnlySpan<byte> Data { get; }
}

/// <summary>Random reads, sliding window of <see cref="IoRing.Depth"/>, completion order.</summary>
public ref struct BlockReader
{
    private readonly IoRing _ring;
    private readonly RingFile _file;
    private readonly ReadOnlySpan<long> _offsets;
    private readonly int _length;
    private int _next;
    private int _outstanding;
    private int _current;
    private bool _started;

    internal BlockReader(IoRing ring, RingFile file, ReadOnlySpan<long> offsets, int length)
    {
        _ring = ring;
        _file = file;
        _offsets = offsets;
        _length = length;
        _current = -1;
    }

    public readonly BlockReader GetEnumerator() => this;

    public readonly Block Current => _ring.GetBlock(_current);

    public bool MoveNext()
    {
        IoRing ring = _ring;
        if (!_started)
        {
            ring.BeginReader(IoRing.ReaderMode.Unordered);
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

        IoRing ring = _ring;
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

/// <summary>Sequential read-ahead of <see cref="IoRing.Depth"/> chunks, file order.</summary>
public ref struct ScanReader
{
    private readonly IoRing _ring;
    private readonly RingFile _file;
    private readonly long _end;
    private readonly int _chunk;
    private long _next;
    private int _issued;
    private int _head;
    private int _count;
    private int _current;
    private bool _started;

    internal ScanReader(IoRing ring, RingFile file, long offset, long end)
    {
        _ring = ring;
        _file = file;
        _next = offset;
        _end = end;
        _chunk = ring.BufferSize;
        _current = -1;
    }

    public readonly ScanReader GetEnumerator() => this;

    public readonly Block Current
    {
        get
        {
            ref IoRing.Slot s = ref _ring.SlotRef(_current);
            return _ring.GetBlock(_current, _end - s.Offset);
        }
    }

    public bool MoveNext()
    {
        IoRing ring = _ring;
        if (!_started)
        {
            ring.BeginReader(IoRing.ReaderMode.Ordered);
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

        IoRing ring = _ring;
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
