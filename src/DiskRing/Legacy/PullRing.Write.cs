using System.ComponentModel;
using System.Runtime.InteropServices;
using static DiskRing.Interop.Native;

namespace DiskRing;

internal sealed unsafe partial class PullRing
{
    /// <summary>
    /// Returns a free slot buffer to fill in place (zero copy), blocking only when every slot is in flight.
    /// Hand it to the device with <see cref="CommitWrite"/>.
    /// </summary>
    public Span<byte> BeginWrite()
    {
        if (_pendingWriteSlot < 0)
            _pendingWriteSlot = RentForWrite();
        return SlotSpan(_pendingWriteSlot);
    }

    /// <summary>Queues the buffer returned by <see cref="BeginWrite"/> for writing at <paramref name="offset"/>.</summary>
    public void CommitWrite(RingFile file, long offset, int length)
    {
        ArgumentNullException.ThrowIfNull(file);
        int slot = _pendingWriteSlot;
        if (slot < 0)
            throw new InvalidOperationException($"{nameof(BeginWrite)} must be called first.");
        if ((uint)length > (uint)_bufferSize)
            throw new ArgumentOutOfRangeException(nameof(length));
        _pendingWriteSlot = -1;
        PrepareWrite(file, offset, slot, length);
    }

    /// <summary>Copies <paramref name="data"/> into a slot and queues it (write-behind, bounded by <see cref="Depth"/>).</summary>
    public void Write(RingFile file, long offset, ReadOnlySpan<byte> data)
    {
        if (data.Length > _bufferSize)
            throw new ArgumentOutOfRangeException(nameof(data), $"Data cannot exceed the ring buffer size ({_bufferSize}).");
        data.CopyTo(BeginWrite());
        CommitWrite(file, offset, data.Length);
    }

    /// <summary>Waits for every queued write; optionally makes them durable (FlushFileBuffers).</summary>
    public void Flush(RingFile file, bool flushToDisk = true)
    {
        ArgumentNullException.ThrowIfNull(file);
        Drain();
        if (flushToDisk && FlushFileBuffers(file.Handle) == 0)
        {
            int error = Marshal.GetLastPInvokeError();
            throw new IOException($"Flush failed for '{file.Path}': {Marshal.GetPInvokeErrorMessage(error)}", new Win32Exception(error));
        }
    }

    /// <summary>Sequential write-behind stream starting at <paramref name="offset"/> (an <see cref="System.Buffers.IBufferWriter{T}"/>).</summary>
    public PullWriter CreateWriter(RingFile file, long offset = 0)
    {
        ArgumentNullException.ThrowIfNull(file);
        ThrowIfDisposed();
        return new PullWriter(this, file, offset);
    }
}
