using System.Buffers;
using System.Runtime.Versioning;

namespace Evariops.IO.Rings.Transport;

/// <summary>
/// The memory between the server and TLS. A record of TLS holds up to 16 KiB, but the server writes a response in the blocks
/// of the connection's pool, 4 KiB each, and every block makes a record: 256 for 1 MiB, each with its encryption, its flush
/// and its place in the socket. Here a block grows with what the connection carries. Against the blocks of 4 KiB: 70 % more
/// answers of 1 MiB per second, and as much memory for a connection that waits, or whose request comes bit by bit.
/// </summary>
/// <remarks>
/// A connection asks for this once, before it knows what will read from it. Until TLS says that it is there
/// (<see cref="ForRecords"/>), and for ever without it, what it rents comes from the server's own pool.
/// </remarks>
[SupportedOSPlatform("linux")]
internal sealed class RecordMemory(RingConnection connection, MemoryPool<byte> others) : MemoryPool<byte>
{
    private int _held;          // bytes rented now, by the reader and the writer
    private long _receivedThen; // by the connection, when it last rented

    /// <summary>TLS begins on the connection: what is rented from now on holds the plain text of its records.</summary>
    public bool ForRecords { get; set; }

    public override int MaxBufferSize => ForRecords ? Block.Large : others.MaxBufferSize;

    public override IMemoryOwner<byte> Rent(int minBufferSize = -1)
    {
        if (!ForRecords)
            return others.Rent(minBufferSize);

        // What a client sent bounds what it makes the server hold: four times as much. Nothing came since the last block:
        // this one is for a response, or for the rest of a record
        long received = connection.BytesReceived, came = received - _receivedThen;
        _receivedThen = received;
        long carried = Volatile.Read(ref _held) + came;
        int size = carried > Block.Medium || (came == 0 && carried == Block.Medium) ? Block.Large
            : carried > Block.Small || came == 0 ? Block.Medium
            : Block.Small;
        Block block = Block.Rent(Math.Max(size, minBufferSize));
        Interlocked.Add(ref _held, block.Capacity);
        block.RentedFrom = this;
        return block;
    }

    /// <summary>Any thread: a block rented here goes back.</summary>
    public void Return(Block block)
    {
        Interlocked.Add(ref _held, -block.Capacity);
        block.Return();
    }

    protected override void Dispose(bool disposing)
    {
    }
}
