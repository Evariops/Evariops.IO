using System.Text;

namespace Evariops.IO.Rings;

/// <summary>
/// The last 64 events of one operation (event, version, thread, in-flight id, ring), kept when the environment
/// variable EVARIOPS_IO_RINGS_TRACE_OPS=1 asks for it: the messages of lifetime bugs then carry the history.
/// </summary>
internal sealed class OpTrace
{
    private readonly long[] _events = new long[64];
    private int _count;

    public void Record(IoOp.Ev e, short version, int inflightId)
    {
        int i = Interlocked.Increment(ref _count) - 1;
        _events[i & 63] = (long)e | ((long)(ushort)version << 8) | ((long)(Environment.CurrentManagedThreadId & 0xFFFF) << 24)
            | ((long)(ushort)inflightId << 40) | ((long)(RingThread.Current?.Index ?? 0xFF) << 56);
    }

    public override string ToString()
    {
        var lines = new StringBuilder();
        int count = Volatile.Read(ref _count);
        for (int i = Math.Max(0, count - 64); i < count; i++)
        {
            long h = _events[i & 63];
            lines.Append($"{Environment.NewLine}  #{i} {(IoOp.Ev)(h & 0xFF)} v{(ushort)(h >> 8)} thread {(h >> 24) & 0xFFFF} id {(short)((h >> 40) & 0xFFFF)} ring {(h >> 56) & 0xFF}");
        }

        return lines.ToString();
    }
}
