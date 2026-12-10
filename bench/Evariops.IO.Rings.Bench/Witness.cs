using System.Diagnostics;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

// The shapes of the first consumer, Cadastre (an object store's metadata layer), measured in its own application and
// rebuilt here so that the library's side can reproduce them ("w." cases). The application is not reproduced: only how it
// uses the library.
internal static partial class Quick
{
    private static IEnumerable<QuickCase> WitnessCases()
    {
        // The journal: every writer of the process appends to one log; group commit, writes through in flight, the durable
        // prefix acknowledged (Cadastre's RingLogDisk)
        Way[] journal = [Way.Tuned, Way.Ring, Way.ThreadPool];
        foreach (int writers in new[] { 1, 16, 128, 1024 })
        {
            foreach (Way way in journal)
            {
                yield return new($"w.journal.f{writers}.{WayId(way)}",
                    $"group-commit journal, {writers} writer(s) of 200 B records, 4 writes through in flight, prefix acknowledged · {WayName(way)}",
                    () => Journal(way, writers, issueUnderLock: false));
                // The same, with each write issued while the journal's lock is held: an asynchronous call is expected to
                // return at once, and a lock held across its start costs nothing with .NET's own file I/O
                yield return new($"w.journal.locked.f{writers}.{WayId(way)}",
                    $"the same journal, each write issued under its lock · {WayName(way)}",
                    () => Journal(way, writers, issueUnderLock: true));
            }
        }
    }

    // =============================================================================================
    // The journal
    // =============================================================================================

    private const int JournalRecord = 200;
    private const int JournalBuffer = 1 << 20;   // a flush group: at most 1 MiB, padded to the sector
    private const int JournalBuffers = 16;       // a ring of buffers: free once their group is acknowledged
    private const int JournalInFlight = 4;       // writes through in flight at most (Cadastre's MaxInFlight)

    /// <summary>
    /// A group-commit journal as Cadastre writes it on the library: a writer copies its record into the open buffer and
    /// awaits the acknowledgment of its group. When fewer than 4 writes are in flight, the open buffer is sealed and
    /// written through (FUA) at the next offset, from the thread that sealed it (a writer, or the completion of an earlier
    /// write). Writes complete in any order; a group is acknowledged once every group before it is durable, and its
    /// writers resume on the thread pool. No timer: a group forms from what waits.
    /// </summary>
    private sealed class JournalShape
    {
        private readonly object _gate = new();
        private readonly Memory<byte>[] _memory = new Memory<byte>[JournalBuffers];
        private readonly int[] _fill = new int[JournalBuffers];
        private readonly bool[] _durable = new bool[JournalBuffers];
        private readonly TaskCompletionSource?[] _acked = new TaskCompletionSource?[JournalBuffers];
        private readonly Func<int, long, int, Task> _write;
        private readonly bool _issueUnderLock;
        private long _sealed;     // groups sealed so far: the open group is _sealed % JournalBuffers
        private long _acknowledged; // groups acknowledged so far (the durable prefix)
        private int _inFlight;
        private long _position;

        public JournalShape(Func<int, Memory<byte>> allocate, Func<int, long, int, Task> write, bool issueUnderLock)
        {
            _write = write;
            _issueUnderLock = issueUnderLock;
            for (int i = 0; i < JournalBuffers; i++)
            {
                _memory[i] = allocate(JournalBuffer);
                _acked[i] = NewSignal();
            }
        }

        private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Appends one record; completes when its group is acknowledged.</summary>
        public Task AppendAsync()
        {
            int toWrite = -1;
            long offset = 0;
            int length = 0;
            Task acked;
            Task? started = null;
            lock (_gate)
            {
                int open = (int)(_sealed % JournalBuffers);
                int fill = _fill[open];
                if (fill + JournalRecord > JournalBuffer)
                    throw new InvalidOperationException("a flush group is full: more records waiting than the shape allows");
                _memory[open].Span.Slice(fill, JournalRecord).Fill((byte)open);
                _fill[open] = fill + JournalRecord;
                acked = _acked[open]!.Task;
                if (_inFlight < JournalInFlight)
                    toWrite = SealLocked(out offset, out length);
                if (toWrite >= 0 && _issueUnderLock)
                    started = _write(toWrite, offset, length);
            }

            if (toWrite >= 0)
                _ = TrackAsync(toWrite, started ?? _write(toWrite, offset, length));
            return acked;
        }

        /// <summary>Under the gate: seals the open group if it has records and the next buffer is free; its buffer, or -1.</summary>
        private int SealLocked(out long offset, out int length)
        {
            offset = 0;
            length = 0;
            int open = (int)(_sealed % JournalBuffers);
            if (_fill[open] == 0 || _sealed + 1 - _acknowledged >= JournalBuffers)
                return -1; // nothing to write, or every buffer is still in a group not acknowledged
            length = (_fill[open] + Small - 1) / Small * Small;
            if (_position + length > WalBytes)
                _position = 0;
            offset = _position;
            _position += length;
            _sealed++;
            _inFlight++;
            int next = (int)(_sealed % JournalBuffers);
            _fill[next] = 0;
            _durable[next] = false;
            return open;
        }

        private async Task TrackAsync(int buffer, Task write)
        {
            await write;
            int toWrite;
            long nextOffset;
            int nextLength;
            Task? started = null;
            var ready = new List<TaskCompletionSource>();
            lock (_gate)
            {
                _durable[buffer] = true;
                _inFlight--;
                while (_acknowledged < _sealed && _durable[(int)(_acknowledged % JournalBuffers)])
                {
                    int b = (int)(_acknowledged % JournalBuffers);
                    ready.Add(_acked[b]!);
                    _acked[b] = NewSignal();
                    _acknowledged++;
                }

                toWrite = SealLocked(out nextOffset, out nextLength);
                if (toWrite >= 0 && _issueUnderLock)
                    started = _write(toWrite, nextOffset, nextLength);
            }

            foreach (TaskCompletionSource signal in ready)
                signal.SetResult(); // the writers resume on the thread pool
            if (toWrite >= 0)
                _ = TrackAsync(toWrite, started ?? _write(toWrite, nextOffset, nextLength));
        }

        public Memory<byte> Buffer(int index, int length) => _memory[index][..length];
    }

    private static Setup Journal(Way way, int writers, bool issueUnderLock)
    {
        string path = s_walUncached; // written once: writes through into written extents
        var owned = new List<IDisposable>();
        RingPool? pool = null;
        RingFile? file = null;
        SafeFileHandle? handle = null;
        JournalShape? journal = null;
        Func<int, Memory<byte>> allocate;
        if (way == Way.Tuned)
        {
            handle = Handles.Open(path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, FileOptions.Asynchronous | NoBuffering | FileOptions.WriteThrough);
            allocate = length =>
            {
                var aligned = new AlignedBuffer(length);
                owned.Add(aligned);
                return aligned.Memory;
            };
        }
        else
        {
            pool = NewPool(new RingPoolOptions { Resume = way == Way.ThreadPool ? ResumeMode.ThreadPool : ResumeMode.Ring });
            file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: pool);
            allocate = length =>
            {
                RingMemory memory = RingMemory.Allocate(length);
                owned.Add(memory);
                return memory.Memory;
            };
        }

        journal = new JournalShape(allocate, (buffer, offset, length) => way == Way.Tuned
            ? RandomAccess.WriteAsync(handle!, journal!.Buffer(buffer, length), offset).AsTask()
            : file!.WriteAsync(offset, journal!.Buffer(buffer, length), writeThrough: true).AsTask(), issueUnderLock);

        var load = new Workload(writers);
        Task all = Task.WhenAll(Enumerable.Range(0, writers).Select(w => Task.Run(() => Writer(w))));
        SteadyState(load, writers);
        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            handle?.Dispose();
            file?.Dispose();
            if (pool is not null)
                await pool.DisposeAsync();
            owned.ForEach(o => o.Dispose());
        });

        async Task Writer(int w)
        {
            Histogram? latency = load.LatencyFor(w);
            long[] counts = load.Counts;
            while (!load.Stop)
            {
                long t0 = Stopwatch.GetTimestamp();
                await journal.AppendAsync();
                if (latency is not null && load.Measuring)
                    latency.Record(Stopwatch.GetTimestamp() - t0);
                counts[w * 8]++;
            }
        }
    }
}
