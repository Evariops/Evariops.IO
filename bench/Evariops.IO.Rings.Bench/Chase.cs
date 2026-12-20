using System.Diagnostics;

namespace Evariops.IO.Rings.Bench;

internal static partial class Quick
{
    /// <summary>
    /// Chains of dependent reads (pointer chasing: each read is issued once the previous one is done), three ways: a
    /// function that the ring calls at each completion and that issues the next read itself, without any await (an
    /// internal prototype on <see cref="IOpTarget"/>, no API: it measures the bound of such an API, phase 7.7 of the
    /// post-mortem plan); the same chain awaited in ring code (pool.Run); awaited in ordinary thread-pool code.
    /// </summary>
    private static IEnumerable<QuickCase> ChaseCases()
    {
        foreach (int chains in new[] { 1, 16, 256 })
        {
            string what = $"{chains} chain(s) of dependent 4 KiB reads";
            yield return new($"chase.c{chains}.fn", $"{what} · a function on the ring issues the next read (prototype)", () => Chase(chains));
            yield return new($"chase.c{chains}.run", $"{what} · awaited in ring code (pool.Run)", () => Callers(Api.RingOnRing, chains));
            yield return new($"chase.c{chains}.ring", $"{what} · awaited in ordinary code (the default mode)", () => Callers(Api.Ring, chains));
        }
    }

    private static Setup Chase(int chains)
    {
        Client client = Client.Open(Api.RingOnRing);
        RingPool pool = client.Pool!;
        var load = new Workload(chains);
        int rings = pool.RingCount;
        Task all = pool.ForEachRing(async ring =>
        {
            var mine = new List<Task>();
            for (int w = ring; w < chains; w += rings)
                mine.Add(new Chaser(load, client.File!, w, chains).Start());
            await Task.WhenAll(mine);
        });

        long deadline = Stopwatch.GetTimestamp() + 10 * Stopwatch.Frequency;
        while (load.Total() < chains && Stopwatch.GetTimestamp() < deadline)
            Thread.Sleep(20);

        return Window(load, async () =>
        {
            load.Stop = true;
            await all;
            await client.DisposeAsync();
        });
    }

    /// <summary>
    /// One chain: issued and completed on the ring it was started on. A read that completes synchronously (a direct
    /// call) calls <see cref="IOpTarget.OnOpCompleted"/> from inside <see cref="RingThread.Issue"/>: the next read is
    /// then issued by the loop of <see cref="Next"/>, not by a nested call, so that the stack stays flat.
    /// </summary>
    private sealed class Chaser(Workload load, RingFile file, int w, int chains) : IOpTarget
    {
        private readonly TaskCompletionSource _done = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Histogram? _latency = load.LatencyFor(w);
        private readonly long[] _counts = load.Counts;
        private readonly int _stride = Math.Max(1, s_offsets.Length / chains);
        private RingThread _ring = null!;
        private int _start, _i;
        private long _t0;
        private bool _issuing, _again;

        public Task Start()
        {
            _ring = RingThread.Current ?? throw new InvalidOperationException("A chain starts on a ring.");
            _start = Math.Min((int)((long)w * _stride % s_offsets.Length), s_offsets.Length - _stride);
            Next();
            return _done.Task;
        }

        private void Next()
        {
            if (_issuing)
            {
                _again = true;
                return;
            }

            _issuing = true;
            do
            {
                _again = false;
                IssueOne();
            }
            while (_again);
            _issuing = false;
        }

        private void IssueOne()
        {
            if (load.Stop)
            {
                _done.TrySetResult();
                return;
            }

            long offset = s_offsets[_start + _i];
            _i = _i + 1 == _stride ? 0 : _i + 1;
            if (!file.TryAddUse(_ring.Index))
                file.ThrowDisposed();
            IoOp op = _ring.RentOp();
            op.Bind(file, OpKind.Read, offset, Small);
            op.UseSlot = _ring.Index;
            op.WantsBuffer = true;
            op.Target = this;
            _t0 = _latency is null ? 0 : Stopwatch.GetTimestamp();
            _ring.Issue(op);
        }

        unsafe void IOpTarget.OnOpCompleted(IoOp op)
        {
            int buffer = op.Buffer;
            if (!op.Succeeded || op.Bytes != Small)
            {
                Exception error = op.Succeeded ? new IOException($"short read at {op.Offset}") : op.ToException();
                if (buffer >= 0)
                    _ring.ReleaseBuffer(buffer);
                _ring.Recycle(op);
                _done.TrySetException(error);
                return;
            }

            Verify(new ReadOnlySpan<byte>((void*)_ring.BufferAddress(buffer), Small), op.Offset);
            _ring.ReleaseBuffer(buffer);
            _ring.Recycle(op);
            if (_latency is not null && load.Measuring)
                _latency.Record(Stopwatch.GetTimestamp() - _t0);
            _counts[w * 8]++;
            Next();
        }
    }
}
