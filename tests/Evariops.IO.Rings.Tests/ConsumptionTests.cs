using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings.Tests;

/// <summary>How code that consumes the library meets the rings: where continuations run, and what protects a ring.</summary>
[Collection("Alone")]
public sealed class ConsumptionTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-consumption-tests-" + Guid.NewGuid().ToString("N"));

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        return Task.CompletedTask;
    }

    public Task DisposeAsync()
    {
        Directory.Delete(_dir, recursive: true);
        return Task.CompletedTask;
    }

    private static byte[] Content(int length) => Enumerable.Range(0, length).Select(i => (byte)(i * 31 + (i >> 9))).ToArray();

    private string NewContentFile(int length)
    {
        string path = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".bin");
        File.WriteAllBytes(path, Content(length));
        return path;
    }

    private static bool OnRingThread => Thread.CurrentThread.Name?.StartsWith("Evariops.IO ring", StringComparison.Ordinal) == true;

    [Fact]
    public async Task In_the_adaptive_mode_thread_pool_callers_with_short_continuations_resume_on_the_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 16, BufferSize = 4096 }.With(ExternalContinuations.Adaptive));
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);

        // Cancellable: no read is a direct call, each one suspends (an idle ring on two processors completed all 200 as
        // they were issued, and none resumed anywhere)
        using var token = new CancellationTokenSource();
        (bool resumedOnRing, int first, int onRing) = await Task.Run(async () =>
        {
            // Its first read that suspends resumes on the ring (one complete before its await goes on where it started)
            bool on = false;
            int reads = 0;
            var clock = Stopwatch.StartNew();
            while (!on && clock.Elapsed < Eventually.Guard)
            {
                using IoLease page = await file.ReadAsync(reads++ % 256 * 4096L, 4096, token.Token);
                on = OnRingThread;
            }

            int count = 0;
            for (int i = 0; on && i < 200; i++)
            {
                using IoLease page = await file.ReadAsync(i * 4096L, 4096, token.Token);
                if (OnRingThread)
                    count++;
            }

            return (on, reads, count);
        });

        Assert.True(resumedOnRing, $"none of {first} continuations resumed on the ring");
        await Eventually.Until(() => pool.GetStatistics().Operations >= first + 200); // a ring counts a batch once it has resumed its awaiters
        RingPoolStatistics statistics = pool.GetStatistics();
        // On a loaded machine a preempted ring thread can overrun its inline budget: the ring then stops inlining for a
        // while, by design. Only an overrun excuses fewer continuations on the ring.
        Assert.True(onRing > 100 || statistics.InlineOverruns > 0, $"only {onRing} of 200 continuations ran on a ring thread, and no overrun explains it");
        Assert.True(statistics.InlineContinuations >= 1); // then the flow lives on the ring: its next reads may not even suspend
        Assert.True(statistics.Operations >= first + 200);
    }

    [Fact]
    public async Task In_the_adaptive_mode_a_continuation_that_blocks_a_ring_sends_the_next_ones_to_the_thread_pool()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 }.With(ExternalContinuations.Adaptive));
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);

        (bool blockedOnRing, int onRingAfterwards) = await Task.Run(async () =>
        {
            using (IoLease first = await file.ReadAsync(0, 4096))
            {
            }

            bool blocked = OnRingThread;
            Thread.Sleep(30); // what a consumer must not do: if this is a ring thread, the ring is held for 30 ms

            int count = 0;
            for (int i = 1; i <= 20; i++)
            {
                using IoLease page = await file.ReadAsync(i * 4096L, 4096);
                if (OnRingThread)
                    count++;
            }

            return (blocked, count);
        });

        // The first continuation normally runs inline (nothing else competes for the ring's budget here).
        if (blockedOnRing)
        {
            RingPoolStatistics statistics = pool.GetStatistics();
            Assert.True(statistics.InlineOverruns >= 1);
            Assert.True(statistics.HandedOverContinuations >= 1);
            Assert.True(onRingAfterwards <= 1, $"{onRingAfterwards} continuations still ran on the ring right after it was blocked for 30 ms");
        }
    }

    // An overrun of ordinary code, longer than 4 budgets (400 µs) and shorter than a block (25 ms), backs its ring off:
    // no continuation resumes inline on that ring before 100 times the overrun has passed (the time the ring charged,
    // read back from its counter), and then they do again. A block is not this test's subject: its async method would be
    // handed over by every ring instead. The ring may excuse a hold (the collector's pauses, its waits for a processor),
    // or a hold may reach a block on a loaded machine: the test holds again, until an overrun is charged.
    [Fact]
    public async Task In_the_adaptive_mode_an_overrun_backs_its_ring_off_for_100_times_its_length()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 }.With(ExternalContinuations.Adaptive));
        RingThread ring = pool.Rings[0];
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);
        using var token = new CancellationTokenSource(); // cancellable: no read is a direct call, each resumes a continuation
        long block = Stopwatch.Frequency / 40; // 25 ms: past it, a hold is a block

        (bool charged, long overrun, long after, int faulty, int attempts) = await Task.Run(async () =>
        {
            var clock = Stopwatch.StartNew();
            int reads = 0, attempts = 0;
            async Task<bool> Read()
            {
                using (IoLease page = await file.ReadAsync(reads++ % 256 * 4096L, 4096, token.Token))
                {
                }

                return OnRingThread;
            }

            while (clock.Elapsed < Eventually.Guard)
            {
                // Where this code runs, not only where the read resumed: the method that awaits a task may go on elsewhere
                if (!await Read() || !OnRingThread)
                    continue;

                // On the ring: an overrun
                attempts++;
                long overruns = Volatile.Read(ref ring.InlineOverruns), ticks = Volatile.Read(ref ring.OverrunTicks);
                int faultyBefore = pool.Faulty.Count();
                Thread.Sleep(2);
                long end = Stopwatch.GetTimestamp();

                // The ring notes it as this continuation returns, before it resumes another one: the first that resumes
                // on the ring again tells when the backoff ended
                while (!await Read() && clock.Elapsed < Eventually.Guard)
                {
                }

                long back = Stopwatch.GetTimestamp();
                long overrun = Volatile.Read(ref ring.OverrunTicks) - ticks;
                if (Volatile.Read(ref ring.InlineOverruns) != overruns + 1 || overrun >= block)
                    continue; // excused, or a block: hold again

                return (true, overrun, back - end, pool.Faulty.Count() - faultyBefore, attempts);
            }

            return (false, 0L, 0L, 0, attempts);
        });

        static string Ms(long ticks) => $"{ticks * 1000.0 / Stopwatch.Frequency:F2} ms";
        Assert.True(charged, $"no overrun charged in {attempts} holds of 2 ms: {ring.DebugState}");
        Assert.True(after >= 100 * overrun, $"a continuation resumed on the ring {Ms(after)} after an overrun of {Ms(overrun)}: {ring.DebugState}");
        Assert.Equal(0, faulty); // an overrun backs the ring off; only a block hands the method over by every ring
    }

    // On a ring with more than 16 operations in flight or to submit, a continuation longer than the budget (100 µs) and
    // shorter than an overrun (400 µs) puts the ring in debt: no continuation resumes inline on it before 100 times the
    // excess has passed. On a ring with fewer operations, the same continuation does not. The continuation issues the
    // operations itself, on the ring, so that they wait to be submitted while it computes. A hold that went past 400 µs
    // (a preemption on a loaded machine) is an overrun, which this test is not about: it computes again.
    [Theory]
    [InlineData(20, true)]
    [InlineData(4, false)]
    public async Task In_the_adaptive_mode_a_continuation_over_its_budget_puts_a_dense_ring_in_debt(int operations, bool debt)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 64, Buffers = 64, BufferSize = 4096 }.With(ExternalContinuations.Adaptive));
        RingThread ring = pool.Rings[0];
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);
        using var token = new CancellationTokenSource(); // cancellable: no read is a direct call, each resumes a continuation
        long budget = Stopwatch.Frequency / 10_000, compute = Stopwatch.Frequency / 4_000; // 100 µs; 250 µs

        async Task<long> Resume(long offset)
        {
            using (IoLease page = await file.ReadAsync(offset, 4096, token.Token))
            {
            }

            return OnRingThread ? Stopwatch.GetTimestamp() : 0; // when it resumed on the ring
        }

        (bool measured, long debts, long end, long spent, long[] resumed, int attempts, string pending) = await Task.Run(async () =>
        {
            var clock = Stopwatch.StartNew();
            int attempts = 0;
            while (clock.Elapsed < Eventually.Guard)
            {
                // Where this code runs, not only where the read resumed: the method that awaits a task may go on elsewhere
                // (it computed and issued the operations on the thread pool once, and the idle ring completed them all)
                if (await Resume(0) == 0 || !OnRingThread)
                    continue;

                // On the ring: issue the operations, compute 250 µs, then let the ring see how long this took
                attempts++;
                long debts = Volatile.Read(ref ring.InlineDebts), overruns = Volatile.Read(ref ring.InlineOverruns);
                long excused = Volatile.Read(ref ring.InlineExcused) + Volatile.Read(ref ring.InlinePauses);
                long start = Stopwatch.GetTimestamp();
                Task<long>[] reads = [.. Enumerable.Range(1, operations).Select(i => Resume(i * 4096L))];
                long end;
                do
                {
                    end = Stopwatch.GetTimestamp();
                }
                while (end - start < compute);

                string pending = $"{ring.InFlight} in flight, {ring.Waiting} waiting, {reads.Count(r => !r.IsCompleted)} of {operations} not completed";
                long[] resumed = await Task.WhenAll(reads);
                if (Volatile.Read(ref ring.InlineOverruns) != overruns
                    || Volatile.Read(ref ring.InlineExcused) + Volatile.Read(ref ring.InlinePauses) != excused)
                    continue; // past 400 µs: an overrun, not this test's subject

                return (true, Volatile.Read(ref ring.InlineDebts) - debts, end, end - start, resumed, attempts, pending);
            }

            return (false, 0L, 0L, 0L, Array.Empty<long>(), attempts, "");
        });

        Assert.True(measured, $"every one of {attempts} continuations of 250 µs was an overrun: {ring.DebugState}");
        Assert.True(debts == (debt ? 1 : 0), $"{debts} debts after a continuation of {spent * 1e6 / Stopwatch.Frequency:F0} µs ({pending} as it returned): {ring.DebugState}");
        if (debt)
        {
            // The debt lasts 100 times the excess over the budget: at least 100 times what this continuation spent past it
            long earliest = end + (spent - budget) * 100;
            Assert.All(resumed, at => Assert.True(at == 0 || at >= earliest,
                $"a continuation resumed on the ring {(at - end) * 1000.0 / Stopwatch.Frequency:F2} ms after a debt of at least {(earliest - end) * 1000.0 / Stopwatch.Frequency:F2} ms"));
        }
    }

    // A flow whose continuations its ring hands over keeps that ring: its next reads go back there, not to the round
    // robin. Through the round robin such flows left their ring one by one and never came back, since a ring that keeps
    // up hands nothing over: under a quota of two processors, one debt at the start sent 256 flows of two rings onto one.
    // On a CI runner with two processors, the test read the rings' counts before the ring had counted the last read (a
    // ring counts a batch once it has resumed its awaiters), and found fewer continuations handed over than it asked
    // for: a ring keeps them while the thread pool starts no thread. It now reads until ten have been handed over, and
    // waits for the counts.
    [Fact]
    public async Task In_the_adaptive_mode_a_flow_whose_continuations_are_handed_over_keeps_its_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4, AdaptiveRings = false, Depth = 16, Buffers = 16, BufferSize = 4096 }.With(ExternalContinuations.Adaptive));
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);
        using var token = new CancellationTokenSource(); // cancellable: no read is a direct call, each resumes a continuation

        (bool blockedOnRing, int blocks, int handedOver, int count, long[] before) = await Task.Run(async () =>
        {
            // Until a continuation resumes on its ring (one may go to the thread pool, which this test is not about)
            bool blocked = false;
            var clock = Stopwatch.StartNew();
            while (!blocked && clock.Elapsed < Eventually.Guard)
            {
                using (IoLease first = await file.ReadAsync(0, 4096, token.Token))
                    blocked = OnRingThread;
            }

            if (!blocked)
                return (false, 0, 0, 0, Array.Empty<long>());

            // A block: every ring hands this method's continuations over from now on. Unless the ring did not charge it:
            // what it takes off a hold (the collector's pauses since its last regulation, its waits for a processor) may
            // include time from before it, and the ring errs towards not charging (2 million continuations stayed inline
            // after one block, once in 8 runs of the suite on two processors). Still inline 20 continuations on: blocked again.
            Thread.Sleep(200);
            int blocks = 1, handed = 0, reads = 0, inlineSince = 0;
            long[] from = [.. pool.Rings.Select(r => Volatile.Read(ref r.Completions))];
            clock.Restart();
            while (handed < 10 && clock.Elapsed < Eventually.Guard)
            {
                using (IoLease page = await file.ReadAsync((1 + reads % 255) * 4096L, 4096, token.Token))
                {
                }

                reads++;
                if (!OnRingThread)
                {
                    handed++;
                }
                else if (handed == 0 && ++inlineSince == 20)
                {
                    Thread.Sleep(200);
                    blocks++;
                    inlineSince = 0;
                }
            }

            return (true, blocks, handed, reads, from);
        });

        long[] Reads() => [.. pool.Rings.Select((r, k) => Volatile.Read(ref r.Completions) - before[k])];
        await Eventually.Until(() => Reads().Sum() >= count);
        long[] reads = Reads();
        Assert.True(blockedOnRing, "no continuation resumed on a ring: nothing measured");
        Assert.True(handedOver >= 10, $"precondition: {handedOver} of {count} continuations handed over after {blocks} blocks; {string.Join(" | ", pool.Rings.Select(r => r.DebugState))}");
        Assert.True(reads.Max() >= count, $"{count} reads, by ring: {string.Join(", ", reads)}");
        Assert.True(pool.Rings.Sum(r => Volatile.Read(ref r.PenaltyHandOffs)) >= 1, "no continuation counted as handed over by a penalty"); // the mechanism's counter
    }

    // Flows resumed on a ring stay there, and deep flows gather on the rings whose completions come last: 16 flows of 32
    // reads each read from two or three saturated rings of 32. A ring that several flows crowd while another has room
    // sends some of them there (RingThread.RingForFlow).
    [Fact]
    public async Task Deep_flows_gathered_on_one_ring_spread_over_the_others_when_they_saturate_it()
    {
        if (OperatingSystem.IsWindows())
            return; // no adaptive rings there
        if (Environment.ProcessorCount < 8)
            return; // 8 rings on fewer processors saturate the processors, not a ring: none has room to take flows
        // Contended rings do not spread (on purpose), and the whole suite may load the machine: out of reach here, the
        // test is about the spreading
        await using var pool = new RingPool(new RingPoolOptions { Rings = 8, Depth = 512, RingContendedWait = 2 });
        // A device that answers at once: a ring is saturated whatever the disk is. On that of a container's image it was not, and nothing had to move
        using RingFile file = RingFile.Open("/dev/zero", buffered: true, pool: pool);
        var over = new StrongBox<bool>();
        int[] rings = new int[8]; // where each flow resumed last

        // Started on ring 0: every flow issues its first reads there, and resumes there
        var started = new TaskCompletionSource<Task[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.True(pool.Rings[0].TryPost(new StartFlows(() => [.. Enumerable.Range(0, rings.Length).Select(f => DeepFlow(file, f, over, rings))], started)));
        Task[] flows = await started.Task;

        // Spread: no ring has more than two of the flows. It takes a tenth of a second or so. Without the mechanism they drift between two or three rings, one of which has three at
        // least. Where they live, and not what each ring reads: that depends on the processors it is given, and a loaded machine gave some rings a hundred times what others had.
        // Without io_uring, worker threads are the limit and two flows do not saturate a ring: they stay there, and half of them is the bound
        int most = pool.Rings[0].OnThreads ? 4 : 2;
        int[] Flows() => [.. pool.Rings.Select((_, k) => Enumerable.Range(0, rings.Length).Count(f => Volatile.Read(ref rings[f]) == k))];
        bool spread = await Eventually.Until(() => Flows().Max() <= most);
        int[] flowsByRing = Flows();
        Volatile.Write(ref over.Value, true);
        await Task.WhenAll(flows);
        Assert.True(spread, $"moves {pool.FlowMoves}; flows by ring: {string.Join(' ', flowsByRing)}");
    }

    // A pool starts with one ring, and a flow stays where it resumed: all those that were there at first stayed there, next to the rings that the pool had added for them. How soon they are shared is for RegulationTests
    [Fact]
    public async Task Flows_that_all_began_on_one_ring_are_shared()
    {
        if (OperatingSystem.IsWindows() || Environment.ProcessorCount < 8)
            return; // as above
        const int Count = 128;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 8, Depth = 512, RingContendedWait = 2 });
        using RingFile file = RingFile.Open("/dev/zero", buffered: true, pool: pool);
        bool over = false;
        int[] rings = new int[Count];
        var started = new TaskCompletionSource<Task[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.True(pool.Rings[0].TryPost(new StartFlows(() => [.. Enumerable.Range(0, Count).Select(Flow)], started)));
        Task[] flows = await started.Task;
        int Most() => pool.Rings.Max(r => rings.Count(k => k == r.Index));
        bool shared = await Eventually.Until(() => Most() <= Count / 4);
        int most = Most();
        Volatile.Write(ref over, true);
        await Task.WhenAll(flows);
        Assert.True(shared, $"{most} of {Count} flows on one ring, {pool.FlowMoves} sent to another");

        async Task Flow(int flow)
        {
            using RingMemory buffer = RingMemory.Allocate(4096);
            while (!Volatile.Read(ref over))
            {
                await file.ReadAsync(0, buffer.Memory).ConfigureAwait(false);
                if (RingThread.Current is { } ring)
                    Volatile.Write(ref rings[flow], ring.Index);
            }
        }
    }

    private sealed class Waits(ManualResetEventSlim begun, ManualResetEventSlim goesOn) : RingWorkItem
    {
        public override void Execute()
        {
            begun.Set();
            goesOn.Wait();
        }
    }

    // A quiet pool has one active ring, which gives so many operations to the kernel at once. All that came before the next regulation waited for it, for good: an operation never leaves its ring
    [Fact]
    public async Task A_burst_has_more_rings_at_once_and_does_not_wait_for_the_regulation()
    {
        if (OperatingSystem.IsWindows())
            return; // no adaptive rings there
        await using var pool = new RingPool(new RingPoolOptions { Rings = 8, Depth = 4 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);
        using RingMemory memory = RingMemory.Allocate(64 * 4096);
        using ManualResetEventSlim begun = new(), goesOn = new();
        Assert.True(pool.Rings[0].TryPost(new Waits(begun, goesOn))); // it takes nothing meanwhile, nor regulates
        Assert.True(begun.Wait(Eventually.Guard));
        Assert.Equal(1, pool.ActiveRings);
        int[] active = new int[64];
        var reads = new Task<int>[active.Length];
        for (int i = 0; i < reads.Length; i++)
        {
            reads[i] = file.ReadAsync(i * 4096L, memory.Memory.Slice(i * 4096, 4096)).AsTask();
            active[i] = pool.ActiveRings;
        }

        goesOn.Set();
        Assert.All(await Task.WhenAll(reads).WaitAsync(Eventually.Guard), static read => Assert.Equal(4096, read));
        Assert.Equal([1, 1, 1, 1, 2], active[..5]); // the fifth finds four that wait
        Assert.Equal(8, active[^1]);
    }

    private sealed class StartFlows(Func<Task[]> start, TaskCompletionSource<Task[]> started) : RingWorkItem
    {
        public override void Execute() => started.SetResult(start());
    }

    private static async Task DeepFlow(RingFile file, int flow, StrongBox<bool> over, int[] rings)
    {
        using RingMemory buffer = RingMemory.Allocate(32 * 4096); // the file is unbuffered: aligned memory
        var inFlight = new Queue<ValueTask<int>>();
        long k = 0;
        while (true)
        {
            // Read k reuses the slot of read k - 32, already awaited
            while (inFlight.Count < 32 && !Volatile.Read(ref over.Value))
            {
                inFlight.Enqueue(file.ReadAsync((flow * 128 + k) % 1024 * 4096, buffer.Memory.Slice((int)(k % 32) * 4096, 4096)));
                k++;
            }

            if (inFlight.Count == 0)
                return;
            await inFlight.Dequeue().ConfigureAwait(false); // not the ring's context: resumed inline as ordinary code
            if (RingThread.Current is { } ring)
                Volatile.Write(ref rings[flow], ring.Index);
        }
    }

    [Fact]
    public async Task Code_started_on_a_ring_stays_on_it_even_when_it_is_slow()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 16, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);

        bool stayed = await pool.Run(async () =>
        {
            int thread = Environment.CurrentManagedThreadId;
            bool same = OnRingThread;
            for (int i = 0; i < 10; i++)
            {
                using (IoLease page = await file.ReadAsync(i * 4096L, 4096))
                    same &= Environment.CurrentManagedThreadId == thread;
#pragma warning disable EVA1003 // slow on purpose: code that asked for a ring keeps it
                Thread.Sleep(2);
#pragma warning restore EVA1003
            }

            return same;
        });

        Assert.True(stayed);
        Assert.Equal(0, pool.GetStatistics().HandedOverContinuations);
    }

    [Fact]
    public async Task In_the_adaptive_mode_awaiting_something_else_after_an_inline_resume_does_not_come_back_to_the_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 }.With(ExternalContinuations.Adaptive));
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);

        (bool onRingAfterRead, bool onRingAfterDelay) = await Task.Run(async () =>
        {
            using (IoLease page = await file.ReadAsync(0, 4096))
            {
            }

            bool afterRead = OnRingThread;
            await Task.Delay(5);
            return (afterRead, OnRingThread);
        });

        Assert.False(onRingAfterDelay, $"a timer continuation ran on a ring thread (after the read: on ring = {onRingAfterRead})");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_solo_flow_gets_the_same_results_through_direct_calls_and_through_the_ring(bool direct)
    {
        byte[] content = Content(10_000); // not a multiple of the sector size: the last read is short

        // A direct call slower than 1 ms (a loaded machine) suspends the direct path for a second, by design: then the
        // flow runs again on a fresh file and pool, at most three times.
        for (int attempt = 1; ; attempt++)
        {
            (int shortRead, string atEnd, bool written, long directOps) = await Flow(attempt);
            Assert.Equal(10_000 - 8192, shortRead);
            Assert.Equal("read 0 bytes", atEnd); // the end of the file, on both paths
            Assert.True(written);
            if (!direct)
            {
                Assert.Equal(0, directOps);
                return;
            }

            if (directOps >= 5)
                return;
            Assert.True(attempt < 3, $"only {directOps} direct operations, three times");
        }

        async Task<(int, string, bool, long)> Flow(int attempt)
        {
            string path = Path.Combine(_dir, $"solo-{direct}-{attempt}.bin");
            File.WriteAllBytes(path, content);
            // whatever the device (a CI runner's disk is slower than 1 ms): direct calls are what this test checks
            await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096, DirectIo = direct, DirectSlowMicroseconds = 1_000_000 });
            using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, pool: pool);

            (int shortRead, string atEnd, bool written) = await pool.Run(async () =>
            {
                // dependent reads, one after the other: once the file has its own handles (after 256 operations), a ring
                // with direct I/O stops using the ring
                for (int i = 0; i < 300; i++)
                {
                    int offset = i % 2 * 4096;
                    using IoLease page = await file.ReadAsync(offset, 4096);
                    Assert.Equal(4096, page.Length);
                    Assert.True(page.Span.SequenceEqual(content.AsSpan(offset, 4096)));
                }

                int tail;
                using (IoLease last = await file.ReadAsync(8192, 4096))
                {
                    tail = last.Length;
                    Assert.True(last.Span.SequenceEqual(content.AsSpan(8192)));
                }

                string end;
                try
                {
                    using IoLease beyond = await file.ReadAsync(12288, 4096);
                    end = $"read {beyond.Length} bytes";
                }
                catch (IoRingException e)
                {
                    end = $"error 0x{e.HResult:X8}";
                }

                using RingMemory memory = RingMemory.Allocate(4096);
                memory.GetSpan().Fill(0x5A);
                Assert.Equal(4096, await file.WriteAsync(4096, memory.Memory, writeThrough: true));
                Assert.Equal(4096, await file.WriteAsync(4096, memory.Memory));
                using IoLease check = await file.ReadAsync(4096, 4096);
                return (tail, end, check.Span.IndexOfAnyExcept((byte)0x5A) < 0);
            });

            return (shortRead, atEnd, written, pool.GetStatistics().DirectOperations);
        }
    }

    [Fact]
    public async Task Operations_issued_together_stay_concurrent_on_a_ring_with_direct_io()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);

        long directAfterPairs = await pool.Run(async () =>
        {
            for (int i = 0; i < 40; i++)
            {
                // two reads issued before either result is read: a ring must never run them one after the other
                ValueTask<IoLease> a = file.ReadAsync(i * 8192L, 4096);
                ValueTask<IoLease> b = file.ReadAsync(i * 8192L + 4096, 4096);
                using IoLease first = await a;
                using IoLease second = await b;
            }

            return pool.GetStatistics().DirectOperations;
        });

        Assert.Equal(0, directAfterPairs);
    }

    [Fact]
    public async Task Scans_read_large_chunks_whatever_the_size_of_the_pool_buffers()
    {
        byte[] content = Content((3 << 20) + 123);
        string path = Path.Combine(_dir, "scan.bin");
        File.WriteAllBytes(path, content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(path, pool: pool);

        var lengths = new List<int>();
        var copy = new MemoryStream();
        await foreach (IoBlock chunk in file.ScanAsync(0, -1, 1 << 20))
        {
            lengths.Add(chunk.Length);
            copy.Write(chunk.Span);
        }

        Assert.Equal([1 << 20, 1 << 20, 1 << 20, 123], lengths);
        Assert.Equal(content, copy.ToArray());
    }

    [Fact]
    public async Task A_queue_limit_refuses_operations_instead_of_queueing_them()
    {
        byte[] content = Content(4 << 20);
        string path = Path.Combine(_dir, "limit.bin");
        File.WriteAllBytes(path, content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 4, Buffers = 4, BufferSize = 4096, QueueLimit = 8 });
        using RingFile file = RingFile.Open(path, pool: pool);

        // 400 reads issued at once on one ring that keeps 4 in the kernel and lets 8 wait
        (int completed, int refused, bool intact) = await pool.Run(async () =>
        {
            var reads = new List<(long Offset, ValueTask<IoLease> Read)>();
            int refusedNow = 0;
            for (int i = 0; i < 400; i++)
            {
                try
                {
                    reads.Add((i * 4096L, file.ReadAsync(i * 4096L, 4096)));
                }
                catch (RingOverloadedException)
                {
                    refusedNow++;
                }
            }

            bool ok = true;
            foreach ((long offset, ValueTask<IoLease> read) in reads)
            {
                using IoLease page = await read;
                ok &= page.Span.SequenceEqual(content.AsSpan((int)offset, 4096));
            }

            return (reads.Count, refusedNow, ok);
        });

        Assert.True(intact);
        Assert.Equal(400, completed + refused);
        Assert.InRange(completed, 12, 20); // 4 in flight + 8 waiting, a little more if some completed meanwhile
        RingPoolStatistics statistics = pool.GetStatistics();
        Assert.Equal(refused, statistics.RefusedOperations);
        Assert.Equal(0, statistics.Waiting);
        Assert.Equal(0, statistics.InFlight);

        // the ring is idle again: nothing is refused
        using IoLease after = await file.ReadAsync(0, 4096);
        Assert.Equal(4096, after.Length);
    }

    // A ring watches the thread pool by counting what it hands over and what starts: a continuation that started
    // without being counted would look like a pool that stopped, for ever.
    [Fact]
    public async Task Every_continuation_handed_to_the_thread_pool_is_counted_when_it_starts()
    {
        string path = NewContentFile(4 << 20);
        foreach (ExternalContinuations mode in new[] { ExternalContinuations.Adaptive, ExternalContinuations.ThreadPool })
        {
            await using var pool = new RingPool(new RingPoolOptions { Rings = 4, Depth = 16, Buffers = 16, BufferSize = 4096 }.With(mode));
            using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: pool);
            using RingMemory record = RingMemory.Allocate(4096);
            int appended = 0;

            await Parallel.ForAsync(0, 48, new ParallelOptions { MaxDegreeOfParallelism = 48 }, async (task, _) =>
            {
                for (int i = 0; i < 300; i++)
                {
                    using (IoLease lease = await file.ReadAsync(((task * 31 + i) % 256) * 4096L, 4096))
                    {
                        if (i % 8 == 0)
                            Thread.SpinWait(20_000); // heavy enough to spend the ring's inline budget: the rest is handed over
                    }

                    if (i % 16 == 0 && task % 4 == 0) // a durable record now and then, as a journal writes them
                        await file.WriteAsync((2 << 20) + (Interlocked.Increment(ref appended) % 512) * 4096L, record.Memory, writeThrough: true);
                }

                long read = 0;
                await foreach (IoBlock block in file.ScanAsync(0, 1 << 20, chunkSize: 65536))
                    read += block.Length;
                Assert.Equal(1 << 20, read);
            });

            for (int wait = 0; wait < 200 && pool.Rings.Any(r => r.HandedOverNotStarted != 0); wait++)
                await Task.Delay(10);
            Assert.All(pool.Rings, ring => Assert.Equal(0, ring.HandedOverNotStarted));
            Assert.True(pool.GetStatistics().HandedOverContinuations > 0 || mode == ExternalContinuations.ThreadPool);
        }
    }

    // The consumer of a scan, a writer of durable records, and every caller of a pool asked to resume them on the thread pool
    // resume through the pool. With every worker blocked, they stopped with it (a new thread of the pool serves one
    // round of continuations, then takes a blocking item). A drainer, a thread of the library, now keeps them going.
    // Nothing is awaited while the pool is starved: the test must not need the pool it starves.
    [Fact]
    public async Task Consumers_that_resume_through_the_thread_pool_keep_going_when_it_is_starved()
    {
        string path = NewContentFile(8 << 20);
        RingPool defaults = new(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 16, BufferSize = 4096 });
        RingPool onThePool = new(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 16, BufferSize = 4096 }.With(ExternalContinuations.ThreadPool));
        RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: defaults);
        RingFile other = RingFile.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, pool: onThePool);
        const int Blockers = 2048;
        var gate = new ManualResetEventSlim();
        var blockersDone = new CountdownEvent(Blockers);
        using var done = new CountdownEvent(3);
        Exception? failure = null;
        long scanned = 0, appended = 0, read = 0;
        long drainedBefore = Volatile.Read(ref PoolContinuations.Drained);

        async Task Scan()
        {
            try
            {
                await foreach (IoBlock block in file.ScanAsync(0, 4 << 20, chunkSize: 16 << 10))
                    scanned += block.Length;
            }
            catch (Exception e)
            {
                failure = e;
            }
            finally
            {
                done.Signal();
            }
        }

        async Task Append()
        {
            try
            {
                using RingMemory record = RingMemory.Allocate(4096);
                for (int i = 0; i < 300; i++)
                    appended += await file.WriteAsync((4 << 20) + i * 4096L, record.Memory, writeThrough: true) == 4096 ? 1 : 0;
            }
            catch (Exception e)
            {
                failure = e;
            }
            finally
            {
                done.Signal();
            }
        }

        async Task Read()
        {
            try
            {
                using RingMemory memory = RingMemory.Allocate(4096);
                for (int i = 0; i < 300; i++)
                    read += await other.ReadAsync((i % 256) * 4096L, memory.Memory);
            }
            catch (Exception e)
            {
                failure = e;
            }
            finally
            {
                done.Signal();
            }
        }

        try
        {
            for (int k = 0; k < Blockers; k++)
                ThreadPool.UnsafeQueueUserWorkItem(static s => { s.Gate.Wait(); s.Done.Signal(); }, (Gate: gate, Done: blockersDone), preferLocal: false);
            Thread.Sleep(400); // every worker has taken a blocker

            // Started on a thread of their own: from their first await on, they go on wherever the library resumes them
            var starter = new Thread(() =>
            {
                _ = Scan();
                _ = Append();
                _ = Read();
            });
            starter.Start();
            starter.Join();
            Assert.True(done.Wait(TimeSpan.FromSeconds(30)), $"stopped with the pool: scanned {scanned:N0} bytes, {appended} appends, {read:N0} bytes read");
        }
        finally
        {
            gate.Set();

            // Not disposed before every blocker has run. The library resumes this method on its own threads, not through
            // the pool's queue: it could reach its end while blockers still waited in that queue, and the first one to
            // start then threw on a disposed gate, which killed the test host (the rest of the class went unreported).
            Assert.True(blockersDone.Wait(TimeSpan.FromSeconds(30)), $"{blockersDone.CurrentCount} blockers never ran: the thread pool did not recover");
            gate.Dispose();
            blockersDone.Dispose();
        }

        Assert.Null(failure);
        Assert.Equal(4 << 20, scanned);
        Assert.Equal(300, appended);
        Assert.Equal(300 * 4096, read);
        Assert.True(Volatile.Read(ref PoolContinuations.Drained) > drainedBefore, "no continuation went through a drainer");

        file.Dispose();
        other.Dispose();
        await defaults.DisposeAsync();
        await onThePool.DisposeAsync();
    }

    // A garbage collection stops every thread: the continuation that was running on a ring did not hold it for that
    // long. Charged to it, the ring stopped running continuations inline for 100 times the pause.
    [Fact]
    public async Task In_the_adaptive_mode_a_collection_during_an_inline_continuation_is_not_charged_to_it()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096 }.With(ExternalContinuations.Adaptive));
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        using var token = new CancellationTokenSource(); // cancellable: no read is a direct call (an idle ring completed
                                                         // them as they were issued, on two processors)
        int onRing = 0, reads = 0;
        var clock = Stopwatch.StartNew();
        await Task.Run(async () =>
        {
            for (; onRing < 6 && clock.Elapsed < Eventually.Guard; reads++)
            {
                await file.ReadAsync(reads % 256 * 4096L, memory.Memory, token.Token);
                if (RingPool.IsOnRingThread)
                {
                    onRing++;
                    GC.Collect(); // milliseconds, every thread stopped: far beyond the 400 µs of an overrun
                }
            }
        });

        Assert.True(onRing >= 6, $"precondition: only {onRing} of {reads} continuations ran on the ring");
        Assert.Equal(0, pool.GetStatistics().InlineOverruns);
        Assert.True(pool.Rings[0].InlinePauses > 0);
    }

    // A compilation on the ring's thread (the first call of a method) is not the continuation's time either: charged to it,
    // the first calls of an application's methods on a ring were overruns, and the ring stopped inlining for 100 times them
    [Fact]
    public async Task In_the_adaptive_mode_a_compilation_during_an_inline_continuation_is_not_charged_to_it()
    {
        string path = NewContentFile(1 << 20);
        int onRing = 0;
        TimeSpan compiled = default, wall = default;

        // The same code once first, on a pool of its own: the first resumption of this code on a ring does more than
        // compile (types to load), which is not what this test is about
        await using (RingPool warm = new(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096 }.With(ExternalContinuations.Adaptive)))
            await CompileOnTheRing(warm, [LargeMethod(-1)]);
        onRing = 0;
        compiled = wall = default;

        Action[] methods = Enumerable.Range(0, 6).Select(LargeMethod).ToArray(); // built here: only compiled on the ring
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096 }.With(ExternalContinuations.Adaptive));
        await CompileOnTheRing(pool, methods);

        async Task CompileOnTheRing(RingPool on, Action[] toCompile)
        {
            using RingFile file = RingFile.Open(path, pool: on);
            using RingMemory memory = RingMemory.Allocate(4096);
            using var token = new CancellationTokenSource(); // cancellable: no read is a direct call (an idle ring completed
                                                             // them as they were issued, on two processors)
            await Task.Run(async () =>
            {
                var clock = Stopwatch.StartNew();
                for (int i = 0; onRing < toCompile.Length && clock.Elapsed < Eventually.Guard; i++)
                {
                    await file.ReadAsync(i % 256 * 4096L, memory.Memory, token.Token);
                    if (RingPool.IsOnRingThread)
                    {
                        TimeSpan before = System.Runtime.JitInfo.GetCompilationTime(currentThread: true);
                        long start = System.Diagnostics.Stopwatch.GetTimestamp();
                        toCompile[onRing++](); // its first call: compiled now, on the ring's thread
                        wall += System.Diagnostics.Stopwatch.GetElapsedTime(start);
                        compiled += System.Runtime.JitInfo.GetCompilationTime(currentThread: true) - before;
                    }
                }
            });
        }

        Assert.True(onRing == methods.Length, $"precondition: only {onRing} of {methods.Length} continuations ran on the ring");
        Assert.True(wall > TimeSpan.FromMilliseconds(1) && compiled > wall * 0.8, $"precondition: {compiled.TotalMilliseconds:F2} ms compiled in {wall.TotalMilliseconds:F2} ms");
        Assert.True(pool.GetStatistics().InlineOverruns == 0, $"{pool.Rings[0].DebugState} ({compiled.TotalMilliseconds:F2} ms compiled in {wall.TotalMilliseconds:F2} ms)");
        Assert.True(pool.Rings[0].InlineExcused > 0);
    }

    /// <summary>A method whose compilation takes milliseconds and whose run takes microseconds: a long chain of branches.</summary>
    private static Action LargeMethod(int seed)
    {
        var method = new System.Reflection.Emit.DynamicMethod($"Large{seed}", typeof(void), Type.EmptyTypes, typeof(ConsumptionTests).Module);
        System.Reflection.Emit.ILGenerator il = method.GetILGenerator();
        il.DeclareLocal(typeof(int));
        il.DeclareLocal(typeof(int));
        for (int k = 0; k < 1500; k++)
        {
            System.Reflection.Emit.Label skip = il.DefineLabel();
            il.Emit(System.Reflection.Emit.OpCodes.Ldloc_0);
            il.Emit(System.Reflection.Emit.OpCodes.Ldc_I4, k * 7 + seed);
            il.Emit(System.Reflection.Emit.OpCodes.Add);
            il.Emit(System.Reflection.Emit.OpCodes.Stloc_0);
            il.Emit(System.Reflection.Emit.OpCodes.Ldloc_0);
            il.Emit(System.Reflection.Emit.OpCodes.Ldc_I4, k * 13);
            il.Emit(System.Reflection.Emit.OpCodes.Bgt, skip);
            il.Emit(System.Reflection.Emit.OpCodes.Ldloc_1);
            il.Emit(System.Reflection.Emit.OpCodes.Ldloc_0);
            il.Emit(System.Reflection.Emit.OpCodes.Xor);
            il.Emit(System.Reflection.Emit.OpCodes.Stloc_1);
            il.MarkLabel(skip);
        }

        il.Emit(System.Reflection.Emit.OpCodes.Ret);
        return method.CreateDelegate<Action>();
    }

    // Linux: a continuation whose thread is kept from the processor (five other threads share its CPU) is charged its own
    // time only. Charged the wall clock, 12 ms of work stretched to 32 to 36 ms was a hold past the 25 ms that mark a method faulty
    // and report the ring held: what a CPU quota did to rings that only loop
    [LinuxFact]
    public async Task In_the_adaptive_mode_a_continuation_kept_from_the_processor_is_charged_only_its_own_time()
    {
        int cpu = LastProcessor();
        bool stop = false;
        using var started = new CountdownEvent(5);
        var hogs = Enumerable.Range(0, 5).Select(_ => new Thread(() =>
        {
            Pin(cpu, out ulong _);
            started.Signal();
            while (!Volatile.Read(ref stop))
            {
            }
        }) { IsBackground = true }).ToArray();

        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 4, BufferSize = 4096 }.With(ExternalContinuations.Adaptive));
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        TimeSpan wall = default;
        using var token = new CancellationTokenSource(); // cancellable: no read is a direct call, each resumes a continuation
        try
        {
            foreach (Thread hog in hogs)
                hog.Start();
            Assert.True(started.Wait(TimeSpan.FromSeconds(10)));
            await Task.Run(async () =>
            {
                var clock = Stopwatch.StartNew();
                for (int i = 0; wall == default && clock.Elapsed < Eventually.Guard; i++)
                {
                    await file.ReadAsync(i % 256 * 4096L, memory.Memory, token.Token);
                    if (!RingPool.IsOnRingThread)
                        continue;
                    long start = System.Diagnostics.Stopwatch.GetTimestamp();
                    Pin(cpu, out ulong previous);
                    long cpuStart = ThreadCpuNanoseconds();
                    while (ThreadCpuNanoseconds() - cpuStart < 12_000_000)
                    {
                        // 12 ms of the thread's own work, on a processor it shares with five others
                    }

                    Restore(previous);
                    wall = System.Diagnostics.Stopwatch.GetElapsedTime(start);
                }
            });
        }
        finally
        {
            Volatile.Write(ref stop, true);
            foreach (Thread hog in hogs)
                hog.Join();
        }

        double charged = pool.Rings[0].MaxOverrunTicks * 1000.0 / System.Diagnostics.Stopwatch.Frequency;
        Assert.True(wall > TimeSpan.FromMilliseconds(25), $"precondition: the continuation took {wall.TotalMilliseconds:F1} ms");
        Assert.True(Volatile.Read(ref pool.ServiceRingHoldReports) == 0, $"reported held: {wall.TotalMilliseconds:F1} ms of wall clock, charged {charged:F1} ms");
        Assert.True(charged < 25, $"charged {charged:F1} ms for {wall.TotalMilliseconds:F1} ms of wall clock");
    }

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int sched_setaffinity(int pid, nint size, ref ulong mask);

    [System.Runtime.InteropServices.DllImport("libc", SetLastError = true)]
    private static extern int sched_getaffinity(int pid, nint size, out ulong mask);

    [System.Runtime.InteropServices.DllImport("libc")]
    private static extern int clock_gettime(int clock, out TimeSpec time);

    private struct TimeSpec
    {
        public long Seconds;
        public long Nanoseconds;
    }

    /// <summary>The last processor this thread may run on: a container may have been given others than the first ones.</summary>
    internal static int LastProcessor()
    {
        Assert.Equal(0, sched_getaffinity(0, sizeof(ulong), out ulong mask));
        return 63 - System.Numerics.BitOperations.LeadingZeroCount(mask);
    }

    /// <summary>The calling thread on processor <paramref name="cpu"/> only; its mask before, in <paramref name="previous"/>.</summary>
    internal static void Pin(int cpu, out ulong previous)
    {
        Assert.Equal(0, sched_getaffinity(0, sizeof(ulong), out previous));
        ulong mask = 1UL << cpu;
        Assert.Equal(0, sched_setaffinity(0, sizeof(ulong), ref mask));
    }

    internal static void Restore(ulong mask) => sched_setaffinity(0, sizeof(ulong), ref mask);

    private static long ThreadCpuNanoseconds() =>
        clock_gettime(3, out TimeSpec t) == 0 ? t.Seconds * 1_000_000_000 + t.Nanoseconds : 0; // CLOCK_THREAD_CPUTIME_ID

    [Fact]
    public async Task Thread_pool_callers_wake_a_sleeping_ring_through_its_inbox()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);

        for (int i = 0; i < 50; i++)
        {
            // each read starts on a thread-pool thread while the ring sleeps: posted (one CAS), the ring woken
            Assert.Equal(4096, await Task.Run(async () => await file.ReadAsync(i * 4096L, memory.Memory)));
            await Task.Delay(1);
        }

        SpinWait.SpinUntil(() => pool.GetStatistics().Operations >= 50, TimeSpan.FromSeconds(5)); // a ring counts a batch once it has resumed its awaiters
        RingPoolStatistics statistics = pool.GetStatistics();
        Assert.Equal(50, statistics.Operations);
        Assert.True(statistics.Wakeups >= 25, $"only {statistics.Wakeups} wake-ups for 50 reads posted to a sleeping ring");
    }

    [Fact]
    public async Task A_scan_grows_its_chunks_while_the_consumer_keeps_up_with_the_device()
    {
        byte[] content = Content(48 << 20);
        string path = Path.Combine(_dir, "fast.bin");
        File.WriteAllBytes(path, content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(path, pool: pool);

        // The scan grows each time the consumer finds no chunk ready. Whether it did was left to the machine: with one
        // processor the scheduler may run the ring and its worker before the consumer, which then finds the next chunk
        // ready (once in CI the scan stopped at 1 MiB). So the ring is held from the moment it woke the consumer until the
        // consumer waits again: it publishes nothing meanwhile, the consumer takes what is there and has to wait. Before the
        // first read too: a consumer slower than the device from the start never waited (once in CI, 512 KiB).
        RingThread ring = pool.Rings[0];
        var lengths = new List<int>();
        long position = 0;
        bool intact = true;
        IAsyncEnumerator<IoBlock> chunks = file.ScanAsync().GetAsyncEnumerator();
        await using (chunks)
        {
            HeldRing held = await Hold();
            try
            {
                while (true)
                {
                    ValueTask<bool> next = chunks.MoveNextAsync();
                    if (!next.IsCompleted)
                    {
                        held.Release();
                        var woken = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        ValueTaskAwaiter<bool> wait = next.GetAwaiter();
                        wait.UnsafeOnCompleted(woken.SetResult);
                        await woken.Task; // the chunk is not taken yet
                        held = await Hold();
                        if (!Take(wait)) // now it is, and the read ahead that asks for waits behind the held ring
                            break;
                    }
                    else if (!await next)
                    {
                        break;
                    }

                    IoBlock chunk = chunks.Current;
                    lengths.Add(chunk.Length);
                    intact &= chunk.Offset == position && chunk.Span.SequenceEqual(content.AsSpan((int)position, chunk.Length));
                    position += chunk.Length;
                }
            }
            finally
            {
                held.Release();
            }
        }

        Assert.True(intact);
        Assert.Equal(content.Length, position);
        Assert.Equal(128 << 10, lengths[0]);
        Assert.Equal(4 << 20, lengths.Max()); // a consumer that waits for the device: the chunks grow to the limit

        async Task<HeldRing> Hold()
        {
            var next = new HeldRing();
            Assert.True(ring.TryPost(next));
            await next.Started;
            return next;
        }
    }

    /// <summary>The result of a wait that has ended.</summary>
    private static bool Take(ValueTaskAwaiter<bool> ended) => ended.GetResult();

    /// <summary>Keeps its ring busy, so that the ring publishes nothing, until it is released.</summary>
    private sealed class HeldRing : RingWorkItem
    {
        private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim _release = new();

        public Task Started => _started.Task;

        public void Release() => _release.Set();

        public override void Execute()
        {
            _started.SetResult();
            _release.Wait(TimeSpan.FromSeconds(30));
        }
    }

    [Fact]
    public async Task A_scan_keeps_a_small_window_for_a_consumer_slower_than_the_device()
    {
        string path = NewContentFile(4 << 20);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(path, pool: pool);

        // The scan grows each time the consumer finds no chunk ready (the first time aside), from 128 KiB up to 4 MiB. A
        // consumer slower than the device asks for the next chunk once it is ready: it never waits, and the scan never
        // grows. Each chunk it takes lets the ring read the next one ahead. Before 14 December a window of one read
        // nothing ahead after a wait: a slow consumer always grew to 256 KiB, and it took a consumer that paused 20 ms per
        // chunk, against a read ahead that had to be faster (twice too slow in one scan on a Windows CI runner: 1 MiB).
        var lengths = new List<int>();
        var chunks = (BlockEnumerator)file.ScanAsync().GetAsyncEnumerator();
        await using (chunks)
        {
            while (await chunks.MoveNextAsync())
            {
                lengths.Add(chunks.Current.Length);
                Assert.True(await Eventually.Until(() => chunks.Ready), $"the chunk after {lengths.Count} was never read ahead");
            }
        }

        Assert.Equal(4 << 20, lengths.Sum());
        Assert.True(lengths.Max() == 128 << 10, $"a consumer slower than the device got chunks of {lengths.Max()} bytes ({string.Join(", ", lengths.Select(l => l >> 10))} KiB)");
    }

    [Fact]
    public async Task A_scan_on_its_consumers_ring_keeps_a_small_window_for_a_consumer_slower_than_the_device()
    {
        string path = NewContentFile(4 << 20);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(path, pool: pool);

        // The consumer lives on a ring: the scan runs there (direct mode), and the block it takes refills the window. Before
        // 14 December the window was refilled at the next call only: a window of one read nothing ahead, and it grew.
        var lengths = new List<int>();
        bool direct = false, readAhead = true;
        await pool.Run(async () =>
        {
            var chunks = (BlockEnumerator)file.ScanAsync().GetAsyncEnumerator();
            await using (chunks)
            {
                while (await chunks.MoveNextAsync())
                {
                    lengths.Add(chunks.Current.Length);
                    direct |= RingThread.Current is not null;
                    readAhead &= await Eventually.Until(() => chunks.Ready);
                }
            }
        });

        Assert.True(direct, "the consumer did not run on a ring");
        Assert.True(readAhead, $"a chunk was never read ahead ({lengths.Count} taken)");
        Assert.Equal(4 << 20, lengths.Sum());
        Assert.True(lengths.Max() == 128 << 10, $"a consumer slower than the device got chunks of {lengths.Max()} bytes ({string.Join(", ", lengths.Select(l => l >> 10))} KiB)");
    }

    [Fact]
    public async Task A_stream_copied_on_a_ring_stays_on_it_and_grows_its_chunks()
    {
        byte[] content = Content(48 << 20);
        string path = Path.Combine(_dir, "copy.bin");
        File.WriteAllBytes(path, content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(path, pool: pool);
        var sink = new RecordingStream();

        await pool.Run(async () =>
        {
            await using RingStream stream = file.CreateReadStream();
            await stream.CopyToAsync(sink);
        });

        Assert.Equal(content.Length, sink.Sizes.Sum(s => (long)s));
        Assert.True(sink.OffRing == 0, $"{sink.OffRing} of {sink.Sizes.Count} writes ran off the ring");
        Assert.True(sink.Sizes.Max() == 4 << 20, $"largest chunk {sink.Sizes.Max()}, {sink.Sizes.Count} writes");
    }

    private sealed class RecordingStream : Stream
    {
        public List<int> Sizes { get; } = [];

        public int OffRing { get; private set; }

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Sizes.Add(buffer.Length);
            if (!OnRingThread)
                OffRing++;
            return default;
        }

        public override bool CanRead => false;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override long Length => throw new NotSupportedException();

        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    // A service ring resumes ordinary code within a budget. A flow that a read had brought there, and that went on with a scan,
    // was taken for code that lives on the ring: no budget, no count, and a neighbour that waited 17 ms for its read
    [Fact]
    public async Task Ordinary_code_that_scans_from_a_service_ring_is_under_its_budget_as_any_other()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 }.With(ExternalContinuations.Adaptive));
        using RingFile file = RingFile.Open(NewContentFile(16 << 20), pool: pool);
        using var token = new CancellationTokenSource(); // no direct call: each read suspends
        var clock = Stopwatch.StartNew();
        do // the first time, the ring compiles this code, and does not charge it
        {
            (bool started, int onRing, int all) = await Task.Run(async () =>
            {
                for (int i = 0; !OnRingThread && clock.Elapsed < Eventually.Guard; i++)
                {
                    using IoLease page = await file.ReadAsync(i % 256 * 4096L, 4096, token.Token);
                }

                bool on = OnRingThread;
                int inline = 0, blocks = 0;
                await foreach (IoBlock block in file.ReadManyAsync(Enumerable.Range(0, 100).Select(i => i * 4096L).ToArray(), 4096))
                {
                    blocks++;
                    if (OnRingThread)
                        inline++;
                    for (long end = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 500; Stopwatch.GetTimestamp() < end;)
                    {
                        // 2 ms of work on each block
                    }
                }

                return (on, inline, blocks);
            }).WaitAsync(Eventually.Guard);
            Assert.True(started, "no continuation resumed on the ring");
            Assert.Equal(100, all);
            Assert.InRange(onRing, 0, 20); // one holds the ring, and the next ones go to the thread pool for a hundred times as long
        }
        while (pool.GetStatistics().InlineOverruns == 0 && clock.Elapsed < Eventually.Guard);

        Assert.True(pool.GetStatistics().InlineOverruns > 0, "the ring was held and nobody counted it");
    }

    // The windows of finished scans are kept in 32 places, a ring looking first at the one of its number. Code rings come after the
    // service rings: from 17 rings on, one of them looked beyond the last place, once all of them were taken, and the process ended
    [Theory]
    [InlineData(20)]
    [InlineData(40)]
    public async Task Scans_left_on_every_ring_of_a_large_pool_give_their_windows_back(int rings)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = rings, Depth = 8, Buffers = 0 });
        using RingFile file = RingFile.Open(NewContentFile(1 << 20), pool: pool);
        int open = 0;
        var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await pool.ForEachRing(async _ =>
        {
            await Task.WhenAll(Enumerable.Range(0, 4).Select(async _ =>
            {
                await foreach (IoBlock block in file.ScanAsync())
                {
                    if (Interlocked.Increment(ref open) == rings * 4)
                        all.SetResult();
                    await all.Task; // every scan has its window, more of them than there are places
                    break;
                }
            }));
        }).WaitAsync(Eventually.Guard);
        Assert.Equal(rings * 4, open);
    }

    [Fact]
    public async Task Many_concurrent_scans_and_streams_share_the_pool()
    {
        byte[] content = Content((2 << 20) + 4097);
        string path = Path.Combine(_dir, "many.bin");
        File.WriteAllBytes(path, content);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 4, BufferSize = 4096 });
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, pool: pool);

        byte[][] copies = await Task.WhenAll(Enumerable.Range(0, 12).Select(i => Task.Run(async () =>
        {
            var copy = new MemoryStream();
            if (i % 2 == 0)
            {
                await foreach (IoBlock chunk in file.ScanAsync(0, -1, 64 * 1024))
                    copy.Write(chunk.Span);
            }
            else
            {
                await using RingStream stream = file.CreateReadStream();
                await stream.CopyToAsync(copy);
            }

            return copy.ToArray();
        })));

        foreach (byte[] copy in copies)
            Assert.Equal(content, copy);
    }
}
