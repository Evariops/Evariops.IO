// These tests write code that lives on a ring and blocks, on purpose: that is what they measure
#pragma warning disable EVA1003

using System.Diagnostics;
using System.IO.Pipes;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// Ring code by contract (docs/rings/spec-ring-code.md): a ring serves callers or hosts code, never both; a service ring runs
/// no application code; code started with Run lives on a code ring and answers for itself. Whatever code holds its
/// thread, ordinary callers' operations do not wait for it.
/// </summary>
[Collection("Alone")]
public sealed class RingCodeTests : IAsyncLifetime
{
    private const int Blocks = 64;
    private const int Progress = 100;                                         // the reads of the others that end a hold
    private static readonly TimeSpan Block = TimeSpan.FromMilliseconds(200);   // 8 times the mark of a block (25 ms), whatever the ring takes off
    private static TimeSpan Guard => Eventually.Guard;

    // A hold used to last 600 ms, and the others' reads had to fit thresholds in it: each under 150 ms, more than 100 in
    // all. On a CI runner with two processors they did not: one thread of the .NET thread pool held, the pool started none
    // of the readers for the whole hold, and the ring had nothing to do (measured, 13 December). A hold now lasts until
    // what the test waits for has happened (the others' reads, a time far past a threshold), with a guard that only a
    // hang reaches: the tests see what the library does, not how fast the machine is.
    private int _reads; // the good consumers' reads, every flow

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-ringcode-" + Guid.NewGuid().ToString("N"));
    private string _path = "";

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _path = Path.Combine(_dir, "blocks.bin");
        byte[] content = new byte[Blocks * 4096];
        for (int b = 0; b < Blocks; b++)
            content.AsSpan(b * 4096, 4096).Fill((byte)b);
        File.WriteAllBytes(_path, content);
        return Task.CompletedTask;
    }

    public Task DisposeAsync()
    {
        Directory.Delete(_dir, recursive: true);
        return Task.CompletedTask;
    }

    private static bool OnRingThread => Thread.CurrentThread.Name?.StartsWith("Evariops.IO ring", StringComparison.Ordinal) == true;

    /// <summary>The ways code can hold the thread it runs on.</summary>
    public enum Hold
    {
        Sleeps, WaitsForALock, WaitsForAnEvent, WaitsForATask, Computes, BlocksInNativeCode, BlocksInASynchronousRead,
    }

    public static IEnumerable<object[]> Holds => Enum.GetValues<Hold>().Select(h => new object[] { h });

    [DllImport("kernel32", EntryPoint = "Sleep")]
    private static extern void NativeSleepWindows(uint milliseconds);

    [DllImport("libc", EntryPoint = "usleep")]
    private static extern int NativeSleepLinux(uint microseconds);

    /// <summary>
    /// Holds the thread the way <paramref name="hold"/> says until <paramref name="over"/> is true, or for
    /// <see cref="Guard"/>, and returns whether <paramref name="over"/> ended it. A thread of its own polls the condition,
    /// so that each kind of hold (a sleep, a lock, a wait in native code...) waits for it its own way.
    /// </summary>
    private static bool HoldUntil(Hold hold, Func<bool> over)
    {
        using var released = new ManualResetEventSlim();
        var task = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bool ended = false;
        var poller = new Thread(() =>
        {
            long until = Stopwatch.GetTimestamp() + (long)(Guard.TotalSeconds * Stopwatch.Frequency);
            while (!(ended = over()) && Stopwatch.GetTimestamp() < until)
                Thread.Sleep(1);
            released.Set();
            task.SetResult();
        }) { IsBackground = true };
        poller.Start();
        switch (hold)
        {
            case Hold.Sleeps:
                while (!released.IsSet)
                    Thread.Sleep(5);
                break;
            case Hold.WaitsForALock:
            {
                object gate = new();
                using var taken = new ManualResetEventSlim();
                var owner = new Thread(() =>
                {
                    lock (gate)
                    {
                        taken.Set();
                        released.Wait();
                    }
                });
                owner.Start();
                taken.Wait();
                lock (gate)
                {
                }

                owner.Join();
                break;
            }

            case Hold.WaitsForAnEvent:
                released.Wait();
                break;
            case Hold.WaitsForATask:
                task.Task.Wait();
                break;
            case Hold.Computes:
            {
                long x = 1;
                while (!released.IsSet)
                {
                    for (int i = 0; i < 10_000; i++)
                        x = x * 31 + i;
                }

                GC.KeepAlive(x);
                break;
            }

            case Hold.BlocksInNativeCode:
                while (!released.IsSet)
                {
                    if (OperatingSystem.IsWindows())
                        NativeSleepWindows(5);
                    else
                        NativeSleepLinux(5_000);
                }

                break;
            default:
            {
                // One system call that waits in the kernel: a read of a pipe that gets its byte once the hold is over
                using var server = new AnonymousPipeServerStream(PipeDirection.In);
                using var client = new AnonymousPipeClientStream(PipeDirection.Out, server.ClientSafePipeHandle);
                var writer = new Thread(() =>
                {
                    released.Wait();
                    client.WriteByte(1);
                });
                writer.Start();
                server.ReadByte();
                writer.Join();
                break;
            }
        }

        poller.Join();
        return ended;
    }

    /// <summary>True once the good consumers have made <paramref name="count"/> reads from now on.</summary>
    private Func<bool> OthersRead(int count)
    {
        int from = Volatile.Read(ref _reads);
        return () => Volatile.Read(ref _reads) - from >= count;
    }

    /// <summary>True once <paramref name="time"/> has passed from now on.</summary>
    private static Func<bool> Elapsed(TimeSpan time)
    {
        long until = Stopwatch.GetTimestamp() + (long)(time.TotalSeconds * Stopwatch.Frequency);
        return () => Stopwatch.GetTimestamp() >= until;
    }

    /// <summary>
    /// Good consumers: reads one after the other from thread-pool code, checked, until <paramref name="until"/>
    /// completes. Returns how many (each is counted in <see cref="_reads"/> as it completes).
    /// </summary>
    private async Task<int> ReadUntil(RingFile file, Task until, int seed)
    {
        await Task.Yield();
        int reads = 0;
        var random = new Random(seed);
        while (!until.IsCompleted)
        {
            int block = random.Next(Blocks);
            using (IoLease lease = await file.ReadAsync(block * 4096L, 4096))
            {
                Assert.Equal(4096, lease.Length);
                Assert.Equal((byte)block, lease.Span[0]);
                Assert.Equal((byte)block, lease.Span[4095]);
            }

            reads++;
            Interlocked.Increment(ref _reads);
        }

        return reads;
    }

    private async Task<int> ReadUntil(RingFile file, Task until, int flows, int seed) =>
        (await Task.WhenAll(Enumerable.Range(0, flows).Select(f => Task.Run(() => ReadUntil(file, until, seed + f))))).Sum();

    // ---- Misbehaving code next to ordinary callers -------------------------------------------------------

    [Theory]
    [MemberData(nameof(Holds))]
    public async Task Ring_code_that_holds_its_thread_does_not_delay_ordinary_callers(Hold hold)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        bool released = false;
        Task bad = pool.Run(async () =>
        {
            using IoLease lease = await file.ReadAsync(0, 4096);
            Assert.True(RingThread.Current is { IsCodeRing: true });
            released = HoldUntil(hold, OthersRead(Progress)); // its code ring held until the ordinary callers have read
            using IoLease after = await file.ReadAsync(4096, 4096); // the code goes on, on its ring
            Assert.Equal(1, after.Span[0]);
            Assert.True(RingThread.Current is { IsCodeRing: true });
        });
        int reads = await ReadUntil(file, bad, flows: 4, seed: 1);
        await bad;

        Assert.True(released, $"{hold}: ordinary callers made fewer than {Progress} reads in {Guard.TotalSeconds:N0} s while ring code held its thread ({reads} in all)");
    }

    /// <summary>ResumeMode.ThreadPool, through its public option: a service ring runs no application code.</summary>
    private static RingPoolOptions Strict(RingPoolOptions options) => options with { Resume = ResumeMode.ThreadPool };

    // A piece of ring code posted by the ring's own code (a yield, a task that completes on the ring): 40 bytes each before.
    [Fact]
    public async Task Yields_on_a_ring_allocate_nothing()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        long allocated = await pool.Run(async () =>
        {
            for (int i = 0; i < 100; i++)
                await Task.Yield();
            long least = long.MaxValue;
            for (int round = 0; round < 5; round++) // the least of them: the ring allocates a few KB now and then, for itself
            {
                long before = GC.GetAllocatedBytesForCurrentThread();
                for (int i = 0; i < 1000; i++)
                    await Task.Yield();
                least = Math.Min(least, GC.GetAllocatedBytesForCurrentThread() - before);
            }

            return least;
        });
        Assert.True(allocated < 4096, $"{allocated} bytes allocated by 1,000 yields");
    }

    // Its body was wrapped in a second method, to make up a result: 88 bytes more than for a body that has one
    [Fact]
    public async Task Code_without_a_result_costs_no_more_to_start_than_code_with_one()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        await Task.Factory.StartNew(() =>
        {
            Func<ValueTask> plain = static () => default;
            Func<ValueTask<int>> withResult = static () => new(1);
            long without = Least(() => pool.Run(plain)), with = Least(() => pool.Run(withResult));
            Assert.True(without <= with, $"{without} bytes without a result, {with} with one");
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        static long Least(Func<Task> run) // of the calling thread, which allocates what there is to: the bodies end at once
        {
            long least = long.MaxValue;
            for (int i = 0; i < 200; i++)
            {
                long before = GC.GetAllocatedBytesForCurrentThread();
                Task task = run();
                least = Math.Min(least, GC.GetAllocatedBytesForCurrentThread() - before);
                task.GetAwaiter().GetResult();
            }

            return least;
        }
    }

    // The pool knows which service rings are held by one bit each, in a 64-bit word: beyond 64 rings a held ring was
    // neither marked nor avoided. Refused, rather than half protected
    [Fact]
    public async Task A_pool_has_at_most_64_rings()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new RingPool(new RingPoolOptions { Rings = 65 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new RingPool(new RingPoolOptions { Rings = -1 }));
        await using var pool = new RingPool(new RingPoolOptions { Rings = 64, Buffers = 0 });
        Assert.Equal(64, pool.RingCount);
    }

    [Fact]
    public async Task The_resume_mode_is_the_ring_by_default_and_only_a_named_mode_is_accepted()
    {
        Assert.Equal(ResumeMode.Ring, new RingPoolOptions().Resume);
        Assert.Throws<ArgumentOutOfRangeException>(() => new RingPool(new RingPoolOptions { Rings = 1, Resume = (ResumeMode)7 }));
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Resume = ResumeMode.ThreadPool });
        Assert.Equal(ResumeMode.ThreadPool, pool.Options.Resume);
    }

    [Theory]
    [MemberData(nameof(Holds))]
    public async Task Under_strict_isolation_ordinary_code_that_holds_its_thread_after_an_await_does_not_delay_other_callers(Hold hold)
    {
        await using var pool = new RingPool(Strict(new RingPoolOptions { Rings = 1 }));
        using RingFile file = RingFile.Open(_path, pool: pool);
        bool heldOnRing = false, released = false;
        Task bad = Task.Run(async () =>
        {
            using (IoLease lease = await file.ReadAsync(0, 4096))
                heldOnRing = OnRingThread;
            released = HoldUntil(hold, OthersRead(Progress)); // a thread of the pool held until the others have read
        });
        int reads = await ReadUntil(file, bad, flows: 4, seed: 2);
        await bad;

        Assert.False(heldOnRing, "an ordinary caller resumed on a ring thread");
        Assert.True(released, $"{hold}: other callers made fewer than {Progress} reads in {Guard.TotalSeconds:N0} s while a caller held its thread ({reads} in all)");
    }

    // The default mode: ordinary code that holds its thread after an await, on the service ring that resumed it, holds that
    // ring once. The others of the ring wait that long at most, once; its async method is then handed over for a hundred
    // times as long (FaultyCode), so the same code holding again delays nobody (docs/rings/spec-ring-code.md). The test used to
    // time the others' reads (none slower than a hold, at most 4 slower than half a hold): it now looks where the second
    // hold runs, and whether the others read meanwhile.
    [Theory]
    [InlineData(Hold.Sleeps)]
    [InlineData(Hold.Computes)]
    [InlineData(Hold.WaitsForATask)]
    public async Task Ordinary_code_that_holds_its_thread_after_an_await_delays_the_others_of_its_ring_once(Hold hold)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Task.Run(async () =>
        {
            for (int i = 0; i < 200; i++) // warm: the ring's first pieces are compiled now, not during the measure
            {
                using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096);
            }
        });
        await Task.Delay(200); // past the suspension a compilation may have caused

        using var token = new CancellationTokenSource(); // cancellable: no read of the misbehaving code is a direct call
        int attempts = 0;
        bool firstOnRing = false, secondOnRing = false, released = false;
        var clock = Stopwatch.StartNew();
        Task bad = Task.Run(async () =>
        {
            // Its first continuation that resumes on the ring holds it, far past the mark of a block (one may go to the
            // thread pool instead: the turn's budget spent by the others' continuations, or the ring's backoff after a
            // preemption of a few milliseconds)
            while (!firstOnRing && clock.Elapsed < Guard)
            {
                attempts++;
                using IoLease lease = await file.ReadAsync(0, 4096, token.Token);
                firstOnRing = OnRingThread;
                if (firstOnRing)
                    HoldUntil(hold, Elapsed(Block));
            }

            // The same method again: handed over now, wherever its hold runs the others go on
            using (IoLease lease = await file.ReadAsync(4096, 4096, token.Token))
                secondOnRing = OnRingThread;
            released = HoldUntil(hold, OthersRead(Progress));
        });
        int reads = await ReadUntil(file, bad, flows: 4, seed: 30);
        await bad;

        Assert.True(firstOnRing, $"none of {attempts} continuations resumed on the ring: nothing measured");
        Assert.False(secondOnRing, $"{hold}: the method held the ring, and resumed on it again");
        Assert.True(released, $"{hold}: the others made fewer than {Progress} reads in {Guard.TotalSeconds:N0} s during the second hold ({reads} in all)");
    }

    // The backoff after an overrun is the async method's, on every ring: handed over, the misbehaving flow comes back
    // through the round robin to another ring, which hands it over too (before, each ring it reached held it once more:
    // with the default number of rings, some ring was held several times a second). The other code of the rings still
    // resumes inline meanwhile (before, the ring that was held handed everyone's code over during its backoff).
    // The hold used to be 30 ms, 5 past the mark: what a ring takes off a hold (collections, compilations, the wait for a
    // processor) made it no block on a busy machine with two processors, and the method held a second ring. And the test
    // counted the others' continuations handed over, which the preemptions of a small CI machine raise on their own (a
    // seventh to a third of them). The hold is now 8 times the mark, and the test starts a flow of the others' code on
    // the ring that was held, once its peers have handed the method over: before, that ring shed all of it for 100 times
    // the hold. (Only a flow started there tells: the others' flows on it, shed once by the turn the hold ended, may go
    // on elsewhere through the round robin, and leave it nothing to inline.)
    // The ring marks the method once the continuation has returned, and that continuation has already sent the flow on:
    // on two processors its next read completed on another ring, which ran it before the mark (a second hold, once in 12
    // runs). And a ring may not charge a block at all (what it takes off a hold may include time from before it). The
    // flow waits for the mark before its next read, blocks again if none comes, and the holds counted are the later ones.
    [Fact(Skip = RuntimeAsync.NoBoxes)]
    public async Task A_method_that_held_a_ring_is_handed_over_by_every_ring_and_the_others_stay_inline()
    {
        // Every ring active, and no direct call of a ring: each read of the others is a continuation, inline or handed over
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4, AdaptiveRings = false, DirectIo = false });
        using RingFile file = RingFile.Open(_path, pool: pool);
        async Task Reads(int f, Task until)
        {
            var random = new Random(50 + f);
            while (!until.IsCompleted)
            {
                using IoLease lease = await file.ReadAsync(random.Next(Blocks) * 4096L, 4096);
            }
        }

        // Warm: compiled now, not during the measure (a compilation in a continuation is an overrun too, which hands its
        // method over for a hundred times as long), then forgotten
        Task warm = Task.Delay(300);
        await Task.WhenAll(Enumerable.Range(0, 4).Select(f => Task.Run(() => Reads(f, warm))));
        await Task.Delay(200);
        pool.Faulty.Clear();

        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task others = Task.WhenAll(Enumerable.Range(0, 4).Select(f => Task.Run(() => Reads(f, done.Task))));
        RingThread? held = null; // the ring whose block marked the method
        int holds = 0, holdsAfter = 0, after = 0;
        long overrunsWithBlock = 0; // of that ring, the block included
        var clock = Stopwatch.StartNew();
        Task bad = Task.Run(async () =>
        {
            // Until a continuation resumes on a ring and its block marks the method (one may be handed over: the turn's
            // budget spent by the others, or a ring's backoff after a preemption of a few milliseconds), then 11 more reads
            for (int k = 0; after < 11 && (held is not null || clock.Elapsed < Guard); k++)
            {
                RingThread? blocked = null;
                int faultyBefore = 0;
                using (IoLease lease = await file.ReadAsync((k % Blocks) * 4096L, 4096))
                {
                    if (OnRingThread)
                    {
                        holds++;
                        if (held is not null)
                            holdsAfter++;
                        blocked = RingThread.Current!;
                        faultyBefore = pool.Faulty.Count();
                        if (held is null)
                            overrunsWithBlock = Volatile.Read(ref blocked.InlineOverruns) + 1;
                        Thread.Sleep(Block); // a block: its method handed over by every ring for 100 times as long
                    }
                }

                if (held is not null)
                    after++;
                await Task.Yield(); // its next read starts from the thread pool: the round robin, another ring
                if (blocked is not null && held is null && await Eventually.Until(() => pool.Faulty.Count() > faultyBefore, TimeSpan.FromSeconds(1)))
                    held = blocked;
            }
        });
        await bad;
        Assert.True(held is not null, $"no ring marked the method in {holds} holds: nothing measured");
        Assert.True(holdsAfter == 0, $"the misbehaving method held a ring {holdsAfter} times in the {after} reads after its block, on 4 rings");

        // Another method, started on the ring that was held: its continuations run there, ordinary code resumed inline.
        // A ring in its backoff sheds each of them (and the flow keeps its ring: it comes back to be shed again). Should
        // the method be handed over instead, a preemption of 25 ms charged to it on Windows, that is no shed of the ring.
        async Task<int> Probe()
        {
            int onIt = 0;
            for (int i = 0; i < 100; i++)
            {
                using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096).ConfigureAwait(false); // not the ring's code
                if (RingThread.Current == held)
                    onIt++;
            }

            return onIt;
        }

        // On a busy machine the ring may be in the backoff of another overrun than the block, and rightly so: a preemption
        // of a few milliseconds, charged to the continuation it fell in (once in 40 runs). Its count of overruns tells:
        // the test asks again once that backoff is over (a second at most). A backoff of the block itself, the defect,
        // lasts 20 s and is no other overrun.
        long shed, faulty;
        int probeOnRing;
        clock.Restart();
        while (true)
        {
            long shedBefore = Volatile.Read(ref held!.Shed), faultyBefore = Volatile.Read(ref held.FaultyHandOffs);
            var started = new TaskCompletionSource<Task<int>>(TaskCreationOptions.RunContinuationsAsynchronously);
            Assert.True(held.TryPost(new StartOn<Task<int>>(Probe, started)));
            probeOnRing = await await started.Task;
            shed = Volatile.Read(ref held.Shed) - shedBefore;
            faulty = Volatile.Read(ref held.FaultyHandOffs) - faultyBefore;
            if (shed < 50 || Volatile.Read(ref held.InlineOverruns) <= overrunsWithBlock || clock.Elapsed > TimeSpan.FromSeconds(8))
                break;
            await Task.Delay(100);
        }

        done.SetResult();
        await others;

        Assert.True(shed < 50, $"the ring that was held shed {shed} continuations while other code started on it read 100 times ({probeOnRing} resumed on it, {faulty} handed over as faulty): it backed off; {held.DebugState}");
    }

    private sealed class StartOn<T>(Func<T> start, TaskCompletionSource<T> started) : RingWorkItem
    {
        public override void Execute() => started.SetResult(start());
    }

    // ---- Code rings ---------------------------------------------------------------------------------------

    [Fact]
    public async Task A_pool_that_hosts_no_ring_code_starts_no_code_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Task.WhenAll(Enumerable.Range(0, 8).Select(f => Task.Run(async () =>
        {
            for (int i = 0; i < 50; i++)
            {
                using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096);
            }
        })));

        Assert.Empty(pool.CodeRings);
        // A ring counts a batch of completions once it has resumed their awaiters: the last ones may not be counted yet
        SpinWait.SpinUntil(() => pool.GetStatistics().Operations >= 400, TimeSpan.FromSeconds(5));
        Assert.True(pool.GetStatistics().Operations >= 400, $"{pool.GetStatistics().Operations} operations");
    }

    [Fact]
    public async Task Ordinary_operations_never_reach_a_code_ring_and_ring_code_issues_into_its_own()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        const int Reads = 200;

        Task ringCode = pool.Run(async () =>
        {
            RingThread home = RingThread.Current!;
            for (int i = 0; i < Reads; i++)
            {
                using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096);
                Assert.Same(home, RingThread.Current); // the code keeps its ring, and its thread
            }
        });
        Task ordinary = Task.WhenAll(Enumerable.Range(0, 4).Select(f => Task.Run(async () =>
        {
            for (int i = 0; i < Reads; i++)
            {
                using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096);
                Assert.False(RingThread.Current is { IsCodeRing: true }); // ordinary code: a service ring at most, never a code ring
            }
        })));
        await Task.WhenAll(ringCode, ordinary);

        RingThread code = Assert.Single(pool.CodeRings);
        SpinWait.SpinUntil(() => Volatile.Read(ref code.Completions) >= Reads, TimeSpan.FromSeconds(5)); // a ring counts a batch once it has resumed its awaiters
        Assert.Equal(Reads, Volatile.Read(ref code.Completions)); // the ring code's reads, nobody else's
        Assert.Equal(0, code.HandedOver);
    }

    [Fact]
    public async Task Ring_code_keeps_its_thread_across_awaits_even_when_it_is_slow()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        bool same = await pool.Run(async () =>
        {
            int thread = Environment.CurrentManagedThreadId;
            bool stayed = true;
            for (int i = 0; i < 30; i++)
            {
                using (IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096))
                    stayed &= Environment.CurrentManagedThreadId == thread && SynchronizationContext.Current is RingSynchronizationContext;
                if (i % 10 == 0)
                    Thread.Sleep(5); // slow on purpose: nothing moves it
            }

            return stayed;
        });

        Assert.True(same);
    }

    [Fact]
    public async Task Ring_code_that_awaits_its_ring_s_operations_without_the_context_keeps_its_thread_past_the_budget()
    {
        // Every read through the ring (no direct call, which would complete it in line): its continuation is signaled
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, DirectIo = false });
        using RingFile file = RingFile.Open(_path, pool: pool);
        int moved = await pool.Run(async () =>
        {
            int thread = Environment.CurrentManagedThreadId, away = 0;
            for (int i = 0; i < 30; i++)
            {
                using (IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096).ConfigureAwait(false))
                    away += Environment.CurrentManagedThreadId == thread ? 0 : 1;
                if (i % 10 == 0)
                    Thread.Sleep(5); // fifty budgets of the ring's turn: ordinary code would be handed to the thread pool
            }

            return away;
        });

        Assert.Equal(0, moved);
    }

    [Fact]
    public async Task Ring_code_never_runs_in_parallel_with_other_ring_code_of_its_ring_and_ordinary_callers_go_on_meanwhile()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        int inside = 0, overlaps = 0, stepsWhileHeld = 0;
        long heldFrom = 0, heldUntil = 0;

        // Written without synchronization of its own, as the guide allows: what one body does between two awaits is
        // never interleaved with what another body of the same ring does
        void Step()
        {
            if (Interlocked.Increment(ref inside) != 1)
                Interlocked.Increment(ref overlaps);
            long now = Stopwatch.GetTimestamp();
            if (Volatile.Read(ref heldFrom) != 0 && now > Volatile.Read(ref heldFrom) && Volatile.Read(ref heldUntil) == 0)
                Interlocked.Increment(ref stepsWhileHeld);
            Interlocked.Decrement(ref inside);
        }

        var stop = new TaskCompletionSource();
        Task[] bodies = Enumerable.Range(0, 3).Select(b => pool.Run(async () =>
        {
            while (!stop.Task.IsCompleted)
            {
                using IoLease lease = await file.ReadAsync(b * 4096L, 4096);
                Step();
            }
        })).ToArray();

        bool released = false;
        Task holder = pool.Run(async () =>
        {
            using IoLease lease = await file.ReadAsync(0, 4096);
            Interlocked.Increment(ref inside);
            Volatile.Write(ref heldFrom, Stopwatch.GetTimestamp());
            released = HoldUntil(Hold.Sleeps, OthersRead(Progress)); // its ring held until ordinary callers have read
            Volatile.Write(ref heldUntil, Stopwatch.GetTimestamp());
            if (Interlocked.Decrement(ref inside) != 0)
                Interlocked.Increment(ref overlaps);
        });

        int reads = await ReadUntil(file, holder, flows: 2, seed: 3);
        await holder;
        await Task.Delay(50);
        stop.SetResult();
        await Task.WhenAll(bodies);

        Assert.Equal(0, overlaps);
        Assert.Equal(0, stepsWhileHeld); // the shared fate of ring code that signed the same contract (limit 2)
        Assert.True(released, $"ordinary code made fewer than {Progress} reads in {Guard.TotalSeconds:N0} s while ring code held its ring ({reads} in all)");
    }

    [Fact]
    public async Task Code_rings_are_created_once_each_whoever_asks_first()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        var start = new ManualResetEventSlim();
        Task<int>[] runs = Enumerable.Range(0, 64).Select(i => Task.Factory.StartNew(() =>
        {
            start.Wait();
            return pool.Run(async () =>
            {
                using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096);
                return RingThread.Current!.Index;
            });
        }, TaskCreationOptions.LongRunning).Unwrap()).ToArray();
        start.Set();
        int[] homes = await Task.WhenAll(runs);

        Assert.Equal(4, pool.CodeRings.Count());
        Assert.All(homes, index => Assert.InRange(index, pool.RingCount, pool.RingSlots - 1));
        SpinWait.SpinUntil(() => pool.CodeRings.Sum(r => Volatile.Read(ref r.Completions)) >= 64, TimeSpan.FromSeconds(5)); // a ring counts a batch once it has resumed its awaiters
        Assert.Equal(64, pool.CodeRings.Sum(r => Volatile.Read(ref r.Completions)));
    }

    [Fact]
    public async Task Run_on_a_disposed_pool_throws_and_disposal_waits_for_ring_code()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        var release = new ManualResetEventSlim();
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task holding = pool.Run(async () =>
        {
            using IoLease lease = await file.ReadAsync(0, 4096);
            held.SetResult();
            release.Wait(); // holds its code ring until the test lets it go
        });
        await held.Task.WaitAsync(TimeSpan.FromSeconds(10));

        ValueTask disposing = pool.DisposeAsync();
        await Task.Delay(100);
        Assert.False(disposing.IsCompleted); // a held code ring is stopped when its code returns (limit 5)
        release.Set();
        await disposing.AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        await holding;
        Assert.Throws<ObjectDisposedException>(() => { _ = pool.Run(() => ValueTask.CompletedTask); });
    }

    // ---- Service rings run no application code -----------------------------------------------------------

    [Fact]
    public async Task In_the_default_mode_thread_pool_callers_resume_on_the_service_ring_that_completed_their_read()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 16, BufferSize = 4096 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        int underRingContext = 0;
        int[] onServiceRing = await Task.WhenAll(Enumerable.Range(0, 8).Select(f => Task.Run(async () =>
        {
            int count = 0;
            for (int i = 0; i < 100; i++)
            {
                using IoLease lease = await file.ReadAsync(((f + i) % Blocks) * 4096L, 4096);
                if (RingThread.Current is { IsCodeRing: false })
                {
                    count++;
                    // Without the ring's context: what this code awaits next does not come back to the ring on its own
                    if (SynchronizationContext.Current is RingSynchronizationContext)
                        Interlocked.Increment(ref underRingContext);
                }
            }

            return count;
        })));

        Assert.True(onServiceRing.Sum() > 0, "no continuation resumed inline on a service ring");
        Assert.Equal(0, underRingContext);
        Assert.True(pool.GetStatistics().InlineContinuations > 0);
        Assert.Empty(pool.CodeRings);
    }

    [Fact]
    public async Task Under_strict_isolation_thread_pool_callers_never_resume_on_a_ring()
    {
        await using var pool = new RingPool(Strict(new RingPoolOptions { Rings = 2, Depth = 16, Buffers = 16, BufferSize = 4096 }));
        using RingFile file = RingFile.Open(_path, pool: pool);
        int[] onRing = await Task.WhenAll(Enumerable.Range(0, 8).Select(f => Task.Run(async () =>
        {
            int count = 0;
            for (int i = 0; i < 100; i++)
            {
                using IoLease lease = await file.ReadAsync(((f + i) % Blocks) * 4096L, 4096);
                if (OnRingThread)
                    count++;
            }

            return count;
        })));

        RingPoolStatistics statistics = pool.GetStatistics();
        Assert.Equal(0, onRing.Sum());
        Assert.Equal(0, statistics.InlineContinuations);
        Assert.True(statistics.HandedOverContinuations + statistics.DirectOperations > 0);
    }

    /// <summary>Records the thread every post comes from: the application's code, which a ring never runs.</summary>
    private sealed class RecordingContext : SynchronizationContext
    {
        public readonly List<string?> PostedFrom = [];

        public override void Post(SendOrPostCallback d, object? state)
        {
            lock (PostedFrom)
                PostedFrom.Add(Thread.CurrentThread.Name);
            ThreadPool.QueueUserWorkItem(_ => d(state));
        }
    }

    [Fact]
    public async Task The_context_of_an_awaiter_is_posted_from_the_thread_pool_never_from_a_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        var context = new RecordingContext();
        int Posted()
        {
            lock (context.PostedFrom)
                return context.PostedFrom.Count;
        }

        // Only a read that completes after its await posts: a cancellable token makes none a direct call, and the reads go
        // on until one has posted (an idle ring completed all 10 before their await, on two processors)
        using var token = new CancellationTokenSource();
        var clock = Stopwatch.StartNew();
        await Task.Run(async () =>
        {
            SynchronizationContext.SetSynchronizationContext(context);
            for (int i = 0; (i < 10 || Posted() == 0) && clock.Elapsed < Eventually.Guard; i++)
            {
                // a fresh await each time: the context is captured, then posted to when the read completes on the ring
                using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096, token.Token);
                SynchronizationContext.SetSynchronizationContext(context);
            }
        });

        lock (context.PostedFrom)
        {
            Assert.NotEmpty(context.PostedFrom);
            Assert.DoesNotContain(context.PostedFrom, name => name?.StartsWith("Evariops.IO ring", StringComparison.Ordinal) == true);
        }
    }

    // ---- Direct calls of ordinary code ---------------------------------------------------------------------

    // Strict isolation: an asynchronous call never blocks its caller for the I/O. A caller that held a lock across the
    // start of a write would otherwise hold it for the whole write (the defect found with the first application)
    [Fact]
    public async Task Under_strict_isolation_a_solo_flow_never_blocks_its_own_thread_in_an_io()
    {
        await using var pool = new RingPool(Strict(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 }));
        using RingFile file = RingFile.Open(_path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        await Task.Run(async () =>
        {
            for (int i = 0; i < 400; i++)
            {
                Assert.Equal(4096, await file.ReadAsync(i % Blocks * 4096L, memory.Memory));
                Assert.Equal(4096, await file.WriteAsync(i % Blocks * 4096L, memory.Memory, writeThrough: true));
            }
        });

        Assert.Equal(0, Volatile.Read(ref pool.Rings[0].DirectOps)); // the service ring makes no direct call, and the caller none either (no such path)
    }
}

/// <summary>A held ring says so (docs/rings/spec-ring-code.md): counted when the code returns, reported with its name while it lasts.</summary>
[Collection("Alone")]
public sealed class HeldRingTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-held-" + Guid.NewGuid().ToString("N"));
    private string _path = "";

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _path = Path.Combine(_dir, "blocks.bin");
        File.WriteAllBytes(_path, new byte[64 * 4096]);
        return Task.CompletedTask;
    }

    public Task DisposeAsync()
    {
        Directory.Delete(_dir, recursive: true);
        return Task.CompletedTask;
    }

    /// <summary>Collects the events of the library while it lives.</summary>
    private sealed class Listener : System.Diagnostics.Tracing.EventListener
    {
        public readonly List<string> Held = [];

        protected override void OnEventSourceCreated(System.Diagnostics.Tracing.EventSource source)
        {
            if (source.Name == "Evariops-IO-Rings")
                EnableEvents(source, System.Diagnostics.Tracing.EventLevel.Warning);
        }

        protected override void OnEventWritten(System.Diagnostics.Tracing.EventWrittenEventArgs e)
        {
            if (e.EventName == "RingCodeHeld")
            {
                lock (Held)
                    Held.Add($"{e.Payload![3]}|{e.Payload[4]}|{e.Payload[2]:F0}");
            }
        }
    }

    /// <summary>
    /// A ring knows what it runs, to name it if it is held. Once that has returned, a ring with nothing more to run knew it still: what the last piece had made lived for as long as the ring slept,
    /// as did the connection of an answer that nobody disposed.
    /// </summary>
    [Theory]
    [InlineData("ordinary code")]
    [InlineData("ring code")]
    [InlineData("a request")]
    public async Task A_ring_at_rest_keeps_nothing_of_the_code_it_ran(string kind)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        var made = new List<WeakReference>();
        for (int i = 0; i < 20; i++) // ordinary code may go to the thread pool: one of them ends on the ring
            made.Add(await Task.Run(() => Run(pool, file, kind)));
        Assert.True(await Eventually.Until(() =>
        {
            GC.Collect();
            return made.TrueForAll(m => !m.IsAlive);
        }, TimeSpan.FromSeconds(10)), $"{made.Count(m => m.IsAlive)} of what the code made is still there");

        [MethodImpl(MethodImplOptions.NoInlining)]
        static async Task<WeakReference> Run(RingPool pool, RingFile file, string kind)
        {
            WeakReference? made = null;
            if (kind == "ordinary code")
                made = new WeakReference(await Make(file));
            else if (kind == "ring code")
                await pool.Run(async () => { made = new WeakReference(await Make(file)); });
            else
                await pool.Run(() => // as the code of a request, once what made it due is over
                {
                    made = RunSoon();
                    return ValueTask.CompletedTask;
                });
            return made!;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        static WeakReference RunSoon()
        {
            object state = new();
            RingThread.Current!.RunSoon(static (object? _) => { }, state, null, request: true);
            return new WeakReference(state);
        }

        static async Task<object> Make(RingFile file)
        {
            using (IoLease lease = await file.ReadAsync(0, 4096))
            {
            }

            return new object();
        }
    }

    // The report while the hold lasts comes from a peer, at its regulation. An idle peer regulates once a second, and a
    // watch right after a collection is skipped: one skipped watch made the report come at the end instead (seen once in
    // a full run). A peer kept busy looks every 10 ms, so the report comes while the hold lasts. Its code yields, and reads
    // nothing: a disk that keeps a read for as long as the hold leaves it asleep, and the report came at the end (once, on a runner).
    [Fact(Skip = RuntimeAsync.NoBoxes)]
    public async Task Ring_code_that_holds_its_ring_is_reported_with_its_name_while_it_lasts()
    {
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);

        bool done = false;
        Task busyPeer = pool.Run(async () => // the first code ring: the holder gets the second one
        {
            while (!Volatile.Read(ref done))
                await Task.Yield();
        });

        async ValueTask HoldsItsRing()
        {
            using (IoLease lease = await file.ReadAsync(0, 4096))
            {
            }

            Thread.Sleep(300); // well past the 25 ms that are reported: the busy peer looks many times meanwhile
        }

        await pool.Run(HoldsItsRing);
        Volatile.Write(ref done, true);
        await busyPeer;

        // Run completes as the body returns: the ring counts the hold a moment later, as it leaves the piece
        RingPoolStatistics statistics = pool.GetStatistics();
        for (int wait = 0; wait < 200 && statistics.RingCodeHeldMilliseconds < 250; wait++)
        {
            await Task.Delay(10);
            statistics = pool.GetStatistics();
        }

        Assert.True(statistics.RingCodeHolds >= 1);
        Assert.True(statistics.RingCodeHeldMilliseconds >= 250, $"held {statistics.RingCodeHeldMilliseconds:N0} ms");
        Assert.Equal(1, statistics.RingCodeHoldReports); // once per hold: while it lasted, not again when it ended
        lock (listener.Held)
        {
            string report = Assert.Single(listener.Held, h => h.Contains("HoldsItsRing"));
            Assert.StartsWith("True|", report); // still holding it when reported
        }
    }

    [Fact]
    public async Task A_hold_too_short_to_report_is_still_counted_when_the_code_returns()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        async ValueTask Piece(int sleep)
        {
            using (IoLease lease = await file.ReadAsync(0, 4096))
            {
            }

            Thread.Sleep(sleep); // 10 ms: above the 400 µs that count, below the 25 ms that are reported
        }

        await pool.Run(() => Piece(0)); // compiled on the way, with the ring's first pieces: not what is measured
        await pool.Run(static () => default(ValueTask));
        RingPoolStatistics before, after;
        int tries = 0;
        do // a sleep of 10 ms can last past the 25 ms on a loaded machine, on Windows above all: that hold is rightly reported
        {
            before = pool.GetStatistics();
            await pool.Run(() => Piece(10));
            await pool.Run(static () => default(ValueTask)); // begun once the ring left the piece: counted by then, and reported if it was to be
            after = pool.GetStatistics();
        }
        while (after.RingCodeHeldMilliseconds - before.RingCodeHeldMilliseconds >= 25 && ++tries < 20);

        Assert.True(after.RingCodeHolds > before.RingCodeHolds);
        Assert.Equal(before.RingCodeHoldReports, after.RingCodeHoldReports);
    }

    [Fact]
    public async Task Healthy_ring_code_is_never_reported()
    {
        // The process's code run first by a pool of its own: run alone, the test's first pieces also paid the runtime's first
        // calls (types loaded, stubs resolved: 32 to 45 holds counted, where its compilations are taken off), which the tests
        // before it had paid in the suite. What is measured is the first pieces of new rings, and of the test's own code.
        await using (var first = new RingPool(new RingPoolOptions { Rings = 2 }))
        {
            using RingFile warming = RingFile.Open(_path, buffered: true, pool: first);
            await first.ForEachRing(async ring =>
            {
                for (int i = 0; i < 2000; i++)
                {
                    using IoLease lease = await warming.ReadAsync((i % 64) * 4096L, 4096);
                }
            });
        }

        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        // Buffered: nearly every read is a direct call on its ring's thread, and an unbuffered one waits for the device. A
        // wait that lasts is reported while it lasts, as a hold of the piece of code that issued it (one that never returns
        // must show): 88 ms in warm code on a CI runner, likely the 31 to 33 ms seen before too. From the page cache, the
        // clock sees the code alone.
        using RingFile file = RingFile.Open(_path, buffered: true, pool: pool);
        Task Reads() => pool.ForEachRing(async ring =>
        {
            for (int i = 0; i < 2000; i++)
            {
                using IoLease lease = await file.ReadAsync((i % 64) * 4096L, 4096);
            }
        });

        await Reads(); // the first pieces of a new ring and of new code are compiled on the way: a hold or two each
        RingPoolStatistics warm = pool.GetStatistics();
        long warmUp = warm.RingCodeHolds;
        // Reports counted from here: a piece that compiles may be reported while it lasts, by another thread, which cannot
        // take off the ring thread's compilation time (ReportIfHeld)
        long warmReports = warm.RingCodeHoldReports;
        await Reads();

        RingPoolStatistics statistics = pool.GetStatistics();
        string reports;
        lock (listener.Held)
            reports = string.Join(" ; ", listener.Held);
        Assert.True(statistics.RingCodeHoldReports == warmReports, $"reported ({warmReports} while warming up): {reports}");
        Assert.True(warmUp <= 10, $"{warmUp} holds while two rings warmed up (compiling their first pieces)");
        Assert.True(statistics.RingCodeHolds - warmUp <= 4, $"{statistics.RingCodeHolds - warmUp} holds of 4,000 pieces of warm code that never blocks (a preemption or an interrupt may count a few)");
        // The piece that ended the reads may be there still, its thread preempted by this one (seen on one processor)
        Assert.True(await Eventually.Until(() => pool.GetStatistics().HeldCodeRings == 0), "a code ring still held");
    }

    [Fact]
    public async Task Run_places_new_code_on_a_ring_that_its_code_does_not_hold()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        var holding = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new ManualResetEventSlim();
        Task holder = pool.Run(async () =>
        {
            using (IoLease lease = await file.ReadAsync(0, 4096))
            {
            }

            holding.SetResult(RingThread.Current!.Index);
            release.Wait();
        });
        int held = await holding.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Task.Delay(5); // past the 400 µs from which a ring counts as held

        var placed = new List<int>();
        for (int i = 0; i < 4; i++)
            placed.Add(await pool.Run(() => ValueTask.FromResult(RingThread.Current!.Index)).WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(1, pool.GetStatistics().HeldCodeRings);
        release.Set();
        await holder;

        Assert.DoesNotContain(held, placed);
    }
}

/// <summary>
/// A service ring held by the ordinary code it resumed inline (the default mode) says so, and the pool routes around it
/// (docs/rings/spec-ring-code.md): nothing is written on the hot path for it; a peer sees a ring that does not wait for work and
/// whose turns stopped.
/// </summary>
[Collection("Alone")]
public sealed class ServiceRingHoldTests : IAsyncLifetime
{
    private const int Blocks = 64;
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-servicehold-" + Guid.NewGuid().ToString("N"));
    private string _path = "";

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _path = Path.Combine(_dir, "blocks.bin");
        byte[] content = new byte[Blocks * 4096];
        for (int b = 0; b < Blocks; b++)
            content.AsSpan(b * 4096, 4096).Fill((byte)b);
        File.WriteAllBytes(_path, content);
        return Task.CompletedTask;
    }

    public Task DisposeAsync()
    {
        Directory.Delete(_dir, recursive: true);
        return Task.CompletedTask;
    }

    private sealed class Listener : System.Diagnostics.Tracing.EventListener
    {
        public readonly List<(bool Ongoing, string Code, string Hint)> Held = [];
        public readonly List<string> Details = []; // pool, ring, milliseconds of each report

        protected override void OnEventSourceCreated(System.Diagnostics.Tracing.EventSource source)
        {
            if (source.Name == "Evariops-IO-Rings")
                EnableEvents(source, System.Diagnostics.Tracing.EventLevel.Warning);
        }

        protected override void OnEventWritten(System.Diagnostics.Tracing.EventWrittenEventArgs e)
        {
            if (e.EventName == "OrdinaryCodeHeld")
            {
                lock (Held)
                {
                    Held.Add(((bool)e.Payload![3]!, (string)e.Payload[4]!, (string)e.Payload[5]!));
                    Details.Add($"pool {e.Payload[0]} ring {e.Payload[1]} {(double)e.Payload[2]!:F1} ms at {DateTime.UtcNow:HH:mm:ss.fff}");
                }
            }
        }
    }

    private static async Task Warm(RingFile file)
    {
        await Task.WhenAll(Enumerable.Range(0, 4).Select(f => Task.Run(async () =>
        {
            for (int i = 0; i < 200; i++)
            {
                using IoLease lease = await file.ReadAsync(((f + i) % Blocks) * 4096L, 4096);
            }
        })));
        await Task.Delay(200); // past the suspension a compilation may have caused
    }

    /// <summary>
    /// Code that lives on a ring and reads until <paramref name="until"/> completes: a ring that works, so that it watches the
    /// others every 10 ms (the adaptive rings may put every ordinary flow on the held ring, and an idle ring sleeps up to a second).
    /// </summary>
    private static Task Watcher(RingPool pool, RingFile file, Task until) => pool.Run(async () =>
    {
        for (int i = 0; !until.IsCompleted; i++)
        {
            using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096);
        }
    });

    /// <summary>Flows of reads from thread-pool code until <paramref name="until"/> completes.</summary>
    private static Task Busy(RingFile file, Task until, int flows) => Task.WhenAll(Enumerable.Range(0, flows).Select(f => Task.Run(async () =>
    {
        for (int i = 0; !until.IsCompleted; i++)
        {
            using IoLease lease = await file.ReadAsync(((f * 7 + i) % Blocks) * 4096L, 4096);
        }
    })));

    /// <summary>
    /// Starts <paramref name="code"/> from the thread pool until its first continuation resumes inline on a service ring:
    /// one may go to the thread pool instead (the turn's budget spent by other continuations, the backoff left by an
    /// earlier hold), and then it does not hold anything. Compilations are no longer a cause (not charged since
    /// 10 December); measured then, 2 to 3 calls in 35 still took more than one attempt (up to 4 on Linux): a placement
    /// that depends on time, which the tests cannot remove.
    /// <para>Attempts overlap: one whose read has not resumed within 50 ms is not over, and may resume on a ring after the
    /// next one did, even once the test has gone on. Only the first on a ring acts: <paramref name="code"/> is given what
    /// it takes there, true for that attempt only, and the others return. Before, a late attempt acted too: under load on
    /// two processors, the deadlock test deadlocked a second ring in 3 runs of 15, and in 1 of 15 measured an attempt
    /// that had held nothing (on a Windows runner, most likely, new flows waited behind a ring that a late attempt
    /// deadlocked after they were sent there). Returned: every attempt, done once the one that acted is.</para>
    /// </summary>
    private static async Task<Task> OnAServiceRing(Func<Func<bool>, Task> code)
    {
        int taken = 0;
        bool Take() => Interlocked.CompareExchange(ref taken, 1, 0) == 0;
        var attempts = new List<Task>();
        long start = Environment.TickCount64;
        while (Volatile.Read(ref taken) == 0)
        {
            Assert.True(Environment.TickCount64 - start < Eventually.Guard.TotalMilliseconds, "No attempt resumed on a service ring");
            if (attempts.Count > 0)
                await Task.Delay(20); // the backoff after an overrun lasts 100 times the overrun: some seconds, for a ring that waited for its processor
            attempts.Add(Task.Run(() => code(Take)));
            await Task.WhenAny(attempts[^1], Task.Delay(50));
        }

        return Task.WhenAll(attempts);
    }

    [Fact(Skip = RuntimeAsync.NoBoxes)]
    public async Task A_service_ring_held_by_ordinary_code_is_reported_while_it_lasts_and_named_when_it_returns()
    {
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Warm(file);

        bool heldOnRing = false;
        async Task HoldsItsServiceRing(Func<bool> take)
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (onRing && take())
            {
                // Held until a peer reported it (5 s at most), then a little longer: a fixed 300 ms was not always
                // enough for a peer to run its watch while the first suite of a fresh process loads every processor
                Volatile.Write(ref heldOnRing, true);
                var held = Stopwatch.StartNew();
                while (held.ElapsedMilliseconds < 5000 && !ReportedWhileHeld())
                    Thread.Sleep(10);
                Thread.Sleep(50);
            }
        }

        bool ReportedWhileHeld()
        {
            lock (listener.Held) // the listener hears every pool of the process: wait for this code's report
                return listener.Held.Exists(h => h.Ongoing && h.Code.Contains("HoldsItsServiceRing"));
        }

        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task keepBusy = Task.WhenAll(Watcher(pool, file, done.Task), Busy(file, done.Task, flows: 8));
        Task bad = await OnAServiceRing(HoldsItsServiceRing);
        await bad;
        done.SetResult();
        await keepBusy;
        Assert.True(heldOnRing, "the code did not resume on a service ring: nothing measured");
        Assert.True(await Eventually.Until(() => pool.HeldServiceRings == 0), "The ring is held still");
        Assert.True(await Eventually.Until(() => Reported(ongoing: true)), "It is not reported while it lasts"); // by a peer, named
        Assert.True(await Eventually.Until(() => Reported(ongoing: false)), "It is not reported as it returns"); // which the ring does once it says that it is free

        bool Reported(bool ongoing)
        {
            lock (listener.Held)
                return listener.Held.Exists(h => h.Ongoing == ongoing && h.Code.Contains("HoldsItsServiceRing"));
        }
    }

    private sealed class OverrunListener : System.Diagnostics.Tracing.EventListener
    {
        public readonly List<(int Pool, string Code, double Milliseconds)> Overruns = [];

        protected override void OnEventSourceCreated(System.Diagnostics.Tracing.EventSource source)
        {
            if (source.Name == "Evariops-IO-Rings")
                EnableEvents(source, System.Diagnostics.Tracing.EventLevel.Informational);
        }

        protected override void OnEventWritten(System.Diagnostics.Tracing.EventWrittenEventArgs e)
        {
            if (e.EventName == "OrdinaryCodeOverran")
            {
                lock (Overruns)
                    Overruns.Add(((int)e.Payload![0]!, (string)e.Payload[3]!, (double)e.Payload[2]!));
            }
        }
    }

    // An overrun far below the 25 ms of OrdinaryCodeHeld: counted by the meter, and named by an informational event
    [Fact(Skip = RuntimeAsync.NoBoxes)]
    public async Task An_overrun_shorter_than_a_held_ring_is_named()
    {
        using var listener = new OverrunListener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Warm(file);

        async Task OverrunsItsRing(Func<bool> take)
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (onRing && take())
            {
                var spent = Stopwatch.StartNew();
                while (spent.Elapsed.TotalMilliseconds < 2)
                {
                    // computes 2 ms on the ring
                }
            }
        }

        bool Named()
        {
            lock (listener.Overruns)
                return listener.Overruns.Exists(o => o.Pool == pool.Id && o.Code.Contains("OverrunsItsRing") && o.Milliseconds >= 2);
        }

        // A collection during the 2 ms makes the overrun not charged, and a wait for a processor charges it less than 2 ms
        // (once in 5 runs of the suite, 10 attempts were not enough): try again until it is named
        var clock = Stopwatch.StartNew();
        int attempts = 0;
        while (!Named() && clock.Elapsed < Eventually.Guard)
        {
            attempts++;
            await await OnAServiceRing(OverrunsItsRing);
            await Task.Delay(300); // the backoff after an overrun: 100 times 2 ms
        }

        string seen;
        lock (listener.Overruns)
            seen = string.Join("; ", listener.Overruns.Where(o => o.Pool == pool.Id).Select(o => $"{o.Code} {o.Milliseconds:F2} ms"));
        Assert.True(Named(), $"no OrdinaryCodeOverran event named the method in {attempts} attempts; overruns of the pool: {seen}");
    }

    // A collection during a long hold is taken off it, not the whole hold forgiven: before, a hold during which the
    // collector ran was neither counted, nor followed by a backoff, nor named when it returned
    [Fact(Skip = RuntimeAsync.NoBoxes)]
    public async Task A_hold_during_which_a_collection_ran_is_still_counted_and_named()
    {
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Warm(file);
        long overrunsBefore = pool.GetStatistics().InlineOverruns;

        bool heldOnRing = false;
        TimeSpan paused = default, heldFor = default;
        async Task HoldsThroughACollection(Func<bool> take)
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (onRing && take())
            {
                Volatile.Write(ref heldOnRing, true);
                // 300 ms besides the collection: past the 25 ms mark whatever else the ring takes off (with 30 + 30 ms, a
                // collection of 70 ms and a wait for a processor made it no hold, 3 runs in 6 on two processors)
                var held = Stopwatch.StartNew();
                Thread.Sleep(150);
                TimeSpan pausedBefore = GC.GetTotalPauseDuration();
                GC.Collect(2, GCCollectionMode.Forced, blocking: true);
                paused = GC.GetTotalPauseDuration() - pausedBefore;
                Thread.Sleep(150);
                heldFor = held.Elapsed;
            }
        }

        await await OnAServiceRing(HoldsThroughACollection);

        // This await may resume inside the very continuation that held the ring, before the ring counts it: wait for it
        bool Named()
        {
            lock (listener.Held)
                return listener.Held.Exists(h => !h.Ongoing && h.Code.Contains("HoldsThroughACollection"));
        }

        for (int i = 0; i < 100 && (pool.GetStatistics().InlineOverruns == overrunsBefore || !Named()); i++)
            await Task.Delay(10);

        Assert.True(heldOnRing, "the code did not resume on a service ring: nothing measured");
        Assert.True(pool.GetStatistics().InlineOverruns > overrunsBefore, $"the hold was not counted (held {heldFor.TotalMilliseconds:F1} ms, collection {paused.TotalMilliseconds:F1} ms)");
        lock (listener.Held)
            Assert.Contains(listener.Held, h => !h.Ongoing && h.Code.Contains("HoldsThroughACollection"));
    }

    // Ordinary code resumed on a ring that waits synchronously for an operation of that very ring deadlocks it: only that
    // thread could complete the operation. Nothing can end it; the pool's disposal no longer waits for it for ever: it
    // returns with an exception that names the code (before, DisposeAsync never returned, and a hung test suite needed a
    // dump to find why). The deadlocked ring's thread stays blocked for the rest of the process: a test of this kind leaks it.
    [Fact(Skip = RuntimeAsync.NoBoxes)]
    public async Task Disposing_a_pool_whose_ring_is_deadlocked_by_ordinary_code_names_the_code_instead_of_hanging()
    {
        // No direct calls: on an idle ring the read that deadlocks could run as a synchronous call on the ring's own
        // thread, and complete (the test failed so, most often with the threads engine). Every ring active: a ring the
        // adaptive rings left aside sends the read to another, which completes it (2 runs in 3 on two processors)
        // And no registered buffer: the pool is never freed, and its slabs would stay pinned against the locked-memory
        // limit of the process for the tests after it (MetricsTests registers 4 MiB of an 8 MiB limit)
        var pool = new RingPool(new RingPoolOptions { Rings = 2, AdaptiveRings = false, DirectIo = false, RegisteredBuffers = false });
        string copy = Path.Combine(Path.GetTempPath(), "evariops-io-deadlock-" + Guid.NewGuid().ToString("N") + ".bin"); // stays open: outside the folder cleaned
        File.Copy(_path, copy);
        RingFile file = RingFile.Open(copy, pool: pool);
        await Warm(file);

        bool deadlocked = false;
        async Task WaitsForItsOwnRing(Func<bool> take)
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (onRing && take())
            {
                Volatile.Write(ref deadlocked, true);
#pragma warning disable EVA1001 // the defect this test is about
                file.ReadAsync(4096, 4096).AsTask().Wait(); // issued on this ring, which waits here: never completes
#pragma warning restore EVA1001
            }
        }

        _ = OnAServiceRing(WaitsForItsOwnRing);
        for (int i = 0; i < 500 && !Volatile.Read(ref deadlocked); i++)
            await Task.Delay(10);
        Assert.True(Volatile.Read(ref deadlocked), "the code did not resume on a service ring");

        var stopwatch = Stopwatch.StartNew();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(async () => await pool.DisposeAsync());
        Assert.Contains("WaitsForItsOwnRing", error.Message);
        Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(15), $"the disposal took {stopwatch.Elapsed}");
    }

    // The table of methods handed over after a long hold is the pool's: a method that held a ring of one pool is not
    // handed over by another pool (before, the table was the process's, and every pool handed it over for 100 times the hold)
    [Fact(Skip = RuntimeAsync.NoBoxes)]
    public async Task A_method_that_held_a_ring_of_one_pool_still_resumes_inline_in_another()
    {
        // No direct calls: one read at a time on an idle pool runs as a synchronous call on the caller's thread, and no
        // ring resumes the method, nor hands it over (the test failed so on an idle machine, the rings not kept active)
        await using var first = new RingPool(new RingPoolOptions { Rings = 2, DirectIo = false });
        await using var second = new RingPool(new RingPoolOptions { Rings = 2, DirectIo = false });
        using RingFile inFirst = RingFile.Open(_path, pool: first);
        using RingFile inSecond = RingFile.Open(_path, pool: second);
        await Warm(inFirst);
        await Warm(inSecond);

        bool held = false;
        async Task ReadsThenMayHold(RingFile file, Func<bool>? take)
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (take is not null && onRing && take())
            {
                Thread.Sleep(200); // far beyond the 25 ms that put a method in the table (40 ms was not, once on two processors)
                Volatile.Write(ref held, true);
            }
        }

        // Held until the first pool marks the method: a ring may not charge a hold (what it takes off may include time
        // from before it)
        var clock = Stopwatch.StartNew();
        while (first.Faulty.Count() == 0 && clock.Elapsed < Eventually.Guard)
        {
            Volatile.Write(ref held, false);
            await await OnAServiceRing(take => ReadsThenMayHold(inFirst, take));
            Assert.True(held, "the code did not resume on a service ring of the first pool");
            await Eventually.Until(() => first.Faulty.Count() > 0, TimeSpan.FromSeconds(1));
        }

        // The method is in the first pool's table, for 20 s: handed over there. Not by a count of reads: a ring in the
        // backoff of a preemption hands over whatever it completes, for up to a second, without looking at the table
        clock.Restart();
        while (first.AllRings.Sum(r => r.FaultyHandOffs) == 0 && clock.Elapsed < TimeSpan.FromSeconds(8))
            await ReadsThenMayHold(inFirst, take: null);

        long handedOverBefore = second.AllRings.Sum(r => r.FaultyHandOffs);
        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(async () =>
        {
            for (int i = 0; i < 50; i++)
                await ReadsThenMayHold(inSecond, take: null);
        })));

        Assert.True(first.AllRings.Sum(r => r.FaultyHandOffs) > 0, "the first pool did not hand the method over");
        Assert.Equal(handedOverBefore, second.AllRings.Sum(r => r.FaultyHandOffs));
    }

    // A ring that wakes from its idle sleep (a second at most) is not held: before, it watched itself on its way out of
    // the sleep, saw no turn since the watch that found it asleep, and reported itself held for up to a second
    [Theory]
    [InlineData(ResumeMode.Ring)]
    [InlineData(ResumeMode.ThreadPool)]
    public async Task An_idle_pool_reports_no_held_ring(ResumeMode mode)
    {
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Resume = mode });
        await Task.Run(async () =>
        {
            using RingFile file = RingFile.Open(_path, pool: pool);
            using IoLease lease = await file.ReadAsync(0, 4096); // the rings have worked once
        }); // in a task of its own: the test goes on off the rings (xunit's context), and a ring that ran it would not be idle

        var heldAt = new List<int>();
        for (int i = 0; i < 30; i++) // three seconds: each ring wakes from its sleep about three times
        {
            if (pool.HeldServiceRings != 0)
                heldAt.Add(i * 100);
            await Task.Delay(100);
        }

        string reports;
        lock (listener.Held)
            reports = string.Join(" ; ", listener.Held.Select(h => $"{h.Ongoing} {h.Code}")) + " | " + string.Join(" ; ", listener.Details) + $" | this pool {pool.Id}";
        Assert.True(Volatile.Read(ref pool.ServiceRingHoldReports) == 0, $"reported: {reports}");
        Assert.True(heldAt.Count == 0, $"held seen at {string.Join(", ", heldAt)} ms; reported: {reports}");
    }

    [Fact]
    public async Task A_healthy_load_holds_no_service_ring()
    {
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Warm(file);

        // Linux takes off the time a ring's thread waited for a processor (its run delay); elsewhere it cannot be read, and a
        // ring kept from the processor looks held: 16 flows on two processors had one reported on a Windows CI runner. There
        // the load is no larger than the processors.
        int flows = OperatingSystem.IsLinux() ? 16 : Math.Min(16, Environment.ProcessorCount);

        // One second of three without a report will do: a virtual machine stops for a moment now and then, and nothing in it
        // counts that, on Linux either. With four flows on Windows, one ring, then both, were still reported; with 16 on
        // Linux, one was on an ARM CI runner. What the library itself takes for a hold, it reports in each second.
        const int windows = 3;
        for (int i = 0; i < windows; i++)
        {
            long before = Volatile.Read(ref pool.ServiceRingHoldReports);
            await Busy(file, Task.Delay(1000), flows);
            if (Volatile.Read(ref pool.ServiceRingHoldReports) == before)
                return;
        }

        string reports;
        lock (listener.Held)
            reports = string.Join(" ; ", listener.Held.Select(h => $"{h.Ongoing} {h.Code}"));
        Assert.Fail($"reported in each of {windows} s ({flows} flows): {reports}");
    }

    // Linux: a ring kept from the processor for tens of milliseconds, by a CPU quota or by other threads, is not held by the
    // code it runs. The kernel counts such a wait once it has ended: a ring that looked meanwhile saw no wait, reported the
    // other one held and sent its callers elsewhere.
    [LinuxFact]
    public async Task A_ring_that_waits_for_a_processor_is_not_reported_while_it_waits()
    {
        int cpu = ConsumptionTests.LastProcessor();
        bool stop = false;
        using var started = new CountdownEvent(6);
        var hogs = Enumerable.Range(0, 6).Select(_ => new Thread(() =>
        {
            ConsumptionTests.Pin(cpu, out ulong _);
            started.Signal();
            while (!Volatile.Read(ref stop))
            {
            }
        }) { IsBackground = true }).ToArray();
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Warm(file);
        long longest = 0;
        var window = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task watcher = Watcher(pool, file, window.Task);
        try
        {
            Array.ForEach(hogs, hog => hog.Start());
            Assert.True(started.Wait(Eventually.Guard));
            await (await OnAServiceRing(Loops)).WaitAsync(Eventually.Guard);
            await Task.Yield(); // this goes on on the ring, where to wait for those threads would hold it
        }
        finally
        {
            Volatile.Write(ref stop, true);
            Array.ForEach(hogs, hog => hog.Join());
            window.SetResult();
        }

        await watcher;
        string[] reports; // of code: a ring may wait for what another thread compiles, which waits for a processor too, and that is not said of any code
        lock (listener.Held)
            reports = [.. listener.Held.Zip(listener.Details, static (h, d) => $"{h.Ongoing} {h.Code} {d}").Where(r => r.Contains($"pool {pool.Id} ", StringComparison.Ordinal) && !r.Contains("no code of the application", StringComparison.Ordinal))];
        Assert.True(TimeSpan.FromTicks(longest).TotalMilliseconds > 50, $"precondition: the ring waited {TimeSpan.FromTicks(longest).TotalMilliseconds:F0} ms at most");
        Assert.True(reports.Length == 0, $"reported: {string.Join(" ; ", reports)}");

        async Task Loops(Func<bool> take)
        {
            using (IoLease lease = await file.ReadAsync(0, 4096))
            {
            }

            if (RingThread.Current is not { IsCodeRing: false } || !take())
                return;
            // A small part of a processor that seven threads share: it waits for some hundreds of milliseconds, then runs now and then
            Interop.Linux.setpriority(Interop.Linux.PRIO_PROCESS, (uint)Interop.Linux.gettid(), 10);
            ConsumptionTests.Pin(cpu, out ulong previous);
            var clock = System.Diagnostics.Stopwatch.StartNew();
            TimeSpan last = default, most = default;
            while (last < TimeSpan.FromMilliseconds(600))
            {
                TimeSpan now = clock.Elapsed;
                most = now - last > most ? now - last : most;
                last = now;
            }

            ConsumptionTests.Restore(previous);
            Volatile.Write(ref longest, most.Ticks);
        }
    }

    // A flow alone on its ring: each read is a direct call of the ring, issued by the continuation of the previous one,
    // so the whole run is one turn of the ring. That is the ring serving the flow, not code holding it (it was reported
    // held for the whole run before direct calls counted as progress).
    [Fact]
    public async Task A_flow_alone_on_its_ring_chains_direct_calls_without_being_reported()
    {
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Warm(file);
        for (int left = OperatingSystem.IsWindows() ? 5 : 1; ; left--) // Windows does not say that a thread waited for a processor: a runner that stops is taken for the code, now and then
        {
            long before = Volatile.Read(ref pool.ServiceRingHoldReports);
            long directBefore = pool.GetStatistics().DirectOperations;

            Task window = Task.Delay(500);
            Task watcher = Watcher(pool, file, window); // a code ring that works watches the service rings every 10 ms
            await Busy(file, window, flows: 1);
            await watcher;
            if (Volatile.Read(ref pool.ServiceRingHoldReports) == before)
                return;

            long direct = pool.GetStatistics().DirectOperations - directBefore;
            string reports;
            lock (listener.Held)
                reports = string.Join(" ; ", listener.Held.Select(h => $"{h.Ongoing} {h.Code}"));
            Assert.True(left > 1, $"reported ({direct} direct calls): {reports}");
        }
    }

    // A deadlock of a service ring (ordinary code resumed on it waits synchronously for an operation it issued there):
    // without containment, every flow that the round robin sent there afterwards was stuck too, one in N at once and most
    // of them within seconds. The held ring is left out of the round robin: new flows go on elsewhere.
    [Fact]
    public async Task A_service_ring_that_a_synchronous_wait_holds_gets_no_new_callers_and_the_report_says_why()
    {
        using var listener = new Listener();
        // Every ring active, and no direct call of a ring: the deadlock happens every time (with them it depends on the
        // load and the moment: a ring left aside sends the read elsewhere, an idle ring completes it as it is issued)
        var pool = new RingPool(new RingPoolOptions { Rings = 4, AdaptiveRings = false, DirectIo = false });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Warm(file);

        async Task<int> Load(long offset)
        {
            using IoLease lease = await file.ReadAsync(offset, 4096);
            return lease.Span[0];
        }

        bool heldOnRing = false;
        RingThread? held = null;
        Task<int>? load = null;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task WaitsForItsRing(Func<bool> take)
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (onRing && take())
            {
                held = RingThread.Current;
                Volatile.Write(ref heldOnRing, true);
                load = Load(4096);
#pragma warning disable EVA1001 // the misbehavior under test
                Task.WaitAny([load, release.Task], Eventually.Guard * 2); // a deadlock of its ring, until the test has measured
#pragma warning restore EVA1001
            }
        }

        // A ring that works watches the others; once the held ring is seen, new flows start and must all get through.
        // Ordinary flows keep operations in flight on the bad code's ring: alone there, its read would be a direct call
        // of the ring, completed as it is issued (the deadlock appears under load only).
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task keepBusy = Task.WhenAll(Watcher(pool, file, done.Task), Busy(file, done.Task, flows: 8));
        Task bad = await OnAServiceRing(WaitsForItsRing);
        Assert.True(heldOnRing, "the code did not resume on a service ring: nothing measured");

        // The ring this code holds, seen held (within 25 ms when the watchers run, later when collections of a loaded test
        // host make them skip their watch). The test counted the held rings of the pool, and found 2 on a CI runner with
        // two processors: a peer the runner had not scheduled for 25 ms was held for a moment too.
        bool seen = await Eventually.Until(() => pool.IsServiceRingHeld(held!.Index));

        // The deadlock lasts until the test releases it: a new flow sent to the held ring waits for that, past the guard
        Task newFlows = Task.WhenAll(Enumerable.Range(0, 32).Select(f => Task.Run(async () =>
        {
            for (int i = 0; i < 20; i++)
            {
                using IoLease lease = await file.ReadAsync(((f + i) % Blocks) * 4096L, 4096);
            }
        })));
        bool through = seen && await Task.WhenAny(newFlows, Task.Delay(Eventually.Guard)) == newFlows;
        bool stillHeld = !bad.IsCompleted;
        string rings = string.Join(" | ", pool.Rings.Select(r => $"{(pool.IsServiceRingHeld(r.Index) ? "seen held, " : "")}{r.Waiting} waiting, {r.DebugState}"));

        release.SetResult();
        await bad;
        Assert.Equal(1, await load!); // the ring, released, completed the read its code waited for
        await newFlows;
        done.SetResult();
        await keepBusy;
        await pool.DisposeAsync();

        Assert.True(seen, $"ring {held!.Index}, held by a synchronous wait, was not seen held in {Eventually.Guard.TotalSeconds:N0} s");
        Assert.True(stillHeld, "the held ring was released before the new flows were measured");
        Assert.True(through, $"new flows did not get through in {Eventually.Guard.TotalSeconds:N0} s while ring {held.Index} was held: some went to it, perhaps; {rings}");
        lock (listener.Held)
            Assert.Contains(listener.Held, h => h.Ongoing && h.Hint.Contains("synchronous wait"));
    }
}
