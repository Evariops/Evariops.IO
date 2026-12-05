// These tests write code that lives on a ring and blocks, on purpose: that is what they measure
#pragma warning disable EVA1003

using System.Diagnostics;
using System.IO.Pipes;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// Ring code by contract (docs/spec-ring-code.md): a ring serves callers or hosts code, never both; a service ring runs
/// no application code; code started with Run lives on a code ring and answers for itself. Whatever code holds its
/// thread, ordinary callers' operations do not wait for it.
/// </summary>
[Collection("Alone")]
public sealed class RingCodeTests : IAsyncLifetime
{
    private const int Blocks = 64;
    private static readonly TimeSpan Held = TimeSpan.FromMilliseconds(600);      // how long the misbehaving code holds its thread
    private static readonly TimeSpan Tolerated = TimeSpan.FromMilliseconds(150); // what another caller's read may take (a shared machine)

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

    /// <summary>What a consumer does to hold its thread for <see cref="Held"/>.</summary>
    private static Action Holder(Hold hold)
    {
        int ms = (int)Held.TotalMilliseconds;
        switch (hold)
        {
            case Hold.Sleeps:
                return () => Thread.Sleep(ms);
            case Hold.WaitsForALock:
                return () =>
                {
                    object gate = new();
                    using var taken = new ManualResetEventSlim();
                    var owner = new Thread(() =>
                    {
                        lock (gate)
                        {
                            taken.Set();
                            Thread.Sleep(ms);
                        }
                    });
                    owner.Start();
                    taken.Wait();
                    lock (gate)
                    {
                    }
                };
            case Hold.WaitsForAnEvent:
                return () =>
                {
                    using var never = new ManualResetEventSlim();
                    never.Wait(ms);
                };
            case Hold.WaitsForATask:
                return () => Task.Delay(ms).Wait();
            case Hold.Computes:
                return () =>
                {
                    long until = Stopwatch.GetTimestamp() + Stopwatch.Frequency * ms / 1000, x = 1;
                    while (Stopwatch.GetTimestamp() < until)
                    {
                        for (int i = 0; i < 10_000; i++)
                            x = x * 31 + i;
                    }

                    GC.KeepAlive(x);
                };
            case Hold.BlocksInNativeCode:
                return () =>
                {
                    if (OperatingSystem.IsWindows())
                        NativeSleepWindows((uint)ms);
                    else
                        NativeSleepLinux((uint)ms * 1000);
                };
            default:
                return () =>
                {
                    // One system call that waits in the kernel: a read of a pipe that gets its byte later
                    using var server = new AnonymousPipeServerStream(PipeDirection.In);
                    using var client = new AnonymousPipeClientStream(PipeDirection.Out, server.ClientSafePipeHandle);
                    var writer = new Thread(() =>
                    {
                        Thread.Sleep(ms);
                        client.WriteByte(1);
                    });
                    writer.Start();
                    server.ReadByte();
                    writer.Join();
                };
        }
    }

    /// <summary>
    /// Good consumers: reads one after the other from thread-pool code, checked, until <paramref name="until"/>
    /// completes. Returns how many, and the longest time one of them took.
    /// </summary>
    private static async Task<(int Reads, TimeSpan Worst)> ReadUntil(RingFile file, Task until, int seed)
    {
        await Task.Yield();
        int reads = 0;
        long worst = 0;
        var random = new Random(seed);
        while (!until.IsCompleted)
        {
            int block = random.Next(Blocks);
            long t0 = Stopwatch.GetTimestamp();
            using (IoLease lease = await file.ReadAsync(block * 4096L, 4096))
            {
                long took = Stopwatch.GetTimestamp() - t0;
                if (took > worst)
                    worst = took;
                Assert.Equal(4096, lease.Length);
                Assert.Equal((byte)block, lease.Span[0]);
                Assert.Equal((byte)block, lease.Span[4095]);
            }

            reads++;
        }

        return (reads, Stopwatch.GetElapsedTime(0, worst));
    }

    private static async Task<(int Reads, TimeSpan Worst)> ReadUntil(RingFile file, Task until, int flows, int seed)
    {
        (int Reads, TimeSpan Worst)[] all = await Task.WhenAll(Enumerable.Range(0, flows).Select(f => Task.Run(() => ReadUntil(file, until, seed + f))));
        return (all.Sum(a => a.Reads), all.Max(a => a.Worst));
    }

    // ---- Misbehaving code next to ordinary callers -------------------------------------------------------

    [Theory]
    [MemberData(nameof(Holds))]
    public async Task Ring_code_that_holds_its_thread_does_not_delay_ordinary_callers(Hold hold)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        Action holder = Holder(hold);
        Task bad = pool.Run(async () =>
        {
            using IoLease lease = await file.ReadAsync(0, 4096);
            Assert.True(RingThread.Current is { IsCodeRing: true });
            holder();
            using IoLease after = await file.ReadAsync(4096, 4096); // the code goes on, on its ring
            Assert.Equal(1, after.Span[0]);
            Assert.True(RingThread.Current is { IsCodeRing: true });
        });
        (int reads, TimeSpan worst) = await ReadUntil(file, bad, flows: 4, seed: 1);
        await bad;

        Assert.True(worst < Tolerated, $"{hold}: a read of an ordinary caller waited {worst.TotalMilliseconds:N0} ms ({reads} reads)");
        Assert.True(reads > 100, $"{hold}: only {reads} reads while ring code held its thread");
    }

    /// <summary>The strict isolation (the hand-off, an option): a service ring runs no application code.</summary>
    private static RingPoolOptions Strict(RingPoolOptions options) => options with { ExternalContinuations = ExternalContinuations.ThreadPool };

    [Theory]
    [MemberData(nameof(Holds))]
    public async Task Under_strict_isolation_ordinary_code_that_holds_its_thread_after_an_await_does_not_delay_other_callers(Hold hold)
    {
        await using var pool = new RingPool(Strict(new RingPoolOptions { Rings = 1 }));
        using RingFile file = RingFile.Open(_path, pool: pool);
        Action holder = Holder(hold);
        bool heldOnRing = false;
        Task bad = Task.Run(async () =>
        {
            using (IoLease lease = await file.ReadAsync(0, 4096))
                heldOnRing = OnRingThread;
            holder();
        });
        (int reads, TimeSpan worst) = await ReadUntil(file, bad, flows: 4, seed: 2);
        await bad;

        Assert.False(heldOnRing, "an ordinary caller resumed on a ring thread");
        Assert.True(worst < Tolerated, $"{hold}: a read of another caller waited {worst.TotalMilliseconds:N0} ms ({reads} reads)");
        Assert.True(reads > 100, $"{hold}: only {reads} reads while a caller held its thread");
    }

    // The default mode: ordinary code that holds its thread after an await, on the service ring that resumed it, holds that
    // ring once. The others of the ring wait that long at most, once; the ring then hands continuations over for a hundred
    // times as long, so the same code holding again delays nobody. The bound is per ring (docs/spec-ring-code.md).
    [Theory]
    [InlineData(Hold.Sleeps)]
    [InlineData(Hold.Computes)]
    [InlineData(Hold.WaitsForATask)]
    public async Task Ordinary_code_that_holds_its_thread_after_an_await_delays_the_others_of_its_ring_once(Hold hold)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        Action holder = Holder(hold);
        await Task.Run(async () =>
        {
            for (int i = 0; i < 200; i++) // warm: the ring's first pieces are compiled now, not during the measure
            {
                using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096);
            }
        });
        await Task.Delay(200); // past the suspension a compilation may have caused

        int holdsOnRing = 0;
        Task bad = Task.Run(async () =>
        {
            for (int k = 0; k < 2; k++)
            {
                using (IoLease lease = await file.ReadAsync(k * 4096L, 4096))
                {
                    if (OnRingThread)
                        holdsOnRing++;
                }

                holder();
            }
        });

        long slowTicks = Stopwatch.Frequency * (long)Held.TotalMilliseconds / 2000; // half a hold
        int slowReads = 0;
        (int Reads, TimeSpan Worst)[] flows = await Task.WhenAll(Enumerable.Range(0, 4).Select(f => Task.Run(async () =>
        {
            await Task.Yield();
            int reads = 0;
            long worst = 0;
            var random = new Random(30 + f);
            while (!bad.IsCompleted)
            {
                int block = random.Next(Blocks);
                long t0 = Stopwatch.GetTimestamp();
                using (IoLease lease = await file.ReadAsync(block * 4096L, 4096))
                    Assert.Equal((byte)block, lease.Span[0]);
                long took = Stopwatch.GetTimestamp() - t0;
                worst = Math.Max(worst, took);
                if (took > slowTicks)
                    Interlocked.Increment(ref slowReads);
                reads++;
            }

            return (reads, Stopwatch.GetElapsedTime(0, worst));
        })));
        await bad;

        TimeSpan worstOfAll = flows.Max(f => f.Worst);
        Assert.True(holdsOnRing >= 1, "the misbehaving code never resumed on the ring: nothing measured");
        Assert.True(worstOfAll < Held + Tolerated, $"{hold}: a read waited {worstOfAll.TotalMilliseconds:N0} ms, more than one hold");
        Assert.True(slowReads <= 4, $"{hold}: {slowReads} reads waited more than half a hold: the second hold held the ring again");
        Assert.True(flows.Sum(f => f.Reads) > 100, $"{hold}: only {flows.Sum(f => f.Reads)} reads in two holds");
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
        Assert.True(pool.GetStatistics().Operations >= 400);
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

        Task holder = pool.Run(async () =>
        {
            using IoLease lease = await file.ReadAsync(0, 4096);
            Interlocked.Increment(ref inside);
            Volatile.Write(ref heldFrom, Stopwatch.GetTimestamp());
            Thread.Sleep(Held);
            Volatile.Write(ref heldUntil, Stopwatch.GetTimestamp());
            if (Interlocked.Decrement(ref inside) != 0)
                Interlocked.Increment(ref overlaps);
        });

        (int reads, TimeSpan worst) = await ReadUntil(file, holder, flows: 2, seed: 3);
        await holder;
        await Task.Delay(50);
        stop.SetResult();
        await Task.WhenAll(bodies);

        Assert.Equal(0, overlaps);
        Assert.Equal(0, stepsWhileHeld); // the shared fate of ring code that signed the same contract (limit 2)
        Assert.True(worst < Tolerated, $"a read of ordinary code waited {worst.TotalMilliseconds:N0} ms");
        Assert.True(reads > 100, $"only {reads} reads of ordinary code");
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
        int[] onServiceRing = await Task.WhenAll(Enumerable.Range(0, 8).Select(f => Task.Run(async () =>
        {
            int count = 0;
            for (int i = 0; i < 100; i++)
            {
                using IoLease lease = await file.ReadAsync(((f + i) % Blocks) * 4096L, 4096);
                if (RingThread.Current is { IsCodeRing: false })
                    count++;
            }

            return count;
        })));

        Assert.True(onServiceRing.Sum() > 0, "no continuation resumed inline on a service ring");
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
        await Task.Run(async () =>
        {
            SynchronizationContext.SetSynchronizationContext(context);
            for (int i = 0; i < 10; i++)
            {
                // a fresh await each time: the context is captured, then posted to when the read completes on the ring
                using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096);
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

    [Fact]
    public async Task Under_strict_isolation_a_solo_flow_of_ordinary_code_makes_its_direct_calls_on_its_own_thread()
    {
        await using var pool = new RingPool(Strict(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 }));
        using RingFile file = RingFile.Open(_path, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);

        // A direct call slower than 1 ms (a loaded machine) suspends them for a second, by design: tried a few times
        long callers = 0;
        for (int attempt = 0; attempt < 3 && callers < 50; attempt++)
        {
            await Task.Run(async () =>
            {
                for (int i = 0; i < 400; i++) // the file has its own handles after 256 operations
                {
                    int block = i % Blocks;
                    if (i % 2 == 0)
                    {
                        using IoLease lease = await file.ReadAsync(block * 4096L, 4096);
                        Assert.Equal((byte)block, lease.Span[100]);
                    }
                    else
                    {
                        Assert.Equal(4096, await file.ReadAsync(block * 4096L, memory.Memory));
                        Assert.Equal((byte)block, memory.GetSpan()[100]);
                    }

                    Assert.False(OnRingThread);
                }
            });
            callers = pool.Rings[0].CallerDirectOps;
            if (callers < 50)
                await Task.Delay(1100); // a direct call slower than 1 ms (a loaded machine) suspends them for a second
        }

        Assert.True(callers >= 50, $"only {callers} direct calls made by the caller");
        Assert.Equal(0, Volatile.Read(ref pool.Rings[0].DirectOps)); // a service ring makes none itself

        // Past the end, through a direct call or not: the same error as through the ring
        var error = await Assert.ThrowsAsync<IoRingException>(async () => { using IoLease beyond = await file.ReadAsync(Blocks * 4096L, 4096); });
        Assert.Equal(unchecked((int)0x80070026), error.HResult);
    }

    [Fact]
    public async Task Under_strict_isolation_operations_that_ordinary_code_issues_together_are_not_run_one_after_the_other()
    {
        await using var pool = new RingPool(Strict(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096 }));
        using RingFile file = RingFile.Open(_path, pool: pool);
        (long before, long after, long ringReads) = await Task.Run(async () =>
        {
            for (int i = 0; i < 400; i++) // a solo flow first: the ring would call directly from now on
            {
                using IoLease lease = await file.ReadAsync((i % Blocks) * 4096L, 4096);
            }

            long direct0 = pool.Rings[0].CallerDirectOps, ring0 = Volatile.Read(ref pool.Rings[0].Completions);
            for (int i = 0; i < 40; i++)
            {
                // two reads issued before either result is read: the second one never runs as a direct call
                ValueTask<IoLease> a = file.ReadAsync((i % Blocks) * 4096L, 4096);
                ValueTask<IoLease> b = file.ReadAsync(((i + 1) % Blocks) * 4096L, 4096);
                using IoLease first = await a;
                using IoLease second = await b;
                Assert.Equal((byte)(i % Blocks), first.Span[0]);
                Assert.Equal((byte)((i + 1) % Blocks), second.Span[0]);
            }

            return (direct0, pool.Rings[0].CallerDirectOps, Volatile.Read(ref pool.Rings[0].Completions) - ring0);
        });

        Assert.True(after - before <= 40, $"{after - before} direct calls for 40 pairs: a second read of a pair ran as one");
        Assert.True(ringReads >= 40, $"only {ringReads} reads through the ring for 40 pairs");
    }
}

/// <summary>A held ring says so (docs/spec-ring-code.md): counted when the code returns, reported with its name while it lasts.</summary>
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

    // The report while the hold lasts comes from a peer, at its regulation. An idle peer regulates once a second, and a
    // watch right after a collection is skipped: one skipped watch made the report come at the end instead (seen once in
    // a full run). A peer kept busy by a flow of reads looks every 10 ms, so the report comes while the hold lasts.
    [Fact]
    public async Task Ring_code_that_holds_its_ring_is_reported_with_its_name_while_it_lasts()
    {
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);

        bool done = false;
        Task busyPeer = pool.Run(async () => // the first code ring: the holder gets the second one
        {
            for (int i = 0; !Volatile.Read(ref done); i++)
            {
                using IoLease lease = await file.ReadAsync((i % 64) * 4096L, 4096);
            }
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
        RingPoolStatistics before = pool.GetStatistics();
        await pool.Run(() => Piece(10));

        RingPoolStatistics after = pool.GetStatistics();
        for (int wait = 0; wait < 200 && after.RingCodeHolds == before.RingCodeHolds; wait++) // counted as the ring leaves the piece
        {
            await Task.Delay(10);
            after = pool.GetStatistics();
        }

        Assert.True(after.RingCodeHolds > before.RingCodeHolds);
        Assert.Equal(before.RingCodeHoldReports, after.RingCodeHoldReports);
    }

    [Fact]
    public async Task Healthy_ring_code_is_never_reported()
    {
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        Task Reads() => pool.ForEachRing(async ring =>
        {
            for (int i = 0; i < 2000; i++)
            {
                using IoLease lease = await file.ReadAsync((i % 64) * 4096L, 4096);
            }
        });

        await Reads(); // the first pieces of a new ring and of new code are compiled on the way: a hold or two each
        long warmUp = pool.GetStatistics().RingCodeHolds;
        await Reads();

        RingPoolStatistics statistics = pool.GetStatistics();
        string reports;
        lock (listener.Held)
            reports = string.Join(" ; ", listener.Held);
        Assert.True(statistics.RingCodeHoldReports == 0, $"reported: {reports}");
        Assert.True(warmUp <= 10, $"{warmUp} holds while two rings warmed up (compiling their first pieces)");
        Assert.True(statistics.RingCodeHolds - warmUp <= 4, $"{statistics.RingCodeHolds - warmUp} holds of 4,000 pieces of warm code that never blocks (a preemption or an interrupt may count a few)");
        Assert.Equal(0, statistics.HeldCodeRings);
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
