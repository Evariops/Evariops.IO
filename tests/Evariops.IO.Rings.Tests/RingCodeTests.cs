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

    /// <summary>ResumeMode.ThreadPool, through its public option: a service ring runs no application code.</summary>
    private static RingPoolOptions Strict(RingPoolOptions options) => options with { Resume = ResumeMode.ThreadPool };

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
    // ring once. The others of the ring wait that long at most, once; its async method is then handed over for a hundred
    // times as long (FaultyCode), so the same code holding again delays nobody (docs/spec-ring-code.md).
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

    // The backoff after an overrun is the async method's, on every ring: handed over, the misbehaving flow comes back
    // through the round robin to another ring, which hands it over too (before, each ring it reached held it once more:
    // with the default number of rings, some ring was held several times a second). The other code of the rings still
    // resumes inline meanwhile (before, the ring that was held handed everyone's code over during its backoff).
    [Fact]
    public async Task A_method_that_held_a_ring_is_handed_over_by_every_ring_and_the_others_stay_inline()
    {
        // Every ring active, and no direct call of a ring: each read of the others is a continuation, inline or handed over
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4, AdaptiveRings = false, DirectIo = false });
        using RingFile file = RingFile.Open(_path, pool: pool);
        int goodReads = 0;
        async Task Reads(int f, Task until)
        {
            var random = new Random(50 + f);
            while (!until.IsCompleted)
            {
                using IoLease lease = await file.ReadAsync(random.Next(Blocks) * 4096L, 4096);
                Interlocked.Increment(ref goodReads);
            }
        }

        // Warm: compiled now, not during the measure (a compilation in a continuation is an overrun too, which hands its
        // method over for a hundred times as long), then forgotten
        Task warm = Task.Delay(300);
        await Task.WhenAll(Enumerable.Range(0, 4).Select(f => Task.Run(() => Reads(f, warm))));
        await Task.Delay(200);
        pool.Faulty.Clear();
        goodReads = 0;

        int holdsOnRing = 0, attempts = 0;
        Task bad = Task.Run(async () =>
        {
            for (int k = 0; k < 12; k++)
            {
                using (IoLease lease = await file.ReadAsync((k % Blocks) * 4096L, 4096))
                {
                    if (OnRingThread)
                    {
                        holdsOnRing++;
                        Thread.Sleep(30); // beyond the report mark (25 ms): a backoff of 3 s, past the end of the test
                    }
                }

                attempts++;
                await Task.Yield(); // its next read starts from the thread pool: the round robin, another ring
            }
        });

        long handedBefore = pool.GetStatistics().HandedOverContinuations;
        await Task.WhenAll(Enumerable.Range(0, 4).Select(f => Task.Run(() => Reads(f, bad))));
        await bad;
        long handed = pool.GetStatistics().HandedOverContinuations - handedBefore - attempts; // the misbehaving flow's own

        Assert.True(holdsOnRing >= 1, "the misbehaving code never resumed on a ring: nothing measured");
        Assert.True(holdsOnRing == 1, $"the misbehaving method held a ring {holdsOnRing} times in {attempts} reads, on 4 rings");
        // A ring that backed off for everyone would have handed over about a quarter of them
        Assert.True(handed < goodReads / 10, $"{handed} of {goodReads} reads of the others were handed to the thread pool");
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

        Assert.Equal(0, pool.Rings[0].CallerDirectOps);
        Assert.Equal(0, Volatile.Read(ref pool.Rings[0].DirectOps)); // nor the service ring
    }

    // The mechanism behind the option, off by default since 10 December, while it exists (A/B measurements)
    [Fact]
    public async Task Under_strict_isolation_with_callers_direct_calls_a_solo_flow_makes_them_on_its_own_thread()
    {
        await using var pool = new RingPool(Strict(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096, CallerDirect = true }));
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

        // Past the end, through a direct call or not: 0 bytes, as through the ring
        using IoLease beyond = await file.ReadAsync(Blocks * 4096L, 4096);
        Assert.Equal(0, beyond.Length);
    }

    [Fact]
    public async Task Under_strict_isolation_operations_that_ordinary_code_issues_together_are_not_run_one_after_the_other()
    {
        await using var pool = new RingPool(Strict(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 16, BufferSize = 4096, CallerDirect = true }));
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

/// <summary>
/// A service ring held by the ordinary code it resumed inline (the default mode) says so, and the pool routes around it
/// (docs/spec-ring-code.md): nothing is written on the hot path for it; a peer sees a ring that does not wait for work and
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
    /// Starts <paramref name="code"/> from the thread pool until its first continuation resumes inline on a service ring
    /// (<paramref name="onRing"/>): one may go to the thread pool instead (the turn's budget spent, the backoff after an
    /// overrun: the first runs of the load's code compile it, inline), and then it does not hold anything. The attempt that
    /// did is returned.
    /// </summary>
    private static async Task<Task> OnAServiceRing(Func<Task> code, Func<bool> onRing)
    {
        Task attempt = Task.CompletedTask;
        for (int k = 0; k < 100 && !onRing(); k++)
        {
            if (k > 0)
                await Task.Delay(20); // the backoff after an overrun lasts 100 times the overrun
            attempt = Task.Run(code);
            await Task.WhenAny(attempt, Task.Delay(50));
        }

        return attempt;
    }

    [Fact]
    public async Task A_service_ring_held_by_ordinary_code_is_reported_while_it_lasts_and_named_when_it_returns()
    {
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Warm(file);

        bool heldOnRing = false;
        async Task HoldsItsServiceRing()
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (onRing)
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
        Task bad = await OnAServiceRing(HoldsItsServiceRing, () => Volatile.Read(ref heldOnRing));
        await bad;
        done.SetResult();
        await keepBusy;
        for (int wait = 0; wait < 100 && pool.HeldServiceRings != 0; wait++)
            await Task.Delay(10);

        Assert.True(heldOnRing, "the code did not resume on a service ring: nothing measured");
        Assert.Equal(0, pool.HeldServiceRings);
        lock (listener.Held)
        {
            Assert.Contains(listener.Held, h => h.Ongoing && h.Code.Contains("HoldsItsServiceRing"));  // while it lasted, by a peer, named
            Assert.Contains(listener.Held, h => !h.Ongoing && h.Code.Contains("HoldsItsServiceRing")); // and named when it returned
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
    [Fact]
    public async Task An_overrun_shorter_than_a_held_ring_is_named()
    {
        using var listener = new OverrunListener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Warm(file);

        bool computedOnRing = false;
        async Task OverrunsItsRing()
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (onRing)
            {
                var spent = Stopwatch.StartNew();
                while (spent.Elapsed.TotalMilliseconds < 2)
                {
                    // computes 2 ms on the ring
                }

                Volatile.Write(ref computedOnRing, true);
            }
        }

        bool Named()
        {
            lock (listener.Overruns)
                return listener.Overruns.Exists(o => o.Pool == pool.Id && o.Code.Contains("OverrunsItsRing") && o.Milliseconds >= 2);
        }

        // A collection during the 2 ms makes the overrun not charged: try again (a few times at most)
        for (int k = 0; k < 10 && !Named(); k++)
        {
            Volatile.Write(ref computedOnRing, false);
            await await OnAServiceRing(OverrunsItsRing, () => Volatile.Read(ref computedOnRing));
            await Task.Delay(300); // the backoff after an overrun: 100 times 2 ms
        }

        Assert.True(Named(), "no OrdinaryCodeOverran event named the method");
    }

    // A collection during a long hold is taken off it, not the whole hold forgiven: before, a hold during which the
    // collector ran was neither counted, nor followed by a backoff, nor named when it returned
    [Fact]
    public async Task A_hold_during_which_a_collection_ran_is_still_counted_and_named()
    {
        using var listener = new Listener();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile file = RingFile.Open(_path, pool: pool);
        await Warm(file);
        long overrunsBefore = pool.GetStatistics().InlineOverruns;

        bool heldOnRing = false;
        TimeSpan paused = default, heldFor = default;
        async Task HoldsThroughACollection()
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (onRing)
            {
                Volatile.Write(ref heldOnRing, true);
                var held = Stopwatch.StartNew();
                Thread.Sleep(30);
                TimeSpan pausedBefore = GC.GetTotalPauseDuration();
                GC.Collect(2, GCCollectionMode.Forced, blocking: true);
                paused = GC.GetTotalPauseDuration() - pausedBefore;
                Thread.Sleep(30);
                heldFor = held.Elapsed;
            }
        }

        await await OnAServiceRing(HoldsThroughACollection, () => Volatile.Read(ref heldOnRing));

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
    [Fact]
    public async Task Disposing_a_pool_whose_ring_is_deadlocked_by_ordinary_code_names_the_code_instead_of_hanging()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        string copy = Path.Combine(Path.GetTempPath(), "evariops-io-deadlock-" + Guid.NewGuid().ToString("N") + ".bin"); // stays open: outside the folder cleaned
        File.Copy(_path, copy);
        RingFile file = RingFile.Open(copy, pool: pool);
        await Warm(file);

        bool deadlocked = false;
        async Task WaitsForItsOwnRing()
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (onRing)
            {
                Volatile.Write(ref deadlocked, true);
#pragma warning disable EVA1001 // the defect this test is about
                file.ReadAsync(4096, 4096).AsTask().Wait(); // issued on this ring, which waits here: never completes
#pragma warning restore EVA1001
            }
        }

        _ = OnAServiceRing(WaitsForItsOwnRing, () => Volatile.Read(ref deadlocked));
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
    [Fact]
    public async Task A_method_that_held_a_ring_of_one_pool_still_resumes_inline_in_another()
    {
        await using var first = new RingPool(new RingPoolOptions { Rings = 2 });
        await using var second = new RingPool(new RingPoolOptions { Rings = 2 });
        using RingFile inFirst = RingFile.Open(_path, pool: first);
        using RingFile inSecond = RingFile.Open(_path, pool: second);
        await Warm(inFirst);
        await Warm(inSecond);

        bool held = false;
        async Task ReadsThenMayHold(RingFile file, bool hold)
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (hold && onRing)
            {
                Thread.Sleep(40); // beyond the 25 ms that put a method in the table
                Volatile.Write(ref held, true);
            }
        }

        await await OnAServiceRing(() => ReadsThenMayHold(inFirst, hold: true), () => Volatile.Read(ref held));
        Assert.True(held, "the code did not resume on a service ring of the first pool");
        for (int i = 0; i < 100 && first.AllRings.Sum(r => r.FaultyHandOffs) == 0; i++)
            await ReadsThenMayHold(inFirst, hold: false); // the method is in the first pool's table: handed over there

        long handedOverBefore = second.AllRings.Sum(r => r.FaultyHandOffs);
        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(async () =>
        {
            for (int i = 0; i < 50; i++)
                await ReadsThenMayHold(inSecond, hold: false);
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
        long before = Volatile.Read(ref pool.ServiceRingHoldReports);

        Task window = Task.Delay(1000);
        await Busy(file, window, flows: 16);

        string reports;
        lock (listener.Held)
            reports = string.Join(" ; ", listener.Held.Select(h => $"{h.Ongoing} {h.Code}"));
        Assert.True(Volatile.Read(ref pool.ServiceRingHoldReports) == before, $"reported: {reports}");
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
        long before = Volatile.Read(ref pool.ServiceRingHoldReports);
        long directBefore = pool.GetStatistics().DirectOperations;

        Task window = Task.Delay(500);
        Task watcher = Watcher(pool, file, window); // a code ring that works watches the service rings every 10 ms
        await Busy(file, window, flows: 1);
        await watcher;

        long direct = pool.GetStatistics().DirectOperations - directBefore;
        string reports;
        lock (listener.Held)
            reports = string.Join(" ; ", listener.Held.Select(h => $"{h.Ongoing} {h.Code}"));
        Assert.True(Volatile.Read(ref pool.ServiceRingHoldReports) == before, $"reported ({direct} direct calls): {reports}");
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
        async Task WaitsForItsRing()
        {
            bool onRing;
            using (IoLease lease = await file.ReadAsync(0, 4096))
                onRing = RingThread.Current is { IsCodeRing: false };
            if (onRing)
            {
                Volatile.Write(ref heldOnRing, true);
#pragma warning disable EVA1001 // the misbehavior under test
                Load(4096).Wait(TimeSpan.FromSeconds(5)); // a deadlock of its ring, bounded so that the test can end
#pragma warning restore EVA1001
            }
        }

        // A ring that works watches the others; once the held ring is seen, new flows start and must all get through.
        // Ordinary flows keep operations in flight on the bad code's ring: alone there, its read would be a direct call
        // of the ring, completed as it is issued (the deadlock appears under load only).
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task keepBusy = Task.WhenAll(Watcher(pool, file, done.Task), Busy(file, done.Task, flows: 8));
        Task bad = await OnAServiceRing(WaitsForItsRing, () => Volatile.Read(ref heldOnRing));
        // Seen within 25 ms when the watchers run; up to a second or two when collections of a loaded test host make
        // them skip their watch (seen once in a full suite on net8.0, 1 s was not enough)
        for (int wait = 0; wait < 200 && pool.HeldServiceRings == 0; wait++)
            await Task.Delay(10);
        Assert.True(heldOnRing, "the code did not resume on a service ring: nothing measured");
        Assert.Equal(1, pool.HeldServiceRings);

        var clock = Stopwatch.StartNew();
        await Task.WhenAll(Enumerable.Range(0, 32).Select(f => Task.Run(async () =>
        {
            for (int i = 0; i < 20; i++)
            {
                using IoLease lease = await file.ReadAsync(((f + i) % Blocks) * 4096L, 4096);
            }
        })));
        TimeSpan newFlows = clock.Elapsed;
        Assert.False(bad.IsCompleted, "the held ring was released before the new flows were measured");
        Assert.True(newFlows < TimeSpan.FromSeconds(1.5), $"new flows took {newFlows.TotalMilliseconds:N0} ms: some went to the held ring");

        await bad;
        done.SetResult();
        await keepBusy;
        await pool.DisposeAsync();
        lock (listener.Held)
            Assert.Contains(listener.Held, h => h.Ongoing && h.Hint.Contains("synchronous wait"));
    }
}
