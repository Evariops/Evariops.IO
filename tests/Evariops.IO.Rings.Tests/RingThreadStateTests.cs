using System.Globalization;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// Ordinary code that resumes inline on a service ring (the adaptive mode) runs on the ring's thread: what it changes on
/// that thread must not reach the next caller's code there. One continuation changes something, the next one on the same
/// ring looks.
/// </summary>
[Collection("Alone")]
public sealed class RingThreadStateTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-threadstate-" + Guid.NewGuid().ToString("N"));
    private string _path = "";
    private static readonly AsyncLocal<string?> s_local = new();

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _path = Path.Combine(_dir, "blocks.bin");
        File.WriteAllBytes(_path, new byte[16 * 4096]);
        return Task.CompletedTask;
    }

    public Task DisposeAsync()
    {
        Directory.Delete(_dir, recursive: true);
        return Task.CompletedTask;
    }

    // Linux 6.12 and later: a ring thread asks the scheduler for short slices (no privilege needed), so that it preempts a
    // busy thread when a completion wakes it. Next to two busy loops per processor, 256 flows read 1.02M blocks/s with the
    // system's slice, 1.57M with 0.2 ms.
    [Fact]
    public async Task On_Linux_a_ring_thread_asks_the_scheduler_for_short_slices()
    {
        if (!OperatingSystem.IsLinux() || Environment.OSVersion.Version < new Version(6, 12) || !File.Exists("/proc/thread-self/sched"))
            return;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
#pragma warning disable EVA1003 // the file describes the thread that reads it: it must be read on the ring
        string sched = await pool.Run(() => new ValueTask<string>(File.ReadAllText("/proc/thread-self/sched")));
#pragma warning restore EVA1003
        string? line = sched.Split('\n').FirstOrDefault(l => l.StartsWith("se.slice", StringComparison.Ordinal));
        if (line is null)
            return; // a kernel that does not show it
        Assert.Equal(200_000, long.Parse(line.Split(':')[1].Trim(), CultureInfo.InvariantCulture));
    }

    /// <summary>What the second continuation sees on the ring, before and after the first one changed it.</summary>
    private async Task<(T Before, T After)> SeenAfterAnother<T>(Action change, Func<T> observe)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 }.With(ExternalContinuations.Adaptive));
        using RingFile file = RingFile.Open(_path, pool: pool);

        // A continuation that is not resumed inline (the ring's first pieces are compiled on the way and count as an
        // overrun, which suspends inline resumption for a while) acts nowhere and is tried again. Cancellable: no read is
        // a direct call (an idle ring on two processors completed 300 of them as they were issued, in 3 s)
        using var token = new CancellationTokenSource();
        async Task<T> OnTheRing(Action? act)
        {
            var clock = System.Diagnostics.Stopwatch.StartNew();
            for (int attempt = 0; clock.Elapsed < Eventually.Guard; attempt++)
            {
                (bool inline, T seen) = await Task.Run(async () =>
                {
                    using (IoLease lease = await file.ReadAsync((attempt % 16) * 4096L, 4096, token.Token))
                    {
                    }

                    if (RingThread.Current?.Index != 0)
                        return (false, default(T)!);
                    act?.Invoke();
                    return (true, observe());
                });
                if (inline)
                    return seen;
                await Task.Delay(10);
            }

            throw new Xunit.Sdk.XunitException("never resumed inline on the ring");
        }

        T before = await OnTheRing(null);
        await OnTheRing(change);
        T after = await OnTheRing(null);
        return (before, after);
    }

    [Fact]
    public async Task Thread_priority_set_by_ordinary_code_does_not_reach_the_next_caller()
    {
        (ThreadPriority before, ThreadPriority after) = await SeenAfterAnother(() => Thread.CurrentThread.Priority = ThreadPriority.Lowest, () => Thread.CurrentThread.Priority);
        Assert.Equal(before, after);
    }

    [Fact]
    public async Task A_ring_thread_made_foreground_by_ordinary_code_is_background_again_for_the_next_caller()
    {
        (bool before, bool after) = await SeenAfterAnother(() => Thread.CurrentThread.IsBackground = false, () => Thread.CurrentThread.IsBackground);
        Assert.True(before);
        Assert.Equal(before, after);
    }

    [Fact]
    public async Task A_ring_thread_renamed_by_ordinary_code_keeps_its_name_for_the_next_caller()
    {
        (string? before, string? after) = await SeenAfterAnother(
            () =>
            {
                try
                {
                    Thread.CurrentThread.Name = "renamed by a caller";
                }
                catch (InvalidOperationException)
                {
                    // the runtime refuses a second name: nothing can leak
                }
            },
            () => Thread.CurrentThread.Name);
        Assert.Equal(before, after);
    }

    // The reset reads the flag the runtime raises for its thread pool: a runtime without it falls back to a slower check at
    // each regulation, which these tests would not tell apart. Fails on such a runtime, so that someone looks.
    [Fact]
    public void The_runtime_flags_the_thread_changes_the_rings_reset()
    {
        Assert.True(OwnThread.ReadsChangeFlag, "Thread._mayNeedResetForThreadPool is gone: the rings compare the thread's state at each regulation instead");
    }

    // The same for code that lives on a ring: one piece changes its thread, the next piece on that ring finds it as it was
    [Fact]
    public async Task Ring_code_that_changes_its_thread_does_not_hand_the_change_to_the_next_piece()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        static (string? Name, bool Background, ThreadPriority Priority) Seen() =>
            (Thread.CurrentThread.Name, Thread.CurrentThread.IsBackground, Thread.CurrentThread.Priority);

        var before = await pool.Run(() => ValueTask.FromResult(Seen()));
        await pool.Run(() =>
        {
            Thread.CurrentThread.IsBackground = false;
            Thread.CurrentThread.Priority = ThreadPriority.Lowest;
            Thread.CurrentThread.Name = "renamed by ring code";
            return ValueTask.FromResult(0);
        });
        var after = await pool.Run(() => ValueTask.FromResult(Seen()));

        Assert.Equal(before, after);
    }

    [Fact]
    public async Task A_culture_set_by_ordinary_code_does_not_reach_the_next_caller()
    {
        (string before, string after) = await SeenAfterAnother(() => CultureInfo.CurrentCulture = new CultureInfo("fr-FR"), () => CultureInfo.CurrentCulture.Name);
        Assert.Equal(before, after);
    }

    [Fact]
    public async Task An_async_local_set_by_ordinary_code_does_not_reach_the_next_caller()
    {
        (string? before, string? after) = await SeenAfterAnother(() => s_local.Value = "left by a caller", () => s_local.Value);
        Assert.Null(before);
        Assert.Null(after);
    }

    [Fact]
    public async Task A_flow_suppressed_by_ordinary_code_does_not_reach_the_next_caller()
    {
        (bool before, bool after) = await SeenAfterAnother(
            () =>
            {
                ExecutionContext.SuppressFlow(); // never restored: the caller's bug
                s_local.Value = "left by a caller";
            },
            () => ExecutionContext.IsFlowSuppressed() || s_local.Value is not null);
        Assert.False(before);
        Assert.False(after);
    }

    // The slice of a ring is asked for with the normal policy: it took the ring out of the one its operator had chosen (chrt -b)
    [LinuxFact]
    public void A_thread_keeps_the_scheduling_policy_its_operator_chose()
    {
        const int Batch = 3;
        (int Set, int Slice, int After, int Alone) seen = default;
        var thread = new Thread(() =>
        {
            bool arm = System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture == System.Runtime.InteropServices.Architecture.Arm64;
            int tid = Interop.Linux.gettid(), priority = 0;
            seen.Alone = Interop.Linux.SetFairSlice(tid, 200_000, 0);
            seen.Set = (int)syscall(arm ? 119 : 144, 0, Batch, ref priority);
            seen.Slice = Interop.Linux.SetFairSlice(tid, 200_000, 0);
            seen.After = (int)syscall(arm ? 120 : 145, 0, 0, ref priority);
        });
        thread.Start();
        thread.Join();
        Assert.Equal(0, seen.Alone); // under the normal one, it has its slice
        Assert.Equal((0, -Interop.Linux.EPERM, Batch), (seen.Set, seen.Slice, seen.After));
    }

    // The system calls themselves (sched_setscheduler, sched_getscheduler): the functions of musl refuse
    [System.Runtime.InteropServices.DllImport("libc")]
    private static extern long syscall(long number, long pid, long policy, ref int priority);
}
