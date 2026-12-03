namespace DiskRing.Bench;

internal static partial class Quick
{
    /// <summary>
    /// Phase 12 on both systems, every option explicit so that a case means the same thing on
    /// Windows and on Linux: adaptive rings and adaptive spin, their sweeps, and durable commits.
    /// </summary>
    private static IEnumerable<QuickCase> Phase12Cases()
    {
        static TimeSpan Us(int microseconds) => TimeSpan.FromMicroseconds(microseconds);

        // Adaptive rings (P1) and adaptive spin (P2), alone and together
        var variants = new (string Id, string Name, Func<RingPoolOptions, RingPoolOptions> Tweak)[]
        {
            ("off", "every ring, no spin", o => o with { AdaptiveRings = false, AdaptiveSpinLimit = TimeSpan.Zero }),
            ("rings", "adaptive rings, no spin", o => o with { AdaptiveRings = true, AdaptiveSpinLimit = TimeSpan.Zero }),
            ("spin", "every ring, adaptive spin", o => o with { AdaptiveRings = false, AdaptiveSpinLimit = Us(200) }),
            ("both", "adaptive rings and spin", o => o with { AdaptiveRings = true, AdaptiveSpinLimit = Us(200) }),
            ("batched", "every ring, batched waits (X-4)", o => o with { AdaptiveRings = false, AdaptiveSpinLimit = TimeSpan.Zero, WaitMode = RingWaitMode.Batched }),
        };
        foreach ((string id, string name, Func<RingPoolOptions, RingPoolOptions> tweak) in variants)
        {
            foreach (QuickCase c in Scenarios($"p12.{id}", name, tweak))
                yield return c;
        }

        // How many flows per active ring, and how long a ring may spin (both mechanisms on)
        foreach (int flows in new[] { 2, 4, 8, 16 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { AdaptiveRings = true, AdaptiveSpinLimit = Us(200), RingFlows = flows };
            foreach (QuickCase c in Scenarios($"p12.flows.f{flows}", $"{flows} flows per ring", tweak, sweep: true))
                yield return c;
        }

        foreach (int limit in new[] { 50, 100, 200, 400 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { AdaptiveRings = true, AdaptiveSpinLimit = Us(limit) };
            foreach (QuickCase c in Scenarios($"p12.spinlimit.s{limit}", $"spin up to {limit} µs", tweak, sweep: true))
                yield return c;
        }

        // Durable commits of 4 KiB. net: the best .NET code (synchronous write-through, a thread per
        // committer); dsync: one write-through write per commit; flush: write + FlushAsync; group: the group
        // commit prototype (one write-through write per batch, batches of at most 64 KiB).
        foreach (int writers in new[] { 1, 16, 64, 256 })
        {
            yield return new($"p12.commit.net.w{writers}", $"commits · {writers} committer(s), synchronous write-through (.NET)", () => Commits(writers, Commit.Net));
            yield return new($"p12.commit.dsync.w{writers}", $"commits · {writers} committer(s), write-through write per commit", () => Commits(writers, Commit.WriteThrough));
            yield return new($"p12.commit.flush.w{writers}", $"commits · {writers} committer(s), write + FlushAsync", () => Commits(writers, Commit.Flush));
            yield return new($"p12.commit.flushsolo.w{writers}", $"commits · {writers} committer(s), write + FlushAsync, flushes not shared", () => Commits(writers, Commit.Flush, o => o with { ShareFlushes = false }));
            yield return new($"p12.commit.group.w{writers}", $"commits · {writers} committer(s), group commit (RingLog: 64 KiB batches, 16 in flight)", () => Commits(writers, Commit.Group));
        }

        // Group commit: how many batches may be in flight (the default above: 16)
        foreach (int inFlight in new[] { 4, 64 })
        {
            foreach (int writers in new[] { 16, 64, 256 })
                yield return new($"p12.commit.group{inFlight}x.w{writers}", $"commits · {writers} committers, group commit, {inFlight} batch(es) in flight", () => Commits(writers, Commit.Group, batchesInFlight: inFlight));
        }

        // A log appended with WriteAsync, growing, preallocated (unwritten extents) or made valid (written)
        foreach ((Append mode, string id) in new[] { (Append.Grow, "grow"), (Append.Preallocated, "prealloc"), (Append.Valid, "valid") })
        {
            yield return new($"p12.append.{id}.4k", $"appends · {id}, 4 KiB write-through records", () => Appends(mode, 4096, writeThrough: true));
            yield return new($"p12.append.{id}.64k", $"appends · {id}, 64 KiB writes", () => Appends(mode, 64 << 10, writeThrough: false));
        }

        // Linux: how a sleeping ring is woken: its eventfd (multishot poll) or a MSG_RING completion
        foreach ((bool message, string id) in new[] { (false, "eventfd"), (true, "msgring") })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { LinuxMsgRingWake = message };
            foreach (int n in new[] { 1, 4, 16 })
                yield return new($"p12.wake.{id}.c{n}", $"wake-up by {id} · {n} caller{(n == 1 ? "" : "s")}", () => Callers(Api.RingMem, n, tweak: tweak));
            yield return new($"p12.wake.{id}.tp16", $"wake-up by {id} · 16 callers, pool continuations", () => Callers(Api.RingTp, 16, tweak: tweak));
            yield return new($"p12.wake.{id}.busy", $"wake-up by {id} · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
        }

        // Commits with the adaptive rings and spin (on Windows)
        foreach (int writers in new[] { 1, 16, 64 })
        {
            Func<RingPoolOptions, RingPoolOptions> both = o => o with { AdaptiveRings = true, AdaptiveSpinLimit = Us(200) };
            Func<RingPoolOptions, RingPoolOptions> off = o => o with { AdaptiveRings = false, AdaptiveSpinLimit = TimeSpan.Zero };
            yield return new($"p12.commit.dsync.off.w{writers}", $"commits · {writers} committer(s), write-through, every ring, no spin", () => Commits(writers, Commit.WriteThrough, off));
            yield return new($"p12.commit.dsync.both.w{writers}", $"commits · {writers} committer(s), write-through, adaptive rings and spin", () => Commits(writers, Commit.WriteThrough, both));
            yield return new($"p12.commit.group.both.w{writers}", $"commits · {writers} committer(s), group commit, adaptive rings and spin", () => Commits(writers, Commit.Group, both));
        }
    }

    /// <summary>The consumer scenarios of a pool variant: light to saturated load, CPU work, pool pressure, writers, commits.</summary>
    private static IEnumerable<QuickCase> Scenarios(string prefix, string name, Func<RingPoolOptions, RingPoolOptions> tweak, bool sweep = false)
    {
        int[] callers = sweep ? [4, 16, 64, 256] : [1, 4, 16, 64, 256, 4096];
        foreach (int n in callers)
            yield return new($"{prefix}.c{n}", $"{name} · {n} caller{(n == 1 ? "" : "s")}", () => Callers(Api.RingMem, n, tweak: tweak));
        yield return new($"{prefix}.busy", $"{name} · 64 callers, thread pool busy", () => Callers(Api.Ring, 64, pressure: Pressure.Busy, tweak: tweak));
        yield return new($"{prefix}.wr16", $"{name} · 16 writers", () => Callers(Api.RingMem, 16, tweak: tweak, write: true));
        yield return new($"{prefix}.dur16", $"{name} · 16 durable committers", () => Commits(16, Commit.WriteThrough, tweak));
        if (sweep)
            yield break;
        yield return new($"{prefix}.w5", $"{name} · 256 callers, 5 µs of CPU per block", () => Callers(Api.Ring, 256, 5, tweak: tweak));
        yield return new($"{prefix}.starved", $"{name} · 64 callers, thread pool starved", () => Callers(Api.Ring, 64, pressure: Pressure.Starved, tweak: tweak));
        yield return new($"{prefix}.tp16", $"{name} · 16 callers, pool continuations", () => Callers(Api.RingTp, 16, tweak: tweak));
        yield return new($"{prefix}.wr256", $"{name} · 256 writers", () => Callers(Api.RingMem, 256, tweak: tweak, write: true));
        yield return new($"{prefix}.dur1", $"{name} · 1 durable committer", () => Commits(1, Commit.WriteThrough, tweak));
    }
}
