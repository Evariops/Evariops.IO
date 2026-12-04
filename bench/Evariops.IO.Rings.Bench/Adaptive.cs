namespace Evariops.IO.Rings.Bench;

internal static partial class Quick
{
    /// <summary>
    /// Adaptive rings (callers routed to as many rings as the load needs) and adaptive spin (a ring polls about as long as
    /// its next event usually takes), alone and together, and their sweeps. On by default on Linux only.
    /// </summary>
    private static IEnumerable<QuickCase> AdaptiveCases()
    {
        static TimeSpan Us(int microseconds) => TimeSpan.FromMicroseconds(microseconds);

        var variants = new (string Id, string Name, Func<RingPoolOptions, RingPoolOptions> Tweak)[]
        {
            ("off", "every ring, no spin", o => o with { AdaptiveRings = false, AdaptiveSpinLimit = TimeSpan.Zero }),
            ("rings", "adaptive rings, no spin", o => o with { AdaptiveRings = true, AdaptiveSpinLimit = TimeSpan.Zero }),
            ("spin", "every ring, adaptive spin", o => o with { AdaptiveRings = false, AdaptiveSpinLimit = Us(200) }),
            ("both", "adaptive rings and spin", o => o with { AdaptiveRings = true, AdaptiveSpinLimit = Us(200) }),
        };
        foreach ((string id, string name, Func<RingPoolOptions, RingPoolOptions> tweak) in variants)
        {
            foreach (QuickCase c in Scenarios($"adaptive.{id}", name, tweak))
                yield return c;
        }

        // How many flows per active ring, and how long a ring may spin (both mechanisms on)
        foreach (int flows in new[] { 2, 4, 8, 16 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { AdaptiveRings = true, AdaptiveSpinLimit = Us(200), RingFlows = flows };
            foreach (QuickCase c in Scenarios($"adaptive.flows.f{flows}", $"{flows} flows per ring", tweak, sweep: true))
                yield return c;
        }

        foreach (int limit in new[] { 50, 100, 200, 400 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { AdaptiveRings = true, AdaptiveSpinLimit = Us(limit) };
            foreach (QuickCase c in Scenarios($"adaptive.spinlimit.s{limit}", $"spin up to {limit} µs", tweak, sweep: true))
                yield return c;
        }

        // Durable commits with the adaptive rings and spin, and without
        foreach (int writers in new[] { 1, 16, 64 })
        {
            Func<RingPoolOptions, RingPoolOptions> both = o => o with { AdaptiveRings = true, AdaptiveSpinLimit = Us(200) };
            Func<RingPoolOptions, RingPoolOptions> off = o => o with { AdaptiveRings = false, AdaptiveSpinLimit = TimeSpan.Zero };
            yield return new($"adaptive.commit.dsync.off.w{writers}", $"commits · {writers} committer(s), write-through, every ring, no spin", () => Commits(writers, Commit.WriteThrough, off));
            yield return new($"adaptive.commit.dsync.both.w{writers}", $"commits · {writers} committer(s), write-through, adaptive rings and spin", () => Commits(writers, Commit.WriteThrough, both));
            yield return new($"adaptive.commit.group.both.w{writers}", $"commits · {writers} committer(s), group commit, adaptive rings and spin", () => Commits(writers, Commit.Group, both));
        }
    }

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
