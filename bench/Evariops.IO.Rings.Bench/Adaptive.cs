namespace Evariops.IO.Rings.Bench;

internal static partial class Quick
{
    /// <summary>
    /// Adaptive rings (callers routed to as many rings as the load needs), on and off, and how many flows an active ring
    /// takes. On by default on Linux only. (The adaptive spin these cases also measured was removed on 6 December.)
    /// </summary>
    private static IEnumerable<QuickCase> AdaptiveCases()
    {
        var variants = new (string Id, string Name, Func<RingPoolOptions, RingPoolOptions> Tweak)[]
        {
            ("off", "every ring", o => o with { AdaptiveRings = false }),
            ("rings", "adaptive rings", o => o with { AdaptiveRings = true }),
        };
        foreach ((string id, string name, Func<RingPoolOptions, RingPoolOptions> tweak) in variants)
        {
            foreach (QuickCase c in Scenarios($"adaptive.{id}", name, tweak))
                yield return c;
        }

        // How many flows per active ring
        foreach (int flows in new[] { 2, 4, 8, 16 })
        {
            Func<RingPoolOptions, RingPoolOptions> tweak = o => o with { AdaptiveRings = true, RingFlows = flows };
            foreach (QuickCase c in Scenarios($"adaptive.flows.f{flows}", $"{flows} flows per ring", tweak, sweep: true))
                yield return c;
        }

        // Durable commits with the adaptive rings, and without
        foreach (int writers in new[] { 1, 16, 64 })
        {
            Func<RingPoolOptions, RingPoolOptions> on = o => o with { AdaptiveRings = true };
            Func<RingPoolOptions, RingPoolOptions> off = o => o with { AdaptiveRings = false };
            yield return new($"adaptive.commit.dsync.off.w{writers}", $"commits · {writers} committer(s), write-through, every ring", () => Commits(writers, Commit.WriteThrough, off));
            yield return new($"adaptive.commit.dsync.rings.w{writers}", $"commits · {writers} committer(s), write-through, adaptive rings", () => Commits(writers, Commit.WriteThrough, on));
            yield return new($"adaptive.commit.group.rings.w{writers}", $"commits · {writers} committer(s), group commit, adaptive rings", () => Commits(writers, Commit.Group, on));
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
