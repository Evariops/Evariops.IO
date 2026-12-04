namespace Evariops.IO.Rings.Bench;

internal static partial class Quick
{
    /// <summary>
    /// Durable commits of 4 KiB and appends, on both systems, every option explicit so that a case means the same thing
    /// on Windows and on Linux.
    /// </summary>
    private static IEnumerable<QuickCase> CommitCases()
    {
        // net: the best .NET code (synchronous write-through, a thread per committer); dsync: one write-through write per
        // commit; flush: write + FlushAsync; group: RingLog (one write-through write per batch, batches of at most 64 KiB).
        foreach (int writers in new[] { 1, 16, 64, 256 })
        {
            yield return new($"commit.net.w{writers}", $"commits · {writers} committer(s), synchronous write-through (.NET)", () => Commits(writers, Commit.Net));
            yield return new($"commit.dsync.w{writers}", $"commits · {writers} committer(s), write-through write per commit", () => Commits(writers, Commit.WriteThrough));
            yield return new($"commit.flush.w{writers}", $"commits · {writers} committer(s), write + FlushAsync", () => Commits(writers, Commit.Flush));
            yield return new($"commit.flushshared.w{writers}", $"commits · {writers} committer(s), write + FlushAsync, flushes shared", () => Commits(writers, Commit.Flush, o => o with { ShareFlushes = true }));
            yield return new($"commit.flushsolo.w{writers}", $"commits · {writers} committer(s), write + FlushAsync, flushes not shared", () => Commits(writers, Commit.Flush, o => o with { ShareFlushes = false }));
            yield return new($"commit.group.w{writers}", $"commits · {writers} committer(s), group commit (RingLog: 64 KiB batches, 16 in flight)", () => Commits(writers, Commit.Group));
        }

        // Group commit: how many batches may be in flight (the default above: 16)
        foreach (int inFlight in new[] { 4, 64 })
        {
            foreach (int writers in new[] { 16, 64, 256 })
                yield return new($"commit.group{inFlight}x.w{writers}", $"commits · {writers} committers, group commit, {inFlight} batch(es) in flight", () => Commits(writers, Commit.Group, batchesInFlight: inFlight));
        }

        // A log appended with WriteAsync, growing, preallocated (unwritten extents) or made valid (written)
        foreach ((Append mode, string id) in new[] { (Append.Grow, "grow"), (Append.Preallocated, "prealloc"), (Append.Valid, "valid") })
        {
            yield return new($"append.{id}.4k", $"appends · {id}, 4 KiB write-through records", () => Appends(mode, 4096, writeThrough: true));
            yield return new($"append.{id}.64k", $"appends · {id}, 64 KiB writes", () => Appends(mode, 64 << 10, writeThrough: false));
        }
    }
}
