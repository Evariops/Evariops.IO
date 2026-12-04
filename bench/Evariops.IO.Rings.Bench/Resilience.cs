using System.Diagnostics;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

internal static partial class Quick
{
    /// <summary>
    /// What the integration scenarios do not cover. A starved thread pool for the consumers that always
    /// resume through it (a scan, a stream, a log appended from thread-pool code), and a garbage collector that stops
    /// every thread many times per second.
    /// </summary>
    private static IEnumerable<QuickCase> ResilienceCases()
    {
        // The consumer of a scan or of a stream resumes on the thread pool: what is left of it when the pool is starved?
        yield return new("starved.scan.fs", "sequential read, thread pool starved · FileStream.ReadAsync 1 MiB", () => Scans(ScanApi.FileStream, Pressure.Starved));
        yield return new("starved.scan.stream", "sequential read, thread pool starved · RingStream.ReadAsync 1 MiB", () => Scans(ScanApi.RingStream, Pressure.Starved));
        yield return new("starved.scan.scan", "sequential read, thread pool starved · ScanAsync", () => Scans(ScanApi.RingScan, Pressure.Starved));

        // Durable commits issued by thread-pool code, then the pool starved
        foreach (int writers in new[] { 16, 64 })
        {
            yield return new($"starved.commit.pool.dsync.w{writers}", $"commits from the thread pool · {writers} committers, write-through write per commit", () => Commits(writers, Commit.WriteThrough, fromThreadPool: true));
            yield return new($"starved.commit.pool.group.w{writers}", $"commits from the thread pool · {writers} committers, RingLog", () => Commits(writers, Commit.Group, fromThreadPool: true));
            yield return new($"starved.commit.starved.dsync.w{writers}", $"commits from the thread pool, starved · {writers} committers, write-through write per commit", () => Commits(writers, Commit.WriteThrough, fromThreadPool: true, starved: true));
            yield return new($"starved.commit.starved.group.w{writers}", $"commits from the thread pool, starved · {writers} committers, RingLog", () => Commits(writers, Commit.Group, fromThreadPool: true, starved: true));
        }

        // Garbage collections while callers read: each one stops the ring threads in the middle of whatever they run
        foreach (int callers in new[] { 16, 256 })
        {
            yield return new($"gc.c{callers}.net", $"{callers} callers, garbage collector busy · RandomAccess.ReadAsync NoBuffering", () => Callers(Api.Net, callers, pressure: Pressure.Collecting));
            yield return new($"gc.c{callers}.ring", $"{callers} callers, garbage collector busy · Evariops.IO.Rings leases (default)", () => Callers(Api.Ring, callers, pressure: Pressure.Collecting));
            yield return new($"gc.c{callers}.ring.resume", $"{callers} callers, garbage collector busy · Evariops.IO.Rings, callers resumed on the rings", () => Callers(Api.Ring, callers, pressure: Pressure.Collecting, tweak: o => o with { ExternalContinuations = ExternalContinuations.Inline }));
        }

        // Longer pauses: a blocking full collection of a live graph of 2 million objects, ten times per second
        yield return new("gc.pause.c256.net", "256 callers, every thread stopped 10 times per second · RandomAccess.ReadAsync NoBuffering", () => Callers(Api.Net, 256, pressure: Pressure.Pausing));
        yield return new("gc.pause.c256.ring", "256 callers, every thread stopped 10 times per second · Evariops.IO.Rings leases (default)", () => Callers(Api.Ring, 256, pressure: Pressure.Pausing));
        yield return new("gc.pause.c256.ring.resume", "256 callers, every thread stopped 10 times per second · Evariops.IO.Rings, callers resumed on the rings", () => Callers(Api.Ring, 256, pressure: Pressure.Pausing, tweak: o => o with { ExternalContinuations = ExternalContinuations.Inline }));
    }
}
