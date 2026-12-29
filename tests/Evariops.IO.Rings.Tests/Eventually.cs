using System.Diagnostics;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// Waits for what a test expects to happen, with a guard that only a hang reaches. A test that waits for the event,
/// rather than for a time the machine must keep, passes as fast as the machine allows and fails only when the event
/// never comes: on a CI runner with two processors, holds of 600 ms and reads under 150 ms failed for want of a
/// processor, not of the library (13 December).
/// </summary>
internal static class Eventually
{
    /// <summary>How long a test waits at most for what it expects: only a hang reaches it.</summary>
    public static readonly TimeSpan Guard = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Whether <paramref name="condition"/> became true within <paramref name="guard"/> (<see cref="Guard"/> by default),
    /// looked at every few milliseconds without holding a thread: a thread held there is one fewer for the thread pool,
    /// which a machine with two processors misses.
    /// </summary>
    public static async Task<bool> Until(Func<bool> condition, TimeSpan? guard = null)
    {
        long end = Stopwatch.GetTimestamp() + (long)((guard ?? Guard).TotalSeconds * Stopwatch.Frequency);
        while (!condition())
        {
            if (Stopwatch.GetTimestamp() >= end)
                return condition();
            await Task.Delay(5);
        }

        return true;
    }

    /// <summary>The same on the calling thread, which it holds: for a test that starves the thread pool, where nothing awaited comes back.</summary>
    public static void Here(Func<bool> condition, string otherwise)
    {
        long start = Stopwatch.GetTimestamp();
        while (!condition())
        {
            Assert.True(Stopwatch.GetElapsedTime(start) < Guard, otherwise);
            Thread.Sleep(5);
        }
    }
}
