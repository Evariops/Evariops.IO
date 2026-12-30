namespace Evariops.IO.Rings.Tests;

/// <summary>
/// Blocks every worker of the thread pool until disposed (nothing the test awaits meanwhile may need the pool),
/// then waits until they are free again: a blocker left in the queue would start on a disposed gate.
/// </summary>
internal sealed class StarvedThreadPool : IDisposable
{
    private const int Blockers = 2048;
    private readonly ManualResetEventSlim _gate = new();
    private readonly CountdownEvent _done = new(Blockers);

    public StarvedThreadPool()
    {
        // The drainer of the test before may still ask whether the pool is fine: starved again meanwhile, it would stay for this test
        Eventually.Here(() => PoolContinuations.Drainers == 0 && !PoolContinuations.StillStarved, "the drainer of another test stayed");
        for (int k = 0; k < Blockers; k++)
            ThreadPool.UnsafeQueueUserWorkItem(static s => { s.Gate.Wait(); s.Done.Signal(); }, (Gate: _gate, Done: _done), preferLocal: false);
        Thread.Sleep(400); // every worker has taken a blocker
    }

    public void Dispose()
    {
        _gate.Set();
        Assert.True(_done.Wait(TimeSpan.FromSeconds(30)), "the thread pool did not recover");
        _gate.Dispose();
        _done.Dispose();
    }
}
