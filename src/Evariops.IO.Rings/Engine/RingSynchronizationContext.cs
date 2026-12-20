namespace Evariops.IO.Rings;

/// <summary>Brings continuations of non-Evariops.IO.Rings awaits (timers, sockets...) back to the ring thread.</summary>
internal sealed class RingSynchronizationContext(RingThread ring) : SynchronizationContext
{
    public RingThread Ring { get; } = ring;

    /// <summary>On the ring; on the thread pool once the ring has stopped (the flow goes on without its ring).</summary>
    public override void Post(SendOrPostCallback d, object? state)
    {
        if (!Ring.TryPost(new PostedCallback(d, state)))
            ThreadPool.UnsafeQueueUserWorkItem(static s => s.d(s.state), (d, state), preferLocal: false);
    }

    public override void Send(SendOrPostCallback d, object? state)
    {
        if (RingThread.Current != Ring)
            throw new NotSupportedException("Synchronous Send to a ring thread is not supported: it would block the caller on the ring.");
        d(state);
    }

    public override SynchronizationContext CreateCopy() => this;

    private sealed class PostedCallback(SendOrPostCallback callback, object? state) : RingWorkItem
    {
        internal override bool IsApplicationCode => true;

        // A continuation posted back to the ring (an await of a timer, a socket...): its state names the async method
        internal override string Describe() => RingEvents.Describe(state is not null ? state : callback) + " (posted to the ring's context)";

        public override void Execute() => callback(state);
    }
}
