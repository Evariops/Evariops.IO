namespace Evariops.IO.Rings;

/// <summary>Brings continuations of non-Evariops.IO.Rings awaits (timers, sockets...) back to the ring thread.</summary>
internal sealed class RingSynchronizationContext(RingThread ring) : SynchronizationContext
{
    public RingThread Ring { get; } = ring;

    /// <summary>On the ring; on the thread pool once the ring has stopped (the flow goes on without its ring).</summary>
    public override void Post(SendOrPostCallback d, object? state)
    {
        if (!Ring.TryPost(Ring.IsCurrent && _free is { } kept ? TakeKept(kept, d, state) : new PostedCallback(this, d, state)))
            ThreadPool.UnsafeQueueUserWorkItem(static s => s.d(s.state), (d, state), preferLocal: false);
    }

    public override void Send(SendOrPostCallback d, object? state)
    {
        if (RingThread.Current != Ring)
            throw new NotSupportedException("Synchronous Send to a ring thread is not supported: it would block the caller on the ring.");
        d(state);
    }

    public override SynchronizationContext CreateCopy() => this;

    // The items that ran, for what the ring's own code posts next (a yield, a task that completes on this ring): an
    // allocation each before. Ring thread only: a thread outside allocates its own, which the ring keeps once it has run.
    private const int Kept = 256;
    private PostedCallback? _free;
    private int _freeCount;

    private PostedCallback TakeKept(PostedCallback item, SendOrPostCallback d, object? state)
    {
        _free = item.NextFree;
        _freeCount--;
        item.NextFree = null;
        item.Set(d, state);
        return item;
    }

    private sealed class PostedCallback(RingSynchronizationContext owner, SendOrPostCallback d, object? s) : RingWorkItem
    {
        private SendOrPostCallback? callback = d;
        private object? state = s;

        public PostedCallback? NextFree;

        public void Set(SendOrPostCallback d, object? s) => (callback, state) = (d, s);

        internal override bool IsApplicationCode => true;

        // A continuation posted back to the ring (an await of a timer, a socket...): its state names the async method
        internal override string Describe() => RingEvents.Describe(state is not null ? state : callback) + " (posted to the ring's context)";

        public override void Execute() => callback!(state);

        internal override void Ran()
        {
            if (owner._freeCount == Kept)
                return;
            Set(null!, null); // nothing keeps the flow alive
            NextFree = owner._free;
            owner._free = this;
            owner._freeCount++;
        }
    }
}
