namespace Evariops.IO.Rings;

/// <summary>Brings continuations of non-Evariops.IO.Rings awaits (timers, sockets...) back to the ring thread.</summary>
internal sealed class RingSynchronizationContext(RingThread ring) : SynchronizationContext
{
    public RingThread Ring { get; } = ring;

    public override void Post(SendOrPostCallback d, object? state) => Ring.Post(new PostedCallback(d, state));

    public override void Send(SendOrPostCallback d, object? state)
    {
        if (RingThread.Current != Ring)
            throw new NotSupportedException("Synchronous Send to a ring thread is not supported: it would block the caller on the ring.");
        d(state);
    }

    public override SynchronizationContext CreateCopy() => this;

    private sealed class PostedCallback(SendOrPostCallback callback, object? state) : RingWorkItem
    {
        public override void Execute() => callback(state);
    }
}
