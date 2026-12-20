using System.Diagnostics.Tracing;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// The event said before an exception that escapes a ring's thread stops the process (docs/rings/guide.md): an EventListener of
/// the process receives it, with what the wrapped exception's message carries. The stop itself ends the process, so it is
/// not run here; the ring's loop calls this method in its catch block.
/// </summary>
[Collection("Alone")]
public sealed class RingEventsTests
{
    private sealed class Listener : EventListener
    {
        public readonly List<EventWrittenEventArgs> Events = [];

        protected override void OnEventSourceCreated(EventSource source)
        {
            if (source.Name == "Evariops-IO-Rings")
                EnableEvents(source, EventLevel.Critical);
        }

        protected override void OnEventWritten(EventWrittenEventArgs e)
        {
            lock (Events)
                Events.Add(e);
        }
    }

    [Fact]
    public void A_ring_that_fails_says_which_one_how_and_in_what_state_to_a_listener_of_the_process()
    {
        using var listener = new Listener();
        RingEvents.Log.RingFailed(7, 3, "ring 3: turns 42", new InvalidOperationException("a broken invariant"));

        EventWrittenEventArgs e;
        lock (listener.Events)
            e = Assert.Single(listener.Events, x => x.EventName == "RingFailed");
        Assert.Equal(EventLevel.Critical, e.Level);
        Assert.Equal(7, e.Payload![0]);
        Assert.Equal(3, e.Payload[1]);
        Assert.Equal("ring 3: turns 42", e.Payload[2]);
        Assert.Equal(typeof(InvalidOperationException).FullName, e.Payload[3]);
        Assert.Equal("a broken invariant", e.Payload[4]);
        Assert.Contains("stops the process", string.Format(System.Globalization.CultureInfo.InvariantCulture, e.Message!, e.Payload.ToArray()));
    }
}
