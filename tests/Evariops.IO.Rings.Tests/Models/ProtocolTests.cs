namespace Evariops.IO.Rings.Tests.Models;

/// <summary>The library's protocols between threads, in every order that their steps can take (<see cref="Explorer"/>).</summary>
public sealed class ProtocolTests
{
    private static void Check(Explorer right, Explorer wrong, string fault)
    {
        string? found = right.FindFault();
        Assert.True(found is null, found);
        found = wrong.FindFault();
        Assert.True(found is not null, $"The fault is not found, in {wrong.States} states");
        Assert.StartsWith(fault, found, StringComparison.Ordinal);
    }

    /// <summary>The explorer itself: two threads that each write, then look at what the other wrote, both see nothing without a fence between the two.</summary>
    [Fact]
    public void A_processor_may_show_a_write_late()
    {
        Check(Two(fenced: true), Two(fenced: false), "Neither saw the other");

        static Explorer Two(bool fenced) => new(2, 1, static _ => { }, Look(0, fenced), Look(1, fenced))
        {
            AtTheEnd = static m => m.RegisterOf(0, 0) + m.RegisterOf(1, 0) == 0 ? "Neither saw the other" : null,
        };

        static Explorer.Step Look(int me, bool fenced) => m =>
        {
            switch (m.Pc++)
            {
                case 0:
                    m.Write(me, 1);
                    return "writes";
                case 1:
                    if (fenced)
                        m.Fence();
                    return "goes on";
                default:
                    m[0] = m.Read(1 - me);
                    m.Pc = Machine.Done;
                    return "looks";
            }
        };
    }

    /// <summary>
    /// A ring that has too much to do gives a piece to one that sleeps (IdleRings, RingThread.Balance): whatever is given is run, by another or by who gave it, and no ring sleeps on it. Before, one that looked for a sleeper, and found none
    /// any more, left another asleep on what it had given meanwhile, until the second of its sleep was over.
    /// </summary>
    [Fact]
    public void What_a_ring_gives_is_run() => Check(GiftModel.Of(looksAgain: true), GiftModel.Of(looksAgain: false), "A piece waits for a ring that is not coming");

    /// <summary>
    /// What is asked of a connection that goes from ring to ring (RingConnection.Ask, Execute, LeaveForAnother) is done once, by the ring that has it. Before, the ring that it had left took what was asked out first, and asked it anew of the
    /// next: who asked meanwhile posted the connection a second time, to a ring that did not know it yet.
    /// </summary>
    [Fact]
    public void What_is_asked_of_a_connection_finds_it() => Check(MoveModel.Of(leavesWhatIsAsked: true), MoveModel.Of(leavesWhatIsAsked: false), "");

    /// <summary>
    /// The chains that a connection's writer hands over to whoever sends (RingOutput): each leaves once, in order, one sender at a time, and the end is said once, whether the sender is the writer or the ring, and whenever the connection is cut.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void What_is_written_leaves_once_and_the_end_is_said(bool isCut)
    {
        if (isCut)
            Check(OutputModel.Of(isCut), OutputModel.Of(isCut, forgetsWhatComesLate: true), "A chain is left");
        else
            Check(OutputModel.Of(isCut), OutputModel.Of(isCut, leavesWithoutLooking: true), "The end was never said");
    }

    /// <summary>
    /// An event that wakes one thread, for which a ring's code waits by way of another thread (Attendant) while the ring itself waits for something else: it goes to whoever else sleeps for it, and the code has its own in the end. Kept for that
    /// code, whoever was to free the ring slept for good, and the ring with it.
    /// </summary>
    [Fact]
    public void An_event_that_comes_while_the_ring_waits_for_something_else_is_given_back() => Check(AttendantModel.Of(givesBack: true), AttendantModel.Of(givesBack: false), "The ring waits for good");
}
