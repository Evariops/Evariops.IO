namespace Evariops.IO.Rings.Tests.Models;

/// <summary>A connection that goes from a ring to another and back, and two threads that ask it for something meanwhile.</summary>
internal static class MoveModel
{
    private const int Asked = 0, Ring = 1, Queue = 2, Known = 4, Served = 5, Moves = 6; // Known: the ring that has its stream, or 2
    private const int Nobody = 2;
    private const int Reads = 1, Room = 2, Move = 4, Arrives = 8;
    private const int Took = 0, To = 1, Posts = 2;

    public static Explorer Of(bool leavesWhatIsAsked) => new(7, 3, static m =>
    {
        m.Poke(Known, 0);
        m.Poke(Moves, 2);
    }, RingOf(0, leavesWhatIsAsked), RingOf(1, leavesWhatIsAsked), Asker(Reads), Asker(Room), Asker(Move))
    {
        Always = static m => m.Peek(Queue) + m.Peek(Queue + 1) > 1 ? "The connection is posted twice: it is an item that has one place" : null,
        AtTheEnd = static m => m.Peek(Served) != (Reads | Room) || m.Peek(Asked) != 0 ? "Something that was asked is never done"
            : m.Peek(Known) != m.Peek(Ring) ? "Its ring does not know it" : null,
    };

    /// <summary>RingConnection.Ask, on any thread.</summary>
    private static Explorer.Step Asker(int what) => m =>
    {
        if (m.Pc == 0)
        {
            m.Pc = m.Or(Asked, what) == 0 ? 1 : Machine.Done;
            return $"asks for {what}";
        }

        if (m.Pc == 1)
        {
            m[To] = m.Read(Ring);
            m.Pc = 2;
            return "looks where the connection lives";
        }

        m.Add(Queue + m[To], 1);
        m.Pc = Machine.Done;
        return $"posts it to ring {m[To]}";
    };

    private static Explorer.Step RingOf(int me, bool leavesWhatIsAsked) => m =>
    {
        switch (m.Pc)
        {
            case 0:
                if (m.Read(Queue + me) == 0)
                    return null;
                m.Add(Queue + me, -1);
                m.Pc = 1;
                return "takes the connection";
            case 1: // Execute
                if (m.Read(Ring) == me)
                    m.Pc = 2;
                else if (leavesWhatIsAsked)
                    m.Pc = 10;
                else
                    (m.Pc, m[Took]) = (12, m.Exchange(Asked, 0)); // as it was: taken out first
                return "looks whether it lives here";
            case 2:
                m[Took] = m.Exchange(Asked, 0);
                m.Pc = 3;
                return $"takes what was asked: {m[Took]}";
            case 3:
                if ((m[Took] & Arrives) != 0)
                    m.Exchange(Known, me);
                m.Pc = 4;
                return "sees whether it arrives";
            case 4:
                if ((m[Took] & (Reads | Room)) != 0)
                {
                    if (m.Peek(Known) != me)
                        m.Wrong = "A ring does something for a connection that it does not know";
                    m.Or(Served, m[Took] & (Reads | Room));
                }

                m.Pc = (m[Took] & Move) != 0 ? 5 : 0;
                m[Took] = 0;
                return "does it";

            // LeaveForAnother
            case 5:
                if (m.Peek(Known) != me)
                    m.Wrong = "A ring sends away a connection that it does not know";
                m.Exchange(Known, Nobody);
                m.Pc = 6;
                return "forgets it";
            case 6:
                int before = m.Or(Asked, m.Add(Moves, -1) > 0 ? Arrives | Move : Arrives); // and it is to come back
                m[Posts] = before == 0 ? 1 : 0;
                m.Pc = 7;
                return "says that it arrives";
            case 7:
                m.Write(Ring, 1 - me);
                m.Pc = m[Posts] != 0 ? 8 : 0;
                m[Posts] = 0;
                return "names its next ring";
            case 8:
                m.Add(Queue + 1 - me, 1);
                m.Pc = 0;
                return "posts it there";

            case 10:
                m[To] = m.Read(Ring);
                m.Pc = 11;
                return "sends it on";
            case 11:
                m.Add(Queue + m[To], 1);
                m.Pc = 0;
                return $"to ring {m[To]}";

            case 12:
                m.Pc = m.Or(Asked, m[Took]) == 0 ? 10 : 0;
                m[Took] = 0;
                return "asks it anew";
            default:
                throw new InvalidOperationException();
        }
    };
}
