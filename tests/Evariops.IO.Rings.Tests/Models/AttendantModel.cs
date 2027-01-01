namespace Evariops.IO.Rings.Tests.Models;

/// <summary>
/// The ring's code waits for an event, by way of the attendant; the ring runs something else above it, which waits for another thread; and that one sleeps for the same event first, then passes it on.
/// </summary>
internal static class AttendantModel
{
    private const int Event = 0, Freed = 1, Asked = 2, State = 3, Outcome = 4, Posted = 5;
    private const int Waits = 0, Aside = 1, Answered = 2, Returned = 3; // Attendant
    private const int Came = 1, GivenBack = 2;
    private const int HasAnswered = 0, Again = 1, Back = 2; // the ring's own

    public static Explorer Of(bool givesBack) => new(6, 3, static m => m.Poke(State, Returned), Ring(givesBack), Attendant(givesBack), Other, Owner)
    {
        AtTheEnd = static m => m.PcOf(0) != Machine.Done ? "The ring waits for good" : m.PcOf(2) != Machine.Done ? "The other thread sleeps for good" : null,
    };

    private static string Owner(Machine m)
    {
        m.Exchange(Event, 1);
        m.Pc = Machine.Done;
        return "sets the event";
    }

    private static string? Other(Machine m)
    {
        if (m.Pc == 0)
        {
            if (!m.Swaps(Event, 1, 0))
                return null;
        }
        else
        {
            m.Exchange(m.Pc == 1 ? Freed : Event, 1);
        }

        m.Pc = m.Pc == 2 ? Machine.Done : m.Pc + 1;
        return m.Pc == 1 ? "has the event" : m.Pc == 2 ? "frees the ring" : "passes the event on";
    }

    private static Explorer.Step Ring(bool givesBack) => m =>
    {
        switch (m.Pc)
        {
            case 0: // Ask
                (m.Pc, m[Back]) = (20, 1);
                return "has code that waits for the event";
            case 1: // served meanwhile: the answer, perhaps, then a piece that waits
                if (m.Read(Posted) != 0 && m.Choose(2) == 1)
                {
                    (m.Pc, m[Back]) = (10, 2);
                    return "sees that something was posted";
                }

                m.Pc = 2;
                return "runs something else";
            case 2: // StepAside
                m.Pc = m.Swaps(State, Waits, Aside) || !givesBack || m.Read(Outcome) != Came ? 5 : 3;
                return "steps aside";
            case 3:
                m.Exchange(Event, 1);
                m.Pc = 4;
                return "gives the event back";
            case 4:
                m.Write(Outcome, GivenBack);
                m.Pc = 5;
                return "says so";
            case 5:
                if (m.Read(Freed) == 0)
                    return null;
                m.Pc = 6;
                return "is free again";
            case 6: // StepBack
                int state = m.Peek(State);
                (m.Pc, m[Back]) = (7, 0);
                if (!m.Swaps(State, Aside, Waits))
                {
                    if (state == Answered && m[HasAnswered] == 0)
                        m[Again] = m.Read(Outcome) == GivenBack ? 1 : 0;
                    else if (m.Read(Outcome) == GivenBack)
                        (m.Pc, m[Back]) = (20, 7);
                    else
                        m[HasAnswered] = 1;
                }

                return "steps back";
            case 7: // served until the code can go on
                if (m[HasAnswered] != 0)
                {
                    m.Pc = Machine.Done;
                    return "goes on with its code";
                }

                if (m.Read(Posted) == 0)
                    return null;
                (m.Pc, m[Back]) = (10, 7);
                return "sees that something was posted";

            case 10: // Execute
                m.Add(Posted, -1);
                if (m[Again] != 0)
                    (m.Pc, m[Again]) = (20, 0);
                else
                    (m.Pc, m[HasAnswered], m[Back]) = (m[Back], 1, 0);
                return "sees to the answer";

            case 20: // AskAgain
                m[HasAnswered] = 0;
                m.Write(State, Waits);
                m.Pc = 21;
                return "asks the attendant";
            case 21:
                m.Exchange(Asked, 1);
                (m.Pc, m[Back]) = (m[Back], 0);
                return "wakes it";
            default:
                throw new InvalidOperationException();
        }
    };

    private static Explorer.Step Attendant(bool givesBack) => m =>
    {
        switch (m.Pc)
        {
            case 0:
                if (!m.Swaps(Asked, 1, 0))
                    return null;
                m.Pc = 1;
                return "is asked";
            case 1:
                if (!m.Swaps(Event, 1, 0))
                    return null;
                m.Pc = 2;
                return "has the event";
            case 2:
                m.Write(Outcome, Came);
                m.Pc = 3;
                return "notes it";
            case 3: // HandsOver
                m.Pc = m.Read(State) == Aside ? 4 : 7;
                return "looks whether the ring stepped aside";
            case 4:
                if (givesBack && m.Read(Outcome) == Came)
                {
                    m.Exchange(Event, 1);
                    m.Pc = 5;
                    return "gives the event back";
                }

                m.Pc = 6;
                return "has nothing to give back";
            case 5:
                m.Write(Outcome, GivenBack);
                m.Pc = 6;
                return "says so";
            case 6:
                m.Pc = m.Swaps(State, Aside, Returned) ? 0 : 3;
                return "is done, if the ring is still aside";
            case 7:
                if (m.Read(Outcome) == GivenBack)
                {
                    m.Pc = 1;
                    return "waits on: the ring came back";
                }

                m.Pc = m.Swaps(State, Waits, Answered) ? 8 : 3;
                return "answers, if the ring waits for it";
            case 8:
                m.Add(Posted, 1);
                m.Pc = 0;
                return "posts the answer";
            default:
                throw new InvalidOperationException();
        }
    };
}
