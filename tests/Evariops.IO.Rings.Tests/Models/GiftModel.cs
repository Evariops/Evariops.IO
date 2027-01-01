namespace Evariops.IO.Rings.Tests.Models;

/// <summary>Three rings: two with a piece that they may run or give, one that sleeps, and a client that wakes it. With two pieces each, 12 million states, and no fault either.</summary>
internal static class GiftModel
{
    private const int Rings = 3;
    private const int Waiting = 0, Looking = 1, Given = 2, Offers = Given + Rings, Woken = Offers + Rings, Inbox = Woken + Rings;
    private const int Work = 0, Back = 1, At = 2, HasGiven = 3; // registers: the pieces at hand, where a part that is called goes back to, the ring looked at, and whether it gave one already: once is enough here

    private const int Turn = 0, SeeToGiven = 1, Sees = 2, Run = 3, Sleepers = 4, Gives = 5, Counts = 6, Gave = 7, Idle = 8, TakeBackIfAlone = 9, TookBackIdle = 10, Offer = 11, LookInbox = 13, LookCalled = 14, LookOwn = 15, LookOther = 16,
        Asleep = 17, Answer = 18, Answers = 19, Called = 20, Takes = 21, Taking = 22, TookOne = 23, SayLooked = 24, Rest = 25;
    private const int WakeOne = 30, Any = 31, Claim = 32, Call = 33, Rouse = 34, NobodyThere = 35, MoreWaits = 36, TakeBack = 40, TookBack = 41;

    public static Explorer Of(bool looksAgain) => new(Inbox + Rings, 4, static m =>
    {
        for (int ring = 0; ring < Rings; ring++)
        {
            m.Begin(ring, ring < 2 ? Turn : Idle);
            m.Me = ring;
            (m[Work], m[HasGiven]) = ring < 2 ? (1, 0) : (0, 1); // the third gives nothing
        }
    }, Ring(0, looksAgain), Ring(1, looksAgain), Ring(2, looksAgain), Client)
    {
        AtTheEnd = static m =>
        {
            for (int ring = 0; ring < Rings; ring++)
            {
                if (m.Peek(Given + ring) != 0 || m.Peek(Inbox + ring) != 0 || m.RegisterOf(ring, Work) != 0)
                    return "A piece waits for a ring that is not coming";
            }

            return m.Peek(Waiting) != 0 || m.Peek(Looking) != 0 ? "The counts are wrong" : null;
        },
    };

    /// <summary>A request for the ring that sleeps.</summary>
    private static string? Client(Machine m)
    {
        if (m.Pc == 0)
            m.Add(Inbox + Rings - 1, 1);
        else
            m.Exchange(Woken + Rings - 1, 1);
        return m.Pc++ == 0 ? "asks for something" : Ended(m, "wakes its ring");
    }

    private static string Ended(Machine m, string did)
    {
        m.Pc = Machine.Done;
        return did;
    }

    private static Explorer.Step Ring(int me, bool looksAgain) => m =>
    {
        switch (m.Pc)
        {
            case Turn:
                if (me != Rings - 1)
                    goto case SeeToGiven; // nobody asks anything of this one
                m[Work] += m.Exchange(Inbox + me, 0);
                m.Pc = SeeToGiven;
                return "begins a turn";

            case SeeToGiven: // RingThread.SeeToGiven
                bool gave = m.Read(Given + me) != 0;
                (m.Pc, m[Back]) = gave ? (WakeOne, Sees) : (Run, 0);
                return gave ? "sees to what it gave" : "goes on";

            case Run:
                if (m[Work] == 0)
                    goto case Idle;
                if (m[HasGiven] == 0 && m.Choose(2) == 1)
                {
                    (m.Pc, m[At]) = (Sleepers, 0);
                    return "would give a piece";
                }

                m[Work]--;
                m.Pc = Turn;
                return "runs a piece";

            // RingThread.Give
            case Sleepers:
                if (m.Read(Offers + Other(me, m[At])) == 1)
                {
                    (m.Pc, m[At]) = (Gives, 0);
                }
                else if (++m[At] == Rings - 1)
                {
                    m[Work]--;
                    (m.Pc, m[At]) = (Turn, 0); // none sleeps: it runs the piece
                }

                return "looks for a ring that sleeps";
            case Gives:
                m.Exchange(Given + me, 1); // seen by the others before it is counted, or not
                m[Work]--;
                m[HasGiven] = 1;
                m.Pc = Counts;
                return "gives a piece";
            case Counts:
                m.Add(Waiting, 1);
                (m.Pc, m[Back]) = (WakeOne, Gave);
                return "counts it";

            // TakeBackUnlessCalledFor, then SleepForWork
            case Idle:
                m.Pc = m.Read(Given + me) != 0 ? TakeBackIfAlone : Offer;
                return "is idle";
            case TakeBackIfAlone:
                (m.Pc, m[Back]) = m.Read(Looking) == 0 ? (TakeBack, TookBackIdle) : (Offer, 0);
                return "looks whether a ring is on its way";
            case Offer:
                m.Exchange(Offers + me, 1); // a write, and the fence behind it
                m.Pc = me == Rings - 1 ? LookInbox : LookCalled;
                return "offers itself, and is about to sleep";
            case LookInbox:
                m.Pc = m.Read(Inbox + me) != 0 ? Answer : LookCalled;
                return "looks at its inbox";
            case LookCalled:
                m.Pc = m.Read(Offers + me) == 2 ? Answer : LookOwn;
                return "looks whether it is called";
            case LookOwn:
                m.Pc = m.Read(Given + me) != 0 ? LookOther : Asleep;
                return "looks at what it gave";
            case LookOther:
                m.Pc = m.Read(Looking) == 0 ? Answer : Asleep;
                return "looks whether a ring is on its way";
            case Asleep:
                if (m.Read(Woken + me) == 0)
                    return null;
                m.Exchange(Woken + me, 0);
                m.Pc = Answer;
                return "wakes";

            // AnswerCalls, AnswerCall
            case Answer:
                m.Pc = m.Read(Offers + me) != 0 ? Answers : Turn;
                return "is awake";
            case Answers:
                (m.Pc, m[Back]) = m.Exchange(Offers + me, 0) == 2 ? (TakeBack, Called) : (Turn, 0);
                return "offers itself no more";
            case Takes:
                m.Pc = m.Read(Waiting) != 0 ? Taking : SayLooked;
                return "looks at what is given";
            case Taking:
                int other = Other(me, m[At]);
                if (m.Exchange(Given + other, 0) != 0)
                    (m.Pc, m[At]) = (TookOne, 0);
                else if (++m[At] == Rings - 1)
                    (m.Pc, m[At]) = (SayLooked, 0);
                return $"looks for what ring {other} gives";
            case TookOne:
                m.Add(Waiting, -1);
                m[Work]++;
                m.Pc = SayLooked;
                return "counts it";
            case SayLooked:
                m.Exchange(Looking, 0);
                m.Pc = Rest;
                return "has looked";
            case Rest:
                (m.Pc, m[Back]) = m.Read(Waiting) != 0 ? (WakeOne, Turn) : (Turn, 0);
                return "looks at what is left";

            // IdleRings.WakeOne
            case WakeOne:
                if (m.Read(Looking) != 0)
                    return Ends(m, true, "is told that a ring is on its way");
                (m.Pc, m[At]) = (Any, 0);
                return "calls a ring";
            case Any:
                if (m.Read(Offers + Other(me, m[At])) == 1)
                    (m.Pc, m[At]) = (Claim, 0);
                else if (++m[At] == Rings - 1)
                    return Ends(m, false, "sees that none sleeps");
                return "looks for one that sleeps";
            case Claim:
                if (!m.Swaps(Looking, 0, 1))
                    return Ends(m, true, "is told that a ring is on its way");
                (m.Pc, m[At]) = (Call, 0);
                return "says that a ring is on its way";
            case Call:
                int called = Other(me, m[At]);
                if (m.Swaps(Offers + called, 1, 2))
                    m.Pc = Rouse;
                else if (++m[At] == Rings - 1)
                    (m.Pc, m[At]) = (NobodyThere, 0); // they all woke
                return $"calls ring {called}";
            case Rouse:
                m.Exchange(Woken + Other(me, m[At]), 1);
                return Ends(m, true, "wakes it");
            case NobodyThere:
                m.Exchange(Looking, 0);
                if (!looksAgain)
                    return Ends(m, false, "says that none is on its way");
                m.Pc = MoreWaits;
                return "says that none is on its way";
            case MoreWaits:
                if (m.Read(Waiting) == 0)
                    return Ends(m, false, "sees that nothing waits");
                (m.Pc, m[At]) = (Any, 0);
                return "looks again";

            // RingThread.TakeBack
            case TakeBack:
                if (m.Exchange(Given + me, 0) == 0)
                    return Ends(m, false, "has nothing to take back");
                m.Pc = TookBack;
                return "takes its piece back";
            case TookBack:
                m.Add(Waiting, -1);
                m[Work]++;
                return Ends(m, true, "counts it");
            default:
                throw new InvalidOperationException();
        }
    };

    /// <summary>The others, one after the other: a ring that is awake finds nothing of its own.</summary>
    private static int Other(int me, int at) => (me + 1 + at) % Rings;

    /// <summary>A part that was called ends: its caller goes on by what it found.</summary>
    private static string Ends(Machine m, bool result, string did)
    {
        (m.Pc, m[Back]) = m[Back] switch
        {
            Sees => result ? (Run, 0) : (TakeBack, Run),
            Gave => result ? (Turn, 0) : (TakeBack, Turn),
            TookBackIdle => (result ? Turn : Offer, 0),
            Called => (result ? SayLooked : Takes, 0),
            _ => (m[Back], 0),
        };
        m[At] = 0;
        return did;
    }
}
