namespace Evariops.IO.Rings.Tests.Models;

/// <summary>A writer that hands three pieces over, then completes; the ring, which goes on with what the socket has no room for, and may cut the connection at any moment.</summary>
internal static class OutputModel
{
    private const int Waiting = 0, Over = 1, Completed = 2, Finished = 3, Sent = 4, Returned = 5, Senders = 6, Ends = 7, ToRing = 8, HandedOver = 9;
    private const int Nobody = 0, Mark = 1; // what waits is null, the mark of a sender at work, or a chain: twice the sum of its pieces, 1, 2 and 4
    private const int AllPieces = 7;
    private const int Chain = 0, Back = 1, Piece = 2, Last = 3, IsCutting = 4;

    private const int Writes = 0, Looks = 1, TakesBack = 2, Puts = 3, LooksWhetherOver = 4, Completes = 5, Ends1 = 6;
    private const int Serves = 10, CutsNow = 11;
    private const int Sends = 20, IsOver = 21, IsComplete = 22, TakesNext = 23, Took = 24, Leaves = 25, Left = 26, LeftComplete = 27, ComesBack = 28, Finishes = 30, SaysFinished = 31, Drops = 32, SaysEnd = 33;

    public static Explorer Of(bool isCut, bool leavesWithoutLooking = false, bool forgetsWhatComesLate = false) => new(10, 5, m =>
    {
        m.Begin(1, Serves);
        m.Me = 1;
        m[IsCutting] = isCut ? 1 : 0;
    }, Play(leavesWithoutLooking, forgetsWhatComesLate), Play(leavesWithoutLooking, forgetsWhatComesLate))
    {
        Always = static m => m.Peek(Senders) > 1 ? "Two threads send at once" : m.Peek(Ends) > 1 ? "The end is said twice" : null,
        AtTheEnd = m => m.Peek(Ends) == 0 ? "The end was never said"
            : m.Peek(Waiting) != Mark || (m.Peek(Sent) | m.Peek(Returned)) != AllPieces ? "A chain is left"
            : !isCut && m.Peek(Sent) != AllPieces ? "A piece was never sent" : null,
    };

    private static Explorer.Step Play(bool leavesWithoutLooking, bool forgetsWhatComesLate) => m =>
    {
        switch (m.Pc)
        {
            // ---- The writer: RingOutput.Flush, HandOver, Put, Complete
            case Writes:
                if (m[Piece] == 3)
                    m.Pc = Completes;
                else if (m.Read(Over) != 0)
                    GiveBack(m, 2 << m[Piece]++);
                else
                    m.Pc = Looks;
                return "writes";
            case Looks:
                int waiting = m.Read(Waiting);
                (m.Pc, m[Chain]) = waiting > Mark ? (TakesBack, waiting) : (Puts, 2 << m[Piece]++);
                return "looks at what waits";
            case TakesBack:
                bool isBack = m.Swaps(Waiting, m[Chain], Mark);
                m[Chain] = (2 << m[Piece]++) | (isBack ? m[Chain] : 0);
                m.Pc = Puts;
                return isBack ? "takes back what waits" : "is too late to take it back";
            case Puts:
                int before = m.Exchange(Waiting, m[Chain]);
                if (before > Mark)
                    m.Wrong = "A chain is put in the place of another";
                m[Chain] = 0;
                if (before == Nobody)
                {
                    m.Add(Senders, 1);
                    (m.Pc, m[Back]) = (IsOver, Writes);
                }
                else
                {
                    m.Pc = forgetsWhatComesLate ? Writes : LooksWhetherOver;
                }

                return "hands a chain over";
            case LooksWhetherOver:
                (m.Pc, m[Back]) = m.Read(Finished) != 0 ? (Drops, Writes) : (Writes, 0);
                return "looks whether nobody sends any more";
            case Completes:
                m.Exchange(Completed, 1);
                m.Pc = Ends1;
                return "completes";
            case Ends1:
                (m.Pc, m[Back]) = m.Swaps(Waiting, Nobody, Mark) ? (Finishes, Machine.Done) : (Machine.Done, 0);
                return "ends, if nobody sends";

            // ---- The ring: OnRoom, Cut
            case Serves:
                bool hasRoom = m.Read(ToRing) != 0;
                if (!hasRoom && m[IsCutting] == 0)
                    return null;
                if (hasRoom && (m[IsCutting] == 0 || m.Choose(2) == 0))
                {
                    m[Chain] = m.Exchange(ToRing, 0);
                    (m.Pc, m[Back]) = (Sends, Serves);
                    return "has room again";
                }

                m[IsCutting] = 0;
                m.Write(Over, 1);
                m.Pc = CutsNow;
                return "cuts the connection";
            case CutsNow:
                (m.Pc, m[Back]) = m.Swaps(Waiting, Nobody, Mark) ? (Finishes, Serves) : (Serves, 0);
                return "ends, if nobody sends";

            // ---- The sender, on either: SendAll, NextChain
            case Sends:
                if (m.Read(Over) != 0)
                {
                    GiveBack(m, m[Chain]);
                }
                else if (m.Read(HandedOver) < 2 && m.Choose(2) == 1)
                {
                    m.Exchange(ToRing, m[Chain]); // the socket is full: the ring is the sender from here on
                    m.Add(HandedOver, 1);
                    m[Chain] = 0;
                    Return(m);
                    return "leaves the rest to the ring";
                }
                else
                {
                    int sent = m.Peek(Sent), pieces = m[Chain] >> 1;
                    if ((sent & pieces) != 0 || pieces <= sent)
                        m.Wrong = "A piece is sent twice, or before one that comes first";
                    m.Or(Sent, pieces);
                }

                (m.Pc, m[Chain]) = (IsOver, 0);
                return "sends a chain";
            case IsOver:
                m[Last] = m.Read(Over);
                m.Pc = m[Last] != 0 ? TakesNext : IsComplete;
                return "looks whether it is over";
            case IsComplete:
                m[Last] = m.Read(Completed);
                m.Pc = TakesNext;
                return "looks whether the writer has completed";
            case TakesNext:
                int next = m.Exchange(Waiting, Mark);
                if (next == Nobody)
                    m.Wrong = "A sender finds no mark of its own";
                if (next > Mark)
                    (m.Pc, m[Chain]) = (Took, next);
                else if (m[Last] == 0)
                    m.Pc = Leaves;
                else
                    m.Pc = Finishes;
                return "takes what waits";
            case Took:
                if (m.Read(Over) != 0)
                {
                    GiveBack(m, m[Chain]);
                    (m.Pc, m[Chain]) = (IsOver, 0);
                    return "gives a chain back";
                }

                m.Pc = Sends;
                return "has a chain";
            case Leaves:
                if (!m.Swaps(Waiting, Mark, Nobody))
                {
                    m.Pc = IsOver;
                    return "finds one more";
                }

                m.Add(Senders, -1);
                if (leavesWithoutLooking)
                    Return(m);
                else
                    m.Pc = Left;
                return "sends no more";
            case Left:
                m.Pc = m.Read(Over) != 0 ? ComesBack : LeftComplete;
                return "looks whether it was cut meanwhile";
            case LeftComplete:
                if (m.Read(Completed) != 0)
                    m.Pc = ComesBack;
                else
                    Return(m);
                return "looks whether the writer has completed meanwhile";
            case ComesBack:
                if (m.Swaps(Waiting, Nobody, Mark))
                {
                    m.Add(Senders, 1);
                    m.Pc = IsOver;
                    return "is the sender again";
                }

                Return(m);
                return "leaves it to another";

            // ---- Finish
            case Finishes:
                m.Write(Over, 1);
                m.Pc = SaysFinished;
                return "ends";
            case SaysFinished:
                m.Write(Finished, 1);
                m.Pc = Drops;
                m[Last] = 2; // the end is to be said
                return "says that nobody sends any more";
            case Drops:
                int late = m.Exchange(Waiting, Mark);
                if (late > Mark)
                    GiveBack(m, late);
                if (m[Last] == 2)
                    m.Pc = SaysEnd;
                else
                    Return(m);
                return "drops what waits";
            case SaysEnd:
                m.Add(Ends, 1);
                Return(m);
                return "says the end";
            default:
                throw new InvalidOperationException();
        }
    };

    private static void Return(Machine m) => (m.Pc, m[Back], m[Last]) = (m[Back], 0, 0);

    private static void GiveBack(Machine m, int chain)
    {
        if (((m.Peek(Returned) | m.Peek(Sent)) & (chain >> 1)) != 0)
            m.Wrong = "A piece is given back twice, or was sent";
        m.Or(Returned, chain >> 1);
    }
}
