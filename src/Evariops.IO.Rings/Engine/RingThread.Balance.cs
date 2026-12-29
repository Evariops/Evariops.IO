using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>A connection that may go to live on another ring (<see cref="RingRequestContext.Connection"/>).</summary>
internal interface IMovesBetweenRings
{
    /// <summary>Any thread: it goes there as soon as nothing is under way with the ring it leaves, if ever.</summary>
    void MoveTo(RingThread ring);
}

// Several connections that compute may share one ring while the others have nothing to do: each is served by the ring that receives it.
// A ring that has more than it can serve never sleeps. When it has run some pieces of code in a row for several connections, and
// another ring sleeps that has time to offer, it gives that one the next piece, with its connection: what follows arrives there, and
// nothing moves any more once each ring has its share. Nothing is timed, and nothing is kept about a connection. A piece costs a count.
internal sealed partial class RingThread
{
    /// <summary>A piece on its way from a ring to another. Each ring has one, that comes back to it.</summary>
    private sealed class Gift
    {
        public DueCode Piece;
    }

    private Gift? _given;             // for whichever ring is idle: whoever takes it out of here has it, this ring too
    private Gift? _toGive = new();    // null while another ring has it in its hands
    private int _sleepless;           // the pieces run since the ring last slept, or gave
    private RingRequestContext? _sleeplessFor; // the first of their connections
    private int _looksAfter = Tuning.GiveAfterPieces; // of those pieces: it then looks for a ring that sleeps
    private bool _forSeveral;         // whether there were others

    /// <summary>Connections this ring gave away, and took (read by diagnostics and tests).</summary>
    internal long Given, Taken;

    private int CodeIndex => Index - Pool.RingCount;

    // Not while its code goes to the thread pool (TakesStreamCode): it lacks no time, and what came would go there too. With those rings, 5 % fewer
    // short requests beside code of 5 ms
    private bool SharesConnections => _codeRing && _streamCount > 0 && TakesStreamCode && !_stopping && !IsBlocked;

    // A ring with as much to do as the others sleeps too, for a moment. The one that has time to offer woke for one connection last time, or for
    // none. Without this, connections that all did the same went from ring to ring: a median of 111 us and not 97, 64 of them on four processors
    private bool TakesConnections => SharesConnections && !_forSeveral;

    /// <summary>Ring thread, before each piece: whether another ring had better run it.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool IsShortOfSleep(in DueCode due)
    {
        if (_sleepless++ == 0)
            _sleeplessFor = due.Context;
        else if (_sleeplessFor != due.Context)
            _forSeveral = true; // one connection alone would keep any ring as busy
        return _sleepless > _looksAfter && _forSeveral && MayGive(due);
    }

    // Before any other ring is looked at. From the count on, the first piece that can be given is: were it only the one that has the count, another
    // kind of piece might be there each time, and a connection would stay for ever where it is one too many
    private bool MayGive(in DueCode due) => _toGive is not null && due.Context is { Connection: not null } context && context.Ring == this;

    private void Slept()
    {
        _sleepless = 0;
        _looksAfter = Tuning.GiveAfterPieces;
        _sleeplessFor = null;
        _forSeveral = false;
    }

    /// <summary>Ring thread: gives a piece, with its connection, to a ring that sleeps. False when it is still this one's to run.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool Give(in DueCode due)
    {
        _looksAfter = _sleepless + Tuning.GiveAfterPieces; // one that is short of sleep for good does not look at all the others before each piece
        if (TakeBack() || _toGive is not { } gift || !SharesConnections || !Pool.Idle.Any)
            return false;
        Slept();
        _toGive = null;
        gift.Piece = due;
        Volatile.Write(ref _given, gift);
        Pool.Idle.Gave(); // a full fence, before it looks who sleeps
        Given++;
        if (!Pool.Idle.WakeOne(CodeIndex))
            TakeBack(); // they all woke
        return true;
    }

    /// <summary>Ring thread, on each turn: nobody has taken what it gave yet. It does not wait for a ring that is not coming.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void SeeToGiven()
    {
        if (!Pool.Idle.WakeOne(CodeIndex))
            TakeBack();
    }

    /// <summary>Ring thread: what it gave and nobody took is its own again, due after the rest.</summary>
    private bool TakeBack()
    {
        if (Volatile.Read(ref _given) is null || Interlocked.Exchange(ref _given, null) is not { } gift)
            return false;
        Pool.Idle.Took();
        DueCode piece = gift.Piece;
        gift.Piece = default;
        _toGive = gift;
        RunSoon(piece.Code, piece.State, piece.Context, piece.Request);
        return true;
    }

    /// <summary>Ring thread, with nothing to do: takes what another ring gives. It is due here then, and its connection comes to live here.</summary>
    private bool TakeGiven()
    {
        if (!Pool.Idle.IsAnythingWaiting)
            return false;
        int rings = Pool.CodeRingCount, own = CodeIndex;
        for (int i = 1; i < rings; i++)
        {
            if (Pool.CodeRingAt((own + i) % rings) is not { } other || other == this || Volatile.Read(ref other._given) is null
                || Interlocked.Exchange(ref other._given, null) is not { } gift)
                continue;
            Pool.Idle.Took();
            DueCode piece = gift.Piece;
            gift.Piece = default;
            Volatile.Write(ref other._toGive, gift);
            Taken++;
            piece.Context!.Connection!.MoveTo(this);
            RunSoon(piece.Code, piece.State, piece.Context, piece.Request);
            return true;
        }

        return false;
    }

    // A ring says that it offers itself, then that it sleeps, then has a full fence, then looks whether it was called; whoever calls it says so with
    // a full fence, then looks whether it sleeps. One of the two sees the other. And it is called while it offers itself or not at all: it answers
    // as it wakes, before any piece of code, which could hold it for long while the giver sleeps.

    /// <summary>Any thread: whether it sleeps, and would take a connection from a ring that has too many.</summary>
    internal bool OffersItself => Volatile.Read(ref _shared.Offers) == 1;

    /// <summary>Any thread, with something given: has it look. False when it is awake, or called already.</summary>
    internal bool TryCall()
    {
        if (Interlocked.CompareExchange(ref _shared.Offers, 2, 1) != 1)
            return false;
        Wake();
        return true;
    }

    /// <summary>Ring thread, about to sleep. With something given, it is one of those that may be called for it.</summary>
    private void OfferItself()
    {
        if (TakesConnections || _given is not null)
            Volatile.Write(ref _shared.Offers, 1);
    }

    /// <summary>Ring thread, about to sleep: whether something has to be seen to first. Its caller has a full fence before.</summary>
    private bool IsCalled => Volatile.Read(ref _shared.Offers) == 2 || (_given is not null && !Pool.Idle.IsOneOnItsWay);

    /// <summary>Ring thread: it is awake, or stays so.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void AnswerCalls()
    {
        if (_shared.Offers != 0 && Interlocked.Exchange(ref _shared.Offers, 0) == 2)
            AnswerCall();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void AnswerCall()
    {
        if (!TakeBack() && TakesConnections)
            TakeGiven();
        Pool.Idle.Looked();
        if (Pool.Idle.IsAnythingWaiting)
            Pool.Idle.WakeOne(CodeIndex); // for the rest, or for what this one could not take
    }

    /// <summary>
    /// Ring thread, with nothing to do: what it gave is its own again, unless a ring is on its way. Taken back at once, while the other woke, it was
    /// given again 16 pieces later, at the same point of the same requests, and taken back again: 16,000 times in 30 seconds, once.
    /// </summary>
    private bool TakeBackUnlessCalledFor() => !Pool.Idle.IsOneOnItsWay && TakeBack();
}
