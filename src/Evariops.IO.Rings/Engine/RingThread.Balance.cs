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
    private bool _forSeveral;         // whether there were others

    /// <summary>Connections this ring gave away, and took (read by diagnostics and tests).</summary>
    internal long Given, Taken;

    private int CodeIndex => Index - Pool.RingCount;

    // Not while its code goes to the thread pool (TakesStreamCode): it lacks no time, and what came would go there too. With those rings, 5 % fewer
    // short requests beside code of 5 ms
    private bool SharesConnections => _codeRing && _streamCount > 0 && TakesStreamCode && !_stopping && !IsBlocked && CodeIndex < IdleRings.Most;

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
        return _sleepless > Tuning.GiveAfterPieces && _forSeveral && Pool.Idle.Any;
    }

    private void Slept()
    {
        _sleepless = 0;
        _sleeplessFor = null;
        _forSeveral = false;
    }

    /// <summary>Ring thread: gives a piece, with its connection, to a ring that sleeps. False when it is still this one's to run.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool Give(in DueCode due)
    {
        if (TakeBack() || _toGive is not { } gift || due.Context is not { Connection: not null } context || context.Ring != this || !SharesConnections)
            return false;
        Slept();
        _toGive = null;
        gift.Piece = due;
        Interlocked.Exchange(ref _given, gift); // a full fence, before it looks who sleeps
        Given++;
        if (!Pool.Idle.WakeOne(Pool, CodeIndex))
            TakeBack(); // they all woke
        return true;
    }

    /// <summary>Ring thread, on each turn: nobody has taken what it gave yet. It does not wait for a ring that is not coming.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void SeeToGiven()
    {
        if (!Pool.Idle.WakeOne(Pool, CodeIndex))
            TakeBack();
    }

    /// <summary>Ring thread: what it gave and nobody took is its own again, due after the rest.</summary>
    private bool TakeBack()
    {
        if (Volatile.Read(ref _given) is null || Interlocked.Exchange(ref _given, null) is not { } gift)
            return false;
        DueCode piece = gift.Piece;
        gift.Piece = default;
        _toGive = gift;
        RunSoon(piece.Code, piece.State, piece.Context, piece.Request);
        return true;
    }

    /// <summary>Ring thread, with nothing to do: takes what another ring gives. It is due here then, and its connection comes to live here.</summary>
    private bool TakeGiven()
    {
        int rings = Pool.CodeRingCount, own = CodeIndex;
        for (int i = 1; i < rings; i++)
        {
            if (Pool.CodeRingAt((own + i) % rings) is not { } other || other == this || Volatile.Read(ref other._given) is null
                || Interlocked.Exchange(ref other._given, null) is not { } gift)
                continue;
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

    private bool IsAnythingGiven()
    {
        for (int i = 0; i < Pool.CodeRingCount; i++)
        {
            if (Pool.CodeRingAt(i) is { } ring && Volatile.Read(ref ring._given) is not null)
                return true;
        }

        return false;
    }

    /// <summary>Ring thread, which has nothing to do: something was given. What this ring gave itself comes first, even as it stops.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TakeWhatWaits()
    {
        if (!TakeBack() && !(TakesConnections && TakeGiven()))
            return false;
        if (IsAnythingGiven())
            Pool.Idle.WakeOne(Pool, CodeIndex); // one more for the rest
        return true;
    }

    /// <summary>Ring thread: it sleeps from here on, for whoever has something to give. False when something is there already.</summary>
    private bool SleepsForOthers()
    {
        Pool.Idle.Enter(CodeIndex);
        if (!IsAnythingGiven())
            return true;
        WokeForOthers();
        return false;
    }

    /// <summary>Ring thread: it is awake. Woken for what was given, it looks before all else: nobody else is woken until it has.</summary>
    private void WokeForOthers()
    {
        if (Pool.Idle.Leave(CodeIndex))
            return;
        bool found = TakesConnections && TakeGiven();
        Pool.Idle.Looked();
        if (found && IsAnythingGiven())
            Pool.Idle.WakeOne(Pool, CodeIndex);
    }
}
