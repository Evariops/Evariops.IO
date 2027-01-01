using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// An object of each ring, made the first time that code on the ring asks for it: a stock of memory that serves again, a count, whatever would otherwise be shared between threads and synchronized. Only the thread of its
/// ring ever has it, and nothing of it needs to be atomic. Code that waits for something may go on elsewhere: it asks again then, and keeps none of it meanwhile.
/// </summary>
/// <remarks>Each has a place in every ring for as long as the process runs: for static fields, and not for what comes and goes.</remarks>
/// <typeparam name="T">What each ring has. It goes with its ring, and is not disposed.</typeparam>
/// <param name="make">Makes that of a ring, on its thread.</param>
public sealed class RingLocal<T>(Func<T> make)
    where T : class
{
    private readonly Func<T> _make = make ?? throw new ArgumentNullException(nameof(make));
    private readonly int _place = RingThread.NewPlace();

    /// <summary>That of the ring whose thread asks, whatever pool the ring is of. Null on any other thread, which needs something else.</summary>
    public T? Current
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (RingThread.Current is not { } ring)
                return null;
            return ring.LocalAt(_place) is { } local ? Unsafe.As<T>(local) : Make(ring);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private T Make(RingThread ring)
    {
        T made = _make() ?? throw new InvalidOperationException("There is nothing for this ring.");
        ring.SetLocal(_place, made);
        return made;
    }
}
