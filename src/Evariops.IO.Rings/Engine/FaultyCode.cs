using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// Async methods whose continuation held a service ring beyond the overrun mark (RingThread.NoteOverrun): until the end
/// of their backoff, every ring of the pool hands their continuations to the thread pool, and keeps running the others
/// inline. One table per pool: until 10 December it was the process's, and a method that held a ring of one pool was
/// handed over by every other pool for up to 100 times the hold (seen in the benchmark: a whole case handed over without
/// an overrun of its own). Before that, the backoff was the ring's: the faulty flow, handed over, came back through the round robin and held
/// the next ring, so that with the default number of rings one blocking method held some ring several times a second,
/// and each ring that it held stopped inlining everyone's code meanwhile.
/// </summary>
/// <remarks>
/// The key is the type of the async method's state machine box (what the runtime passes as the continuation's state):
/// the identity of an object, nothing read from the code. It is the method that awaited the operation; the code that held
/// the ring may be one of its callers, resumed synchronously when it returned: then every user of that method is handed
/// over during the backoff. Continuations that are not those of an async method (a delegate, a task's) have no key: their
/// ring backs off as before. A small table, written on overruns only, read once per inline continuation while it holds
/// an entry that has not expired.
/// </remarks>
internal sealed class FaultyCode
{
    private sealed class Entry(object key, long until)
    {
        public readonly object Key = key; // the box's type, or the box itself (keyed by instance)
        public readonly long Until = until;
    }

    // Measurements only (the study of the default mode, question 1): the key is the box itself, one invocation of the
    // method, rather than its type, every invocation of it
    private readonly bool _byInstance;

    public FaultyCode(bool byInstance = false) => _byInstance = byInstance;

    private readonly Entry?[] _entries = new Entry?[16];
    private long _until; // the latest end of a backoff in the table: past it, the table holds nothing

    /// <summary>Ring thread, before an inline continuation: whether its async method is in its backoff.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Holds(object? state, long now) => now < Volatile.Read(ref _until) && state is not null && Lookup(_byInstance ? Unwrap(state) : state.GetType(), now);

    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool Lookup(object key, long now)
    {
        Entry?[] entries = _entries;
        for (int i = 0; i < entries.Length; i++)
        {
            Entry? entry = Volatile.Read(ref entries[i]); // published whole by a CAS, never written after
            if (entry is not null && ReferenceEquals(entry.Key, key))
                return now < entry.Until;
        }

        return false;
    }

    /// <summary>
    /// Ring thread, on an overrun: the continuation's async method is handed over everywhere until <paramref name="until"/>.
    /// False when it has no key (not an async method), or the table is full of backoffs that have not ended.
    /// </summary>
    public bool TryAdd(object? state, long now, long until)
    {
        Type? type = KeyOf(state);
        if (type is null)
            return false;
        object key = _byInstance ? Unwrap(state!) : type;

        bool added = false;
        for (int pass = 0; pass < 2 && !added; pass++)
        {
            for (int i = 0; i < _entries.Length; i++)
            {
                Entry? entry = Volatile.Read(ref _entries[i]);
                // First pass: its own entry, if it has one. Second pass: an empty slot, or a backoff that ended.
                bool fits = pass == 0 ? entry is not null && ReferenceEquals(entry.Key, key) : entry is null || entry.Until <= now;
                if (!fits)
                    continue;
                long end = pass == 0 ? Math.Max(until, entry!.Until) : until;
                if (Interlocked.CompareExchange(ref _entries[i], new Entry(key, end), entry) == entry)
                {
                    added = true;
                    break;
                }
            }
        }

        if (!added)
            return false;
        long latest = Volatile.Read(ref _until);
        while (latest < until)
        {
            long seen = Interlocked.CompareExchange(ref _until, until, latest);
            if (seen == latest)
                break;
            latest = seen;
        }

        return true;
    }

    /// <summary>
    /// The key of a continuation: the type of its async method's state machine box (the runtime's
    /// AsyncStateMachineBox&lt;TResult, TStateMachine&gt;), unwrapped from the library's own carriers; null for anything else.
    /// </summary>
    private static object Unwrap(object state) => state is RingWorkItem { ContinuationState: { } inner } ? inner : state;

    internal static Type? KeyOf(object? state)
    {
        if (state is RingWorkItem item && item.ContinuationState is { } inner)
            state = inner;
        Type? type = state?.GetType();
        return type is { IsGenericType: true } && type.GetGenericArguments() is { Length: > 0 } arguments
            && typeof(IAsyncStateMachine).IsAssignableFrom(arguments[^1]) ? type : null;
    }

    /// <summary>Tests: forgets every entry.</summary>
    internal void Clear()
    {
        for (int i = 0; i < _entries.Length; i++)
            Volatile.Write(ref _entries[i], null);
        Volatile.Write(ref _until, 0);
    }

    /// <summary>Diagnostics: async methods in their backoff now.</summary>
    internal int Count() => _entries.Count(e => e is not null && e.Until > Stopwatch.GetTimestamp());
}
