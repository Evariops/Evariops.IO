using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// Async methods whose continuation held a service ring beyond the overrun mark (RingThread.NoteOverrun): until the end
/// of their backoff, every ring of every pool hands their continuations to the thread pool, and keeps running the others
/// inline. Before, the backoff was the ring's: the faulty flow, handed over, came back through the round robin and held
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
internal static class FaultyCode
{
    private sealed class Entry(Type type, long until)
    {
        public readonly Type Type = type;
        public readonly long Until = until;
    }

    private static readonly Entry?[] s_entries = new Entry?[16];
    private static long s_until; // the latest end of a backoff in the table: past it, the table holds nothing

    /// <summary>Ring thread, before an inline continuation: whether its async method is in its backoff.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool Holds(object? state, long now) => now < Volatile.Read(ref s_until) && state is not null && Lookup(state.GetType(), now);

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static bool Lookup(Type type, long now)
    {
        Entry?[] entries = s_entries;
        for (int i = 0; i < entries.Length; i++)
        {
            Entry? entry = Volatile.Read(ref entries[i]); // published whole by a CAS, never written after
            if (entry is not null && ReferenceEquals(entry.Type, type))
                return now < entry.Until;
        }

        return false;
    }

    /// <summary>
    /// Ring thread, on an overrun: the continuation's async method is handed over everywhere until <paramref name="until"/>.
    /// False when it has no key (not an async method), or the table is full of backoffs that have not ended.
    /// </summary>
    public static bool TryAdd(object? state, long now, long until)
    {
        Type? type = KeyOf(state);
        if (type is null)
            return false;

        bool added = false;
        for (int pass = 0; pass < 2 && !added; pass++)
        {
            for (int i = 0; i < s_entries.Length; i++)
            {
                Entry? entry = Volatile.Read(ref s_entries[i]);
                // First pass: its own entry, if it has one. Second pass: an empty slot, or a backoff that ended.
                bool fits = pass == 0 ? entry is not null && ReferenceEquals(entry.Type, type) : entry is null || entry.Until <= now;
                if (!fits)
                    continue;
                long end = pass == 0 ? Math.Max(until, entry!.Until) : until;
                if (Interlocked.CompareExchange(ref s_entries[i], new Entry(type, end), entry) == entry)
                {
                    added = true;
                    break;
                }
            }
        }

        if (!added)
            return false;
        long latest = Volatile.Read(ref s_until);
        while (latest < until)
        {
            long seen = Interlocked.CompareExchange(ref s_until, until, latest);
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
    internal static Type? KeyOf(object? state)
    {
        if (state is RingWorkItem item && item.ContinuationState is { } inner)
            state = inner;
        Type? type = state?.GetType();
        return type is { IsGenericType: true } && type.GetGenericArguments() is { Length: > 0 } arguments
            && typeof(IAsyncStateMachine).IsAssignableFrom(arguments[^1]) ? type : null;
    }

    /// <summary>Tests: forgets every entry.</summary>
    internal static void Clear()
    {
        for (int i = 0; i < s_entries.Length; i++)
            Volatile.Write(ref s_entries[i], null);
        Volatile.Write(ref s_until, 0);
    }

    /// <summary>Diagnostics: async methods in their backoff now.</summary>
    internal static int Count() => s_entries.Count(e => e is not null && e.Until > Stopwatch.GetTimestamp());
}
