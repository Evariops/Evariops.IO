using System.Diagnostics.Tracing;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// The events of the library (dotnet-trace, dotnet-monitor, an <see cref="EventListener"/>, OpenTelemetry): event source
/// <c>Evariops-IO-Rings</c>. Nothing is formatted unless a listener is enabled.
/// </summary>
[EventSource(Name = "Evariops-IO-Rings")]
internal sealed class RingEvents : EventSource
{
    public static readonly RingEvents Log = new();

    private RingEvents()
    {
    }

    /// <summary>
    /// Code that lives on a ring held that ring's thread: the other code of the ring, and its operations, waited for it.
    /// <paramref name="ongoing"/>: it still holds it (reported by another thread); otherwise it has just returned.
    /// </summary>
    [NonEvent]
    public void RingCodeHeld(int pool, int ring, double milliseconds, bool ongoing, object? what)
    {
        if (IsEnabled(EventLevel.Warning, EventKeywords.All))
            RingCodeHeld(pool, ring, milliseconds, ongoing, Describe(what));
    }

    [Event(1, Level = EventLevel.Warning, Message = "Code that lives on ring {1} of pool {0} held its thread for {2:N1} ms (still holding it: {3}): {4}. Code started with RingPool.Run must not block nor compute for long.")]
    private void RingCodeHeld(int pool, int ring, double milliseconds, bool ongoing, string code) =>
        WriteEvent(1, pool, ring, milliseconds, ongoing, code);

    /// <summary>
    /// What holds a ring, in the words of the code: the async method whose state machine the ring resumed (the first link
    /// of an await chain, which is not always the one that blocks), or the method of a delegate.
    /// </summary>
    internal static string Describe(object? what) => what switch
    {
        null => "unknown code",
        Delegate d => $"{d.Method.DeclaringType?.FullName}.{d.Method.Name}",
        RingWorkItem item => item.Describe(),
        // The box of an async method that awaited (the runtime's AsyncStateMachineBox<TResult, TStateMachine>)
        _ when what.GetType().IsGenericType && what.GetType().GetGenericArguments().LastOrDefault() is { } machine
            && typeof(IAsyncStateMachine).IsAssignableFrom(machine) => MethodOf(machine),
        _ => what.GetType().FullName ?? what.GetType().Name,
    };

    /// <summary>
    /// The async method of a compiler-generated state machine: <c>Type.Method</c> from <c>&lt;Method&gt;d__N</c>, the local
    /// function from <c>&lt;&lt;Method&gt;g__Local|N_M&gt;d</c>, the method a lambda is in from <c>&lt;&lt;Method&gt;b__N_M&gt;d</c>.
    /// </summary>
    internal static string MethodOf(Type machine)
    {
        string inner = machine.Name.TrimStart('<');
        int close = inner.IndexOf('>');
        string method = close > 0 ? inner[..close] : inner;
        int local = inner.IndexOf(">g__", StringComparison.Ordinal);
        if (local >= 0)
        {
            int end = inner.IndexOf('|', local);
            method = $"{method}.{inner[(local + 4)..(end > local ? end : inner.Length)]}";
        }
        else if (inner.Contains(">b__", StringComparison.Ordinal))
        {
            method += " (a lambda in it)";
        }

        Type? type = machine.DeclaringType;
        while (type is not null && type.Name.StartsWith('<')) // a display class: the type the code was written in
            type = type.DeclaringType;
        return $"{type?.FullName}.{method} (async)";
    }
}
