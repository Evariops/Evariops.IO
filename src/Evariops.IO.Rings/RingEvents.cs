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
    /// Ring code (started with RingPool.Run) held its ring's thread: the other code of the ring, and its operations, waited
    /// for it. <paramref name="ongoing"/>: it still holds it (reported by another thread); otherwise it has just returned.
    /// </summary>
    [NonEvent]
    public void RingCodeHeld(int pool, int ring, double milliseconds, bool ongoing, object? what)
    {
        if (IsEnabled(EventLevel.Warning, EventKeywords.All))
            RingCodeHeld(pool, ring, milliseconds, ongoing, Describe(what));
    }

    [Event(1, Level = EventLevel.Warning, Message = "Ring code on ring {1} of pool {0} held its thread for {2:N1} ms (still holding it: {3}): {4}. Code started with RingPool.Run must not block nor compute for long.")]
    private void RingCodeHeld(int pool, int ring, double milliseconds, bool ongoing, string code) =>
        WriteEvent(1, pool, ring, milliseconds, ongoing, code);

    /// <summary>
    /// A service ring's thread was held: the ring's other callers and operations waited, and the pool routes new
    /// operations to the other rings meanwhile. Reported by another ring while it lasts, and by the ring itself when the
    /// code returns. What held it: ordinary code resumed on the ring (ResumeMode.Ring), named while it lasts and when it
    /// returns; a direct call of the ring (a synchronous read or write on a device that does not answer); or no code of the
    /// application (the library's own work).
    /// <paramref name="issued"/>: operations that code issued on the ring meanwhile; with the ring still held, a synchronous
    /// wait for one of them is likely, which never ends (the ring that would complete it is the one held).
    /// </summary>
    [NonEvent]
    public void OrdinaryCodeHeld(int pool, int ring, double milliseconds, bool ongoing, object? what, int issued, bool directCall = false)
    {
        if (IsEnabled(EventLevel.Warning, EventKeywords.All))
        {
            string code, hint;
            if (directCall)
            {
                code = "a direct call of the ring (a synchronous read or write: the device has not answered yet)";
                hint = "the device is slow or does not answer; the ring's other operations wait behind it";
            }
            else if (what is null)
            {
                code = "no code of the application (the library's own work on the ring)";
                hint = "not a fault of the application's code";
            }
            else
            {
                code = Describe(what);
                hint = ongoing && issued > 0
                    ? $"it issued {issued} operation(s) on this ring meanwhile: a synchronous wait for one of them (.Wait(), .Result) would never end"
                    : "ordinary code must not block nor compute for long after an await, or use ResumeMode.ThreadPool";
            }

            OrdinaryCodeHeld(pool, ring, milliseconds, ongoing, code, hint);
        }
    }

    [Event(2, Level = EventLevel.Warning, Message = "Ordinary code resumed on ring {1} of pool {0} held its thread for {2:N1} ms (still holding it: {3}): {4}; {5}.")]
    private void OrdinaryCodeHeld(int pool, int ring, double milliseconds, bool ongoing, string code, string hint) =>
        WriteEvent(2, pool, ring, milliseconds, ongoing, code, hint);

    /// <summary>
    /// An exception escaped a ring's thread: the process is about to end, as with one that escapes a work item of the thread
    /// pool. Written synchronously before the exception goes up: an <see cref="EventListener"/> of the process receives it;
    /// a session outside the process (EventPipe: dotnet-trace, dotnet-monitor) may lose it with the process (measured: lost).
    /// The message of the exception, which carries the same, is the channel that always arrives.
    /// </summary>
    [NonEvent]
    public void RingFailed(int pool, int ring, string state, Exception exception)
    {
        if (IsEnabled(EventLevel.Critical, EventKeywords.All))
            RingFailed(pool, ring, state, exception.GetType().FullName ?? exception.GetType().Name, exception.Message);
    }

    [Event(3, Level = EventLevel.Critical, Message = "An exception escaped ring {1} of pool {0}, which stops the process: {3}: {4} ({2}).")]
    private void RingFailed(int pool, int ring, string state, string exceptionType, string message) =>
        WriteEvent(3, pool, ring, state, exceptionType, message);

    /// <summary>
    /// Ordinary code resumed on a ring (ResumeMode.Ring) held it for more than 400 µs, an overrun: counted by the meter
    /// (evariops.io.rings.ordinary_code.overruns), and the ring then hands that code (or its own continuations, for a
    /// shorter one) to the thread pool for a while. Named here, at level Informational, for every overrun: OrdinaryCodeHeld
    /// names only those of 25 ms and more. Written by the ring when the code returns; nothing is written without a listener
    /// at that level.
    /// </summary>
    [NonEvent]
    public void OrdinaryCodeOverran(int pool, int ring, double milliseconds, object? what)
    {
        if (IsEnabled(EventLevel.Informational, EventKeywords.All))
            OrdinaryCodeOverran(pool, ring, milliseconds, Describe(what));
    }

    [Event(5, Level = EventLevel.Informational, Message = "Ordinary code resumed on ring {1} of pool {0} held it for {2:N2} ms: {3}.")]
    private void OrdinaryCodeOverran(int pool, int ring, double milliseconds, string code) =>
        WriteEvent(5, pool, ring, milliseconds, code);

    /// <summary>
    /// The kernel (or the engine) refused to register memory of a ring: the first refusal of a pool, once. Operations on
    /// that memory still work, its pages are pinned for each of them instead (about a quarter of the kernel's work on a
    /// 4 KiB read with O_DIRECT). The count of every refusal is the meter's evariops.io.rings.memory.registrations_refused.
    /// </summary>
    [Event(4, Level = EventLevel.Warning, Message = "Pool {0}, ring {1}: memory not registered with the kernel: {2}. Operations on it still work, at a higher cost each.")]
    public void MemoryRegistrationRefused(int pool, int ring, string reason)
    {
        if (IsEnabled(EventLevel.Warning, EventKeywords.All))
            WriteEvent(4, pool, ring, reason);
    }

    /// <summary>The kernel refused the buffers that the sockets of a ring share: each connection has 64 KiB of its own from its first bytes on, and more calls. Once per ring.</summary>
    [Event(6, Level = EventLevel.Warning, Message = "Pool {0}, ring {1}: the kernel refused its receive buffers: {2}. Its connections receive into memory of their own, 64 KiB each.")]
    public void ReceiveBuffersRefused(int pool, int ring, string reason)
    {
        if (IsEnabled(EventLevel.Warning, EventKeywords.All))
            WriteEvent(6, pool, ring, reason);
    }

    /// <summary>
    /// What holds a ring, in the words of the code: the async method whose state machine the ring resumed (the first link
    /// of an await chain, which is not always the one that blocks), or the method of a delegate.
    /// </summary>
    internal static string Describe(object? what) => what switch
    {
        null => "unknown code",
        Action { Target: IRingBox box } => Describe(box),
        Delegate d => $"{d.Method.DeclaringType?.FullName}.{d.Method.Name}",
        RingWorkItem item => item.Describe(),
        _ when MachineOf(what) is { } machine => MethodOf(machine),
        Task => "async code whose method is not known", // built with runtime async, as .NET 11's own: there is no state machine to tell it
        _ => what.GetType().FullName ?? what.GetType().Name,
    };

    /// <summary>The state machine in the box of an async method that awaited (the runtime's AsyncStateMachineBox&lt;TResult, TStateMachine&gt;, the library's RingMethodBox).</summary>
    private static Type? MachineOf(object box) =>
        box.GetType() is { IsGenericType: true } type && type.GetGenericArguments()[^1] is var machine && typeof(IAsyncStateMachine).IsAssignableFrom(machine) ? machine : null;

    /// <summary>
    /// The same, for the application's log: null when it is not the application's, nor that of a library it uses. A request that has awaited nothing yet runs in the server's own method, whose
    /// name says nothing of what holds the ring.
    /// </summary>
    internal static string? NameOfApplications(object? what)
    {
        if (what is RingWorkItem item)
            return item.Describe() is var name && name.Contains('.') ? name : null; // of a body or a callback that it was given; otherwise the library's own
        Type? writtenIn = what switch
        {
            null => null,
            Action { Target: IRingBox box } => MachineOf(box),
            Delegate d => d.Method.DeclaringType,
            _ => MachineOf(what),
        };
        return writtenIn is null || IsOfTheServer(writtenIn.Assembly) ? null : Describe(what);
    }

    private static bool IsOfTheServer(System.Reflection.Assembly assembly) =>
        assembly == typeof(RingEvents).Assembly || (assembly.GetName().Name is { } name
            && (name is "Evariops.IO.Rings.Network" or "Evariops.IO.Rings.Kestrel" || name.StartsWith("System.", StringComparison.Ordinal)
                || name.StartsWith("Microsoft.AspNetCore.", StringComparison.Ordinal) || name.StartsWith("Microsoft.Extensions.", StringComparison.Ordinal)));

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
