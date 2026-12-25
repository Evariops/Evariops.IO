using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// How long a connection has kept a thread of the pool, request after request. Where processors are few, a peer sends its
/// next request before the thread that answered has gone back to the pool: the ring received it, the server finds it there, and
/// goes on. Requests that block followed each other so on the only thread of a small container, and the other connections
/// waited until the pool made another (0.6 s; 0.1 s with Kestrel's sockets, which receive on the pool itself). A connection that
/// had its turn queues behind the others before its next request.
/// </summary>
internal static class PoolTurn
{
    /// <summary>In milliseconds, by the system's coarse clock. Most requests take a hundredth of it: they never queue again.</summary>
    private const int Length = 10;

    [ThreadStatic]
    private static long t_since; // 0: no turn that is known of

    [ThreadStatic]
    private static int t_of;     // whose: 0, the connection this thread took from its ring

    /// <summary>A thread of the pool takes a connection from its ring.</summary>
    public static void Begin()
    {
        t_since = Environment.TickCount64;
        t_of = 0;
    }

    /// <summary>It leaves it (not reached by code that throws there: the process ends).</summary>
    public static void End() => t_since = 0;

    /// <summary>
    /// Whether a connection about to serve a request here has kept this thread for longer than a turn. What the server starts
    /// by itself, as a new connection, is counted from its first request.
    /// </summary>
    /// <param name="connection">Which: an object that is its own.</param>
    public static bool IsOver(object connection)
    {
        long now = Environment.TickCount64;
        int id = RuntimeHelpers.GetHashCode(connection); // not the object: this thread would keep it. Never 0
        if (t_since != 0 && (t_of == 0 || t_of == id))
            return now - t_since > Length;
        t_since = now;
        t_of = id;
        return false;
    }

    /// <summary>What awaits it goes on once the pool has taken what was queued before, for another turn.</summary>
    public static Next Queue() => default;

    public readonly struct Next : ICriticalNotifyCompletion
    {
        public Next GetAwaiter() => this;

        public bool IsCompleted => false;

        public void GetResult()
        {
        }

        public void OnCompleted(Action continuation) => throw new NotSupportedException(); // an async method uses the other

        public void UnsafeOnCompleted(Action continuation) => ThreadPool.UnsafeQueueUserWorkItem(
            static next =>
            {
                Begin();
                next();
                End();
            },
            continuation, preferLocal: false);
    }
}
