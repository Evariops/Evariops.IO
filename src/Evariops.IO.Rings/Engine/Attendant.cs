using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings;

/// <summary>
/// Waits in the place of a piece of code that blocks on a ring, whose thread serves its sockets meanwhile
/// (RingThread.ServeWhileBlocked), then tells the ring what came. A thread that sleeps in the kernel: made the first time
/// code blocks on the ring, kept for the next.
/// </summary>
/// <remarks>
/// It is the wait that moves, and not the ring: the kernel tells another thread that a ring has something to do (an eventfd
/// registered on it) one period of its RCU late, about 20 ms (Linux 7.3, and the kernels that took its fix: 6.18).
/// </remarks>
internal sealed class Attendant : RingWorkItem
{
    private readonly RingThread _ring;
    private readonly int _asked; // an eventfd
    private volatile bool _over;
    private nint[] _handles = [];
    private int _milliseconds;
    private int _outcome;

    private Attendant(RingThread ring, int asked) => (_ring, _asked) = (ring, asked);

    /// <summary>Ring thread: whether what was asked last came.</summary>
    public bool HasAnswered { get; private set; }

    /// <summary>Ring thread, once it answered: the outcome of the wait, or null when it could not be done.</summary>
    public int? Outcome => _outcome == Failed ? null : _outcome;

    private const int Failed = -2;

    /// <summary>Null when the machine has no descriptor or no thread left to give.</summary>
    public static Attendant? TryStart(RingThread ring)
    {
        int asked = Linux.eventfd(0, Linux.EFD_CLOEXEC);
        if (asked < 0)
            return null;
        try
        {
            var attendant = new Attendant(ring, asked);
            new Thread(attendant.Attend, 256 * 1024) { IsBackground = true, Name = "Evariops.IO attendant" }.UnsafeStart();
            return attendant;
        }
        catch (Exception e) when (e is OutOfMemoryException or ThreadStartException)
        {
            Linux.close(asked);
            return null;
        }
    }

    /// <summary>Ring thread: waits for one of <paramref name="handles"/> from now on, and posts itself to the ring when it has.</summary>
    public void Ask(nint[] handles, int milliseconds)
    {
        _handles = handles;
        _milliseconds = milliseconds;
        HasAnswered = false;
        Linux.SignalEventFd(_asked);
    }

    /// <summary>Ring thread: it stopped.</summary>
    public void End()
    {
        _over = true;
        Linux.SignalEventFd(_asked);
    }

    private void Attend()
    {
        while (Linux.AwaitEventFd(_asked) && !_over)
        {
            try
            {
                _outcome = RingRequestContext.WaitForAny(_handles, _milliseconds);
            }
            catch (Exception)
            {
                _outcome = Failed; // the thread that blocks tries, and says why
            }

            _ring.TryPost(this);
        }

        Linux.close(_asked);
    }

    public override void Execute() => HasAnswered = true;
}
