using System.Diagnostics;
using Evariops.IO.Rings.Interop;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings;

/// <summary>
/// Waits in the place of a piece of code that blocks on a ring, whose thread serves its sockets meanwhile
/// (RingThread.ServeWhileBlocked), then tells the ring what came. A thread that sleeps in the kernel: made the first time
/// code blocks on the ring, kept for the next.
/// </summary>
/// <remarks>
/// It is the wait that moves, and not the ring: the kernel tells another thread that a ring has something to do (an eventfd
/// registered on it) one period of its RCU late, about 20 ms (Linux 7.3, and the kernels that took its fix: 6.18).
/// <para>
/// What it waits for is a lock's or a task's event, which wakes one thread. The code that blocks can use it only once it is on the top of its ring's stack. What the ring serves meanwhile
/// may have to wait too, above it: for the same lock, as that of the thread pool's queue, or for one whose owner sleeps until the first comes. The event is then given back, for whoever sleeps, and
/// asked for again once the ring is done (<see cref="StepAside"/>). Kept, the lock was free, its next owner slept for good, and the ring with it.
/// </para>
/// </remarks>
internal sealed class Attendant : RingWorkItem
{
    private readonly RingThread _ring;
    private readonly int _asked; // an eventfd
    private volatile bool _over;
    private nint[] _handles = [];
    private long _deadline; // Stopwatch ticks; long.MaxValue: none
    private int _outcome;   // of the last wait, or GivenBack

    // Who sees to the outcome: this thread in the first two states, which the ring moves it between, and the ring in the last two
    private const int Waits = 0;    // what comes is posted to the ring
    private const int Aside = 1;    // the ring waits for something else: what comes is given back
    private const int Answered = 2; // it was posted
    private const int Returned = 3; // the wait ended while the ring waited: nothing was posted
    private int _state = Returned;

    // The ring's thread
    private bool _isAsked; // the code that blocks has not gone on yet
    private bool _again;   // what it posted was given back since: to be asked for again

    private EventWaitHandle? _event; // whichever of the two gives back: one at a time

    private Attendant(RingThread ring, int asked) => (_ring, _asked) = (ring, asked);

    /// <summary>Ring thread: whether what was asked last came.</summary>
    public bool HasAnswered { get; private set; }

    /// <summary>Ring thread, once it answered: the outcome of the wait, or null when it could not be done.</summary>
    public int? Outcome => _outcome == Failed ? null : _outcome;

    private const int Failed = -2, GivenBack = -3;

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
        _deadline = milliseconds < 0 ? long.MaxValue : Stopwatch.GetTimestamp() + milliseconds * (Stopwatch.Frequency / 1000);
        _isAsked = true;
        AskAgain();
    }

    private void AskAgain()
    {
        HasAnswered = false;
        Volatile.Write(ref _state, Waits);
        Linux.SignalEventFd(_asked);
    }

    /// <summary>Ring thread: the code that blocked goes on.</summary>
    public void Done() => _isAsked = false;

    /// <summary>
    /// Ring thread, which serves while its code waits, and is about to wait itself: from here on what comes for that code is given back, what has come already included.
    /// False when no code waits by this.
    /// </summary>
    public bool StepAside()
    {
        if (!_isAsked)
            return false;
        if (Interlocked.CompareExchange(ref _state, Aside, Waits) != Waits)
            GiveBack();
        return true;
    }

    /// <summary>Ring thread: its own wait is over, and that of the code below goes on.</summary>
    public void StepBack()
    {
        int state = Interlocked.CompareExchange(ref _state, Waits, Aside);
        if (state == Aside)
            return; // nothing came
        if (state == Answered && !HasAnswered)
            _again = _outcome == GivenBack; // it is on its way to the ring (Execute)
        else if (_outcome == GivenBack)
            AskAgain();
        else
            HasAnswered = true; // its time is over
    }

    /// <summary>What came goes to whoever else sleeps for it: an event, and nothing but events is waited for here (<see cref="RingRequestContext.WaitMayMove"/>).</summary>
    private void GiveBack()
    {
        if ((uint)_outcome >= (uint)_handles.Length)
            return; // no event: its time is over, or it was given back already
        try
        {
            _event ??= new EventWaitHandle(false, EventResetMode.AutoReset);
            using var handle = new SafeWaitHandle(_handles[_outcome], ownsHandle: false); // that of the code that waits, which is on the ring's stack: it lives
            _event.SafeWaitHandle = handle;
            if (_event.Set())
                _outcome = GivenBack;
        }
        catch (Exception e) when (e is IOException or ObjectDisposedException or OutOfMemoryException or UnauthorizedAccessException)
        {
            // Kept, for the code it came for
        }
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
            do
            {
                try
                {
                    _outcome = RingRequestContext.WaitForAny(_handles, Left());
                }
                catch (Exception)
                {
                    _outcome = Failed; // the thread that blocks tries, and says why
                }

                RaceWindow.At(RaceWindow.AttendantWoken);
            }
            while (!HandsOver());
        }

        Linux.close(_asked);
    }

    /// <summary>The outcome is the ring's to see to from here on. False when it was given back, and the ring was done by then: this thread waits on.</summary>
    private bool HandsOver()
    {
        while (true)
        {
            if (Volatile.Read(ref _state) == Aside)
            {
                GiveBack();
                RaceWindow.At(RaceWindow.AttendantGaveBack);
                if (Interlocked.CompareExchange(ref _state, Returned, Aside) == Aside)
                    return true;
            }
            else if (_outcome == GivenBack)
            {
                return false;
            }
            else if (Interlocked.CompareExchange(ref _state, Answered, Waits) == Waits)
            {
                _ring.TryPost(this);
                return true;
            }
        }
    }

    private int Left() => _deadline == long.MaxValue ? Timeout.Infinite
        : (int)Math.Clamp((_deadline - Stopwatch.GetTimestamp()) * 1000 / Stopwatch.Frequency, 0, int.MaxValue);

    public override void Execute()
    {
        if (_again)
        {
            _again = false;
            AskAgain();
        }
        else
        {
            HasAnswered = true;
        }
    }
}
