using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using System.Runtime.Versioning;
using System.Threading.Tasks.Sources;

namespace Evariops.IO.Rings.Network;

/// <summary>
/// A read whose bytes the kernel puts where the reader wants them (<see cref="RingInput.ReadIntoAsync"/>). From when it begins until it is over, it is the ring's, with all that the connection
/// received: the ring alone copies there, has the kernel write there, and says that it is over. Whoever gives it up asks the ring, which waits for the kernel to let go. One for a connection, for one
/// read after the other.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class DirectRead(RingConnection connection, RingInput input) : IValueTaskSource<int>, IThreadPoolWorkItem
{
    private const int Idle = 0, Runs = 1, Awaited = 2, Over = 3;
    private int _state;
    private short _version;

    // The reader's until it begins, then the ring's until it is over
    private nint _address;
    private int _length, _filled;
    private Exception? _failure;
    private bool _isLost;   // given up, before all of it came
    private long _upTo;     // where what the connection received ended then

    private MemoryHandle _pin;
    private int _isPinned;  // whoever puts 0 back lets go of the memory, once

    // The wait
    private RingAwaiter _awaiter;
    private RingWaiter _waiter;
    private bool _waited;
    private CancellationToken _token;
    private CancellationTokenRegistration _registration;
    private GiveUp? _giveUp, _spare; // of this read, and one whose token can cancel it no more

    /// <summary>What the token of a read calls: of that one, and of no later one.</summary>
    private sealed class GiveUp(RingConnection connection)
    {
        private int _isAsked;

        public bool IsAsked => Volatile.Read(ref _isAsked) != 0;

        public void Cancel()
        {
            Interlocked.Exchange(ref _isAsked, 1);
            connection.AskRead();
        }
    }

    /// <summary>Whether what the connection received is out of the reader's hands: from when it begins until its result is taken.</summary>
    public bool IsActive => Volatile.Read(ref _state) != Idle;

    /// <summary>Whether the ring is to see to it (<see cref="RingInput.SeeToRead"/>).</summary>
    public bool IsRunning => Volatile.Read(ref _state) is Runs or Awaited;

    public bool IsGivenUp => _giveUp is { IsAsked: true };

    // ---- The reader ---------------------------------------------------------------------------------------------

    /// <summary>Before anything of what came is taken: the application's code pins memory that it manages itself, and may refuse.</summary>
    public unsafe void Pin(Memory<byte> destination)
    {
        _pin = destination.Pin();
        Volatile.Write(ref _isPinned, 1);
        _address = (nint)_pin.Pointer;
        _length = destination.Length;
    }

    /// <summary>Its first <paramref name="filled"/> bytes are there. The rest is the ring's to see to.</summary>
    public ValueTask<int> Begin(int filled, CancellationToken cancellationToken)
    {
        _filled = filled;
        if (cancellationToken.CanBeCanceled)
        {
            _token = cancellationToken;
            _giveUp = _spare ?? new GiveUp(connection);
            _spare = null;
        }

        Interlocked.Exchange(ref _state, Runs);
        if (_giveUp is { } giveUp)
            _registration = cancellationToken.UnsafeRegister(static g => ((GiveUp)g!).Cancel(), giveUp);
        connection.AskRead();
        return new ValueTask<int>(this, _version);
    }

    ValueTaskSourceStatus IValueTaskSource<int>.GetStatus(short token)
    {
        if (token != _version)
            return ValueTaskSourceStatus.Faulted; // GetResult says why: not everybody who asks this can catch it (ValueTask.AsTask)
        return Volatile.Read(ref _state) == Over ? ValueTaskSourceStatus.Succeeded : ValueTaskSourceStatus.Pending;
    }

    void IValueTaskSource<int>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
    {
        if (token != _version || _awaiter.IsSet)
        {
            RingAwaiter.Refuse(this, continuation, state);
            return;
        }

        _awaiter.Set(continuation, state, flags);
        _waited = true;
        _waiter = connection.Waiter;
        if (Interlocked.CompareExchange(ref _state, Awaited, Runs) != Runs)
            ResumeOnPool(); // over meanwhile. Never from here: the reader is still on the stack
    }

    int IValueTaskSource<int>.GetResult(short token)
    {
        if (token != _version || RingAwaiter.IsRefused(this) || Volatile.Read(ref _state) != Over) // asked too early, it would say that the memory is free
            ThrowMisuse();
        _version++;
        if (_waited)
            connection.TookThread();
        _waited = false;
        CancellationToken asked = _token;
        if (_giveUp is { } giveUp)
        {
            if (_registration.Unregister()) // not Dispose, which waits for a callback that runs. This one never ran and never will: it serves the next read
                _spare = giveUp;
            _registration = default;
            _giveUp = null;
            _token = default;
        }

        Exception? failure = _failure;
        bool isLost = _isLost;
        int filled = _filled;
        _failure = null;
        _isLost = false;
        if (Interlocked.Exchange(ref _isPinned, 0) != 0) // otherwise the connection is over, which let go of the memory: nobody will read what had come
        {
            if (isLost)
                input.PutBack(RawMemory.Span(_address, filled), _upTo - filled);
            _pin.Dispose();
            _pin = default;
        }

        Volatile.Write(ref _state, Idle);
        if (failure is not null)
            ExceptionDispatchInfo.Throw(failure);
        return isLost ? throw new OperationCanceledException(asked) : filled;
    }

    /// <summary>The connection is over, and perhaps nobody takes the result of this: the collector may move the memory.</summary>
    public void LetGo()
    {
        if (Volatile.Read(ref _isPinned) == 0 || Interlocked.Exchange(ref _isPinned, 0) == 0)
            return;
        _pin.Dispose();
        _pin = default;
    }

    // ---- The ring -----------------------------------------------------------------------------------------------

    public bool IsFull => _filled == _length;

    /// <summary>What is left to fill, as the kernel wants it.</summary>
    public (nint Address, int Length) Left => (_address + _filled, _length - _filled);

    public Span<byte> Room => RawMemory.Span(_address + _filled, _length - _filled);

    public void Filled(int bytes) => _filled += bytes;

    /// <summary>
    /// Nobody writes there any more: the reader goes on, with what came if there is no <paramref name="failure"/>. <paramref name="isLost"/>: it was given up before all of it came, and what did, of which
    /// the last byte is at <paramref name="upTo"/>, is to be read again.
    /// </summary>
    public void End(Exception? failure, bool isLost, long upTo)
    {
        (_failure, _isLost, _upTo) = (failure, isLost, upTo);
        if (Interlocked.Exchange(ref _state, Over) != Awaited)
            return;
        RingThread ring = connection.Ring;
        if (connection.ServesOnRing && _awaiter.MayRunOn(ring) && connection.Requests.Resumes(_waiter == RingWaiter.Request))
            _awaiter.RunOn(ring, connection.Requests, request: _waiter != RingWaiter.Server);
        else
            ResumeOnPool();
    }

    /// <summary>Any thread, several at once perhaps: the ring has stopped, and will see to nothing.</summary>
    public void Refuse(Exception failure)
    {
        for (int state = Volatile.Read(ref _state); state is Runs or Awaited;)
        {
            _failure = failure;
            int seen = Interlocked.CompareExchange(ref _state, Over, state);
            if (seen == state && state == Awaited)
                ResumeOnPool();
            state = seen == state ? Over : seen;
        }
    }

    private void ResumeOnPool() => System.Threading.ThreadPool.UnsafeQueueUserWorkItem(this, preferLocal: false);

    void IThreadPoolWorkItem.Execute() => _awaiter.RunOnPool();

    [DoesNotReturn]
    private static void ThrowMisuse() => throw new InvalidOperationException("Concurrent reads are not supported.");
}
