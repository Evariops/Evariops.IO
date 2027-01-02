using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings;

/// <summary>
/// Test hooks: called inside the windows where two threads race, so that a test can hold one of them there while the
/// other acts (LockFreeRaceTests), or widen a window (a completion published, its continuation not run yet).
/// </summary>
/// <remarks>
/// The hooks exist only in a process that sets the AppContext switch <c>Evariops.IO.Rings.RaceWindows</c> (the test
/// project does). The switch is read once into a static read-only field, which tiered compilation turns into a
/// constant: in any other process every site compiles to nothing.
/// </remarks>
internal static class RaceWindow
{
    public const int WriterWaitPublished = 1, WriterWake = 2, WriterWoken = 3;
    public const int PumpWaitPublished = 4, PumpWake = 5, PumpWoken = 6;
    public const int PoolRingCreated = 12, UringCreating = 13; // failures injected while a pool is built
    public const int WakeTaken = 14;                            // a thread took the right to wake a sleeping ring, before it does
    public const int DrainerStarting = 18;                      // a drainer is about to start (failures injected)
    public const int DrainerSleeping = 25;                      // a drainer said that it sleeps, and is about to look at what is kept once more
    public const int AttendantWoken = 27;                       // what a ring's code waits for has come to the thread that waits for it, which is about to tell the ring (Attendant)
    public const int AttendantGaveBack = 28;                    // that thread gave it back, for the ring waits for something else, and is about to tell the ring
    public const int DrainerWake = 26;                          // a thread took the right to wake the drainer that sleeps, before it does
    public const int WorkerStarting = 15;                       // a worker of the fallback engine is about to start (failures injected)
    public const int RingStarting = 16;                         // the pool is about to start a ring's thread (failures injected)
    public const int WriterStarting = 20;                       // a first writer has read its file's length, and is about to compare it with the data
    public const int ChunkAllocating = 21;                      // a scan is about to allocate a chunk (failures injected)
    public const int RingLeavingWorkers = 19;                   // a ring that ran its calls itself is about to stop counting as a worker
    public const int SenderLeft = 22;                           // a connection's sender found nothing more to send, and another may take its place (RingOutput)
    public const int ChainHandedOver = 23;                      // a connection's writer is about to give its sender a chain, which may be the one that cuts it (RingOutput)
    public const int RoomFound = 24;                            // a connection's sender found room for what its writer waits with, and is about to end that wait (RingOutput)
    public const int AskedQuietly = 30;                         // something that is in no hurry was asked of a connection, which is about to be posted to its ring without waking it (RingConnection)
    public const int WriterFound = 29;                          // whoever has something to say to a connection's writer found it waiting, and is about to end that wait (RingOutput)
    public const int ConnectionLeaving = 32;                    // a connection is about to leave its ring for another (RingConnection)
    public const int ConnectionSentOn = 33;                     // a connection was posted to a ring that it has left, which is about to send it on (RingConnection)
    public const int AcceptorBinding = 39;                      // one more ring is to accept, and its socket is about to be bound (RingListener; failures injected)
    public const int AcceptorJoining = 34;                      // one more ring is about to be asked to accept (RingListener)
    public const int ReaderFound = 35;                          // a ring took the mark of a reader that waits, and is about to give it what came (RingInput)
    public const int FileCutting = 36;                          // a writer that ends has said that its file is about to be cut, and has not asked its ring for it yet (RingFile)
    public const int SleeperSeen = 37;                          // a ring with something to give has seen one that sleeps, and is about to call it (IdleRings)
    public const int EndAsked = 38;                             // somebody asks for what tells the end of a connection, which has not ended, and is about to leave his name (RingConnection)
    public const int WaitRefused = 40;                          // a second wait was refused, and whoever began it is about to be told (RingAwaiter)
    public const int NobodyToWake = 31;                         // a ring that looked for one that sleeps found none, and is about to say no more that one is on its way (IdleRings)
    public const int WatchTaken = 41;                           // a ring took the watch of the others, and is about to look at them (RingPool.Held)
    public const int RingLookedAt = 42;                         // ... has read how far one of them is, and is about to judge it
    public const int WorkerTaking = 17;                         // a worker of the fallback engine claimed an item and has not taken it yet

    public static readonly bool Enabled = AppContext.TryGetSwitch("Evariops.IO.Rings.RaceWindows", out bool enabled) && enabled;

    /// <summary>Called with the site number of a protocol window (the constants above).</summary>
    public static Action<int>? Hook;

    /// <summary>Called right after a completion is published, before its continuation runs (RingCompletionCore.Signal).</summary>
    public static Action? SignalHook;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void At(int site)
    {
        if (Enabled)
            Hook?.Invoke(site);
    }

    // ---- What the kernel refuses ---------------------------------------------------------------------------------
    // It is out of memory, a card cuts no datagrams, a peer is gone: what a machine at rest never answers

    /// <summary>Whether an operation of a socket, or its cancellation, is refused as it is given to the ring: the kernel takes nothing more.</summary>
    public static Func<StreamOp, bool>? RefusesHook;

    /// <summary>How many of the operations that a ring submits the kernel takes: 0, and it says EAGAIN; fewer than all, and it does not wait either.</summary>
    public static Func<uint, uint>? SubmitHook;

    /// <summary>Whether the cancellation of an operation on a file is refused so.</summary>
    public static Func<RingThread, bool>? RefusesCancelHook;

    /// <summary>Whether the kernel misses an operation of a socket that it is asked to end, as when that one is between two tries.</summary>
    public static Func<StreamOp, bool>? MissesHook;

    /// <summary>What an operation on a file ends with, for what the system said (its status, and its bytes): a part, as when a page of it cannot be read, or an error.</summary>
    public static Func<IoOp, int, int, (int Status, int Bytes)>? FileAnswerHook;

    /// <summary>What a disk asks that offsets, lengths and memory be multiples of, for what the system said.</summary>
    public static Func<uint, uint>? AlignmentHook;

    /// <summary>What an operation of a socket ends with, for what the kernel said (its result, and its flags).</summary>
    public static Func<StreamOp, int, uint, int>? AnswerHook;

    /// <summary>The error of a call that sends to a socket, made by the library itself; 0: the call is made.</summary>
    public static Func<int>? CallHook;

    /// <summary>Whether the kernel refuses the buffers that a ring's sockets, or a port, receive into.</summary>
    public static Func<bool>? BuffersHook;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool Refuses(ulong userData) => Enabled && RefusesHook is { } hook && userData >= UringEngine.StreamBase && hook(UringEngine.OpOf(userData));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static uint Takes(uint submitted) => Enabled && submitted > 0 && SubmitHook is { } hook ? Math.Min(hook(submitted), submitted) : submitted;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool RefusesCancel(RingThread ring) => Enabled && RefusesCancelHook is { } hook && hook(ring);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool Misses(StreamOp op) => Enabled && MissesHook is { } hook && hook(op);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int Answer(StreamOp op, int result, uint flags) => Enabled && AnswerHook is { } hook ? hook(op, result, flags) : result;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static (int Status, int Bytes) Answer(IoOp op, int status, int bytes) => Enabled && FileAnswerHook is { } hook ? hook(op, status, bytes) : (status, bytes);

    public static uint Alignment(uint asked) => Enabled && AlignmentHook is { } hook ? hook(asked) : asked;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int CallError() => Enabled && CallHook is { } hook ? hook() : 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool RefusesBuffers() => Enabled && BuffersHook is { } hook && hook();

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void AtSignal()
    {
        if (Enabled)
            SignalHook?.Invoke();
    }
}
