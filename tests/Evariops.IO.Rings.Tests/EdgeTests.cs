using System.Diagnostics;
using System.IO.Pipes;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// The edges of the engine: closing, cancellation, exhaustion, misuse, thread context. Each test replays a defect
/// found by the audit of the engine (reports, December 2026) and failed before its fix.
/// </summary>
[Collection("Alone")]
public sealed class EdgeTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-edges-" + Guid.NewGuid().ToString("N"));

    public Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        return Task.CompletedTask;
    }

    public Task DisposeAsync()
    {
        Directory.Delete(_dir, recursive: true);
        return Task.CompletedTask;
    }

    private string NewPath() => Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".bin");

    /// <summary>A file of <paramref name="blocks"/> 4 KiB blocks, block b filled with the byte b.</summary>
    private string NewBlockFile(int blocks)
    {
        string path = NewPath();
        byte[] content = new byte[blocks * 4096];
        for (int b = 0; b < blocks; b++)
            content.AsSpan(b * 4096, 4096).Fill((byte)b);
        File.WriteAllBytes(path, content);
        return path;
    }

    // ---- Synchronous waits from outside the rings (the shape of a hang the first consumer met) ------------------------

    // A thread that is no ring's and no pool's (a test framework's, a fixture's) waits synchronously for a method that opens a
    // file, reads and writes through the library, while every worker of the thread pool is blocked. Whatever the mode, the
    // operations complete and the wait returns: nothing the library hands over needs the starved pool alone, nor the waiter.
    [Theory]
    [InlineData(ResumeMode.Ring)]
    [InlineData(ResumeMode.ThreadPool)]
    public async Task A_synchronous_wait_from_outside_the_rings_returns_while_the_thread_pool_is_starved(ResumeMode mode)
    {
        string path = NewBlockFile(64);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Resume = mode });

        async Task<int> OpenReadWriteAsync(int round)
        {
            using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: pool);
            using RingMemory memory = RingMemory.Allocate(4096);
            int read = await file.ReadAsync(round % 64 * 4096L, memory.Memory).ConfigureAwait(false);
            int written = await file.WriteAsync(round % 64 * 4096L, memory.Memory, writeThrough: true).ConfigureAwait(false);
            await file.FlushAsync().ConfigureAwait(false);
            return read + written;
        }

        using var release = new ManualResetEventSlim(false);
        int blockers = Environment.ProcessorCount * 2;
        Task[] blocked = Enumerable.Range(0, blockers).Select(_ => Task.Run(() => release.Wait())).ToArray(); // the pool's workers, held
        try
        {
            await Task.Delay(100); // the blockers hold the workers the pool had
            Exception? failure = null;
            int done = 0;
            var waiter = new Thread(() =>
            {
                try
                {
                    for (int round = 0; round < 8; round++)
                    {
                        Task<int> work = OpenReadWriteAsync(round);
                        if (!work.Wait(TimeSpan.FromSeconds(10)))
                            throw new TimeoutException($"round {round}: the synchronous wait did not return in 10 s");
                        Assert.Equal(8192, work.Result);
                        done++;
                    }
                }
                catch (Exception e)
                {
                    failure = e;
                }
            }) { IsBackground = true, Name = "a fixture's thread" };
            waiter.Start();
            Assert.True(waiter.Join(TimeSpan.FromSeconds(60)), $"the waiter is still blocked after {done} rounds"); // not through the starved pool
            Assert.Null(failure);
            Assert.Equal(8, done);
        }
        finally
        {
            release.Set();
            await Task.WhenAll(blocked);
        }
    }

    // ---- R1: a file closed with an operation not handed to the kernel yet ------------------------------

    // Linux: a file used enough is registered in the table of files of each ring that uses it, its operations name their
    // place (IOSQE_FIXED_FILE), and each ring empties the place once the file is closed. Elsewhere nothing is registered.
    [Fact]
    public async Task A_file_used_enough_is_registered_with_its_rings_and_forgotten_when_it_closes()
    {
        string path = NewBlockFile(16);
        // at any pace (a slow runner does not reach 256 operations in 10 ms): the registration is what this test checks
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, AdaptiveRings = false, Depth = 16, Buffers = 16, BufferSize = 4096, OwnHandlesRate = 0 });
        RingFile file = RingFile.Open(path, pool: pool);
        int wrong = 0;
        await Task.WhenAll(Enumerable.Range(0, 4).Select(f => Task.Run(async () =>
        {
            for (int i = 0; i < 400; i++) // beyond the 256 operations after which the rings use their own handles
            {
                int block = (f * 5 + i) % 16;
                using IoLease lease = await file.ReadAsync(block * 4096L, 4096);
                if (lease.Span[0] != (byte)block)
                    Interlocked.Increment(ref wrong);
            }
        })));

        Assert.Equal(0, wrong);
        bool registers = OperatingSystem.IsLinux() && !pool.Backend.StartsWith("threads", StringComparison.Ordinal);
        if (registers)
            Assert.True(file.RegisteredRings > 0, "no ring registered the file");
        else
            Assert.Equal(0, file.RegisteredRings);

        file.Dispose();
        for (int wait = 0; wait < 100 && pool.Rings.Sum(r => r.RegisteredFiles) != 0; wait++)
            await Task.Delay(10);
        Assert.Equal(0, pool.Rings.Sum(r => r.RegisteredFiles));
    }

    // The file counts its operations per ring (RingFile.TryAddUse): disposed while flows on every ring and on code rings
    // issue reads, each read either completes with the right data or is refused, and the handles close once the last
    // read in flight completes, never before (a read that reached the kernel with a closed handle fails, or reads
    // another file opened meanwhile).
    [Fact]
    public async Task A_file_disposed_while_every_ring_reads_it_closes_its_handles_once_the_last_read_completes()
    {
        string path = NewBlockFile(16);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4, AdaptiveRings = false, Depth = 16, Buffers = 16, BufferSize = 4096 });
        for (int round = 0; round < 8; round++)
        {
            RingFile file = RingFile.Open(path, pool: pool);
            int wrong = 0, refused = 0, completed = 0;
            using var stop = new CancellationTokenSource();

            async Task Flow(int f)
            {
                for (int i = 0; ; i++)
                {
                    int block = (f + i) % 16;
                    try
                    {
                        using IoLease lease = await file.ReadAsync(block * 4096L, 4096);
                        if (lease.Span[0] != (byte)block)
                            Interlocked.Increment(ref wrong);
                        Interlocked.Increment(ref completed);
                    }
                    catch (ObjectDisposedException)
                    {
                        Interlocked.Increment(ref refused);
                        return;
                    }
                }
            }

            Task[] flows = [.. Enumerable.Range(0, 8).Select(f => Task.Run(() => Flow(f))), .. Enumerable.Range(8, 4).Select(f => pool.Run(() => new ValueTask(Flow(f))))];
            await Task.Delay(5 + round % 7);
            file.Dispose();
            await Task.WhenAll(flows).WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(0, wrong);
            Assert.Equal(flows.Length, refused);
            Assert.True(completed > 0, $"round {round}: no read completed before the file was disposed");
            for (int wait = 0; wait < 100 && !file.HandlesClosed; wait++)
                await Task.Delay(10);
            Assert.True(file.HandlesClosed, $"round {round}: the handles stayed open after the last read");
        }
    }

    // The operation carried the handle's value. Closed before the ring submitted it, the value went to the next file
    // opened, and the write landed there, reported as a success.
    [Fact]
    public async Task A_file_closed_before_its_write_reaches_the_kernel_does_not_write_into_another_file()
    {
        string target = NewBlockFile(4);
        string[] others = Enumerable.Range(0, 6).Select(_ => NewBlockFile(4)).ToArray();
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        using RingMemory data = RingMemory.Allocate(4096);
        data.GetSpan().Fill(0xAA);

#pragma warning disable EVA1003 // opened there on purpose: nothing is submitted in between
        int written = await pool.Run(async () =>
        {
            RingFile file = RingFile.Open(target, FileMode.Open, FileAccess.ReadWrite, pool: pool);
            ValueTask<int> write = file.WriteAsync(4096, data.Memory); // built into the ring, submitted at the end of the turn
            file.Dispose();                                            // the caller's bug: closed before the write completed
            RingFile[] opened = others.Select(p => RingFile.Open(p, FileMode.Open, FileAccess.ReadWrite, pool: pool)).ToArray();
            try
            {
                return await write;
            }
            finally
            {
                foreach (RingFile other in opened)
                    other.Dispose();
            }
        });
#pragma warning restore EVA1003

        Assert.Equal(4096, written);
        Assert.Equal(0xAA, File.ReadAllBytes(target)[4096]); // the write reached its file
        foreach (string other in others)
            Assert.Equal(1, File.ReadAllBytes(other)[4096]);  // and no other one
    }

    // The writer extended its file through the descriptor alone. Closed meanwhile, its number was another file's: that one
    // grew by 64 MiB.
    [UnixFact]
    public async Task A_writer_whose_file_was_closed_extends_no_other_file()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        RingFile file = RingFile.Open(NewBlockFile(16), FileMode.Open, FileAccess.ReadWrite, pool: pool);
        RingWriter writer = file.CreateWriter(16 * 4096); // at the end of the file: its first write extends it
        await writer.WriteAsync(new byte[4096]);
        nint descriptor = file.Handle.DangerousGetHandle();
        file.Dispose();
        Assert.True(await Eventually.Until(() => file.HandlesClosed));
        var others = new List<FileStream>();
        try
        {
            FileStream? same = null;
            for (int i = 0; i < 64 && same is null; i++)
            {
                others.Add(new FileStream(NewBlockFile(1), FileMode.Open, FileAccess.ReadWrite));
                same = others[^1].SafeFileHandle.DangerousGetHandle() == descriptor ? others[^1] : null;
            }

            Assert.True(same is not null, $"no file was given the descriptor {descriptor}");
            await Assert.ThrowsAnyAsync<Exception>(async () => await writer.DisposeAsync());
            Assert.Equal(4096, RandomAccess.GetLength(same.SafeFileHandle));
        }
        finally
        {
            others.ForEach(o => o.Dispose());
        }
    }

    [Fact]
    public async Task An_operation_on_a_disposed_file_is_refused()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        RingFile file = RingFile.Open(NewBlockFile(4), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        Assert.Equal(4096, await file.ReadAsync(0, memory.Memory));
        file.Dispose();
        Assert.Throws<ObjectDisposedException>(() => { _ = file.ReadAsync(0, memory.Memory); });
        Assert.Throws<ObjectDisposedException>(() => { _ = file.ReadAsync(0, 4096); });
        file.Dispose(); // twice: nothing
    }

    // Refused, an operation went back to its pool with what it had pinned: the caller's array stayed pinned for the life of
    // the process, and the next scatter read that took the operation failed, on a file that had nothing wrong.
    [Fact]
    public async Task A_refused_operation_gives_back_what_it_pinned()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        RingFile closed = RingFile.Open(NewBlockFile(16), FileMode.Open, FileAccess.Read, pool: pool);
        RingFile closedToo = RingFile.Open(NewBlockFile(16), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        using RingFile open = RingFile.Open(NewBlockFile(16), FileMode.Open, FileAccess.Read, pool: pool);
        closed.Dispose();
        closedToo.Dispose();

        using RingMemory memory = RingMemory.Allocate(16 * 4096);
        Memory<byte>[] pages = Enumerable.Range(0, 16).Select(i => memory.Memory.Slice(i * 4096, 4096)).ToArray();
        Assert.Throws<ObjectDisposedException>(() => { _ = closed.ReadScatterAsync(0, pages); });
        Assert.Equal(16 * 4096, await open.ReadScatterAsync(0, pages)); // the same operation, taken again
        Assert.Equal(15, memory.Memory.Span[^1]);

        List<WeakReference> arrays = Refused(closedToo);
        Assert.True(await Eventually.Until(() =>
        {
            GC.Collect();
            return arrays.TrueForAll(a => !a.IsAlive);
        }, TimeSpan.FromSeconds(5)), $"{arrays.Count(a => a.IsAlive)} arrays of refused reads are still pinned");

        [MethodImpl(MethodImplOptions.NoInlining)]
        static List<WeakReference> Refused(RingFile file) => Enumerable.Range(0, 50).Select(i =>
        {
            byte[] array = new byte[4096];
            Assert.Throws<ObjectDisposedException>(() => { _ = file.ReadAsync(0, array); });
            return new WeakReference(array);
        }).ToList();
    }

    // ---- R2: a lease disposed twice ----------------------------------------------------------------------

    // An IoLease is a struct: a copy disposed after the original freed the buffer, once the ring had lent it to another
    // read, gave that buffer back while the other lease still used it. Two readers then shared one buffer, silently.
    [Fact]
    public async Task A_lease_disposed_twice_throws_and_leaves_the_buffer_to_its_new_reader()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(8), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        await pool.Run(async () =>
        {
            IoLease a = await file.ReadAsync(1 * 4096L, 4096);
            IoLease copy = a;
            a.Dispose();
            IoLease b = await file.ReadAsync(2 * 4096L, 4096); // the buffer a gave back
            Assert.Throws<InvalidOperationException>(() => copy.Dispose());
            using IoLease c = await file.ReadAsync(3 * 4096L, 4096);
            Assert.Equal(2, b.Span[0]); // still block 2: c did not get b's buffer
            Assert.Equal(3, c.Span[0]);
            b.Dispose();
            return true;
        });
    }

    // From another thread the second Dispose was accepted, and the ring found the buffer freed twice at its next turn:
    // the exception left on the ring thread and ended the process.
    [Fact]
    public async Task A_lease_disposed_twice_off_the_ring_throws_on_the_caller()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(8), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        IoLease lease = await file.ReadAsync(0, 4096);
        lease.Dispose();
        await file.ReadAsync(4096, memory.Memory); // a turn of the ring: the buffer is back in its free list
        Assert.Throws<InvalidOperationException>(() => lease.Dispose());
        for (int i = 0; i < 4; i++)
        {
            using IoLease next = await file.ReadAsync(i * 4096L, 4096); // the ring is alive and lends its buffers
            Assert.Equal(i, next.Span[0]);
        }
    }

    [Fact]
    public async Task A_disposed_lease_refuses_its_bytes()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(8), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        IoLease lease = await file.ReadAsync(4096, 4096);
        Assert.Equal(1, lease.Span[0]);
        IoLease copy = lease;
        lease.Dispose();
        Assert.Throws<ObjectDisposedException>(() => copy.Span.Length);
        Assert.Throws<ObjectDisposedException>(() => copy.Memory.Length);
    }

    // ---- R4: a read waiting for a buffer held back every operation issued after it -------------------------

    // Three flows "lease = read; write the lease's bytes elsewhere; dispose" on a ring of two buffers: the third read
    // waited for a buffer, and the two writes that would have given the buffers back waited behind it, for ever.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Reads_waiting_for_a_buffer_do_not_hold_back_the_writes_that_free_one(bool onRing)
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        string path = NewBlockFile(128);
        RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, buffered: true, pool: pool);

        async Task Flow(int i)
        {
            using IoLease lease = await file.ReadAsync(i * 4096L, 4096);
            await file.WriteAsync((64 + i) * 4096L, lease.Memory);
        }

        Task all = onRing
            ? pool.Run(async () => await Task.WhenAll(Enumerable.Range(0, 3).Select(Flow)))
            : Task.WhenAll(Enumerable.Range(0, 3).Select(i => Task.Run(() => Flow(i))));
        bool completed = await Task.WhenAny(all, Task.Delay(10_000)) == all;
        Assert.True(completed, "the flows are stuck: " + pool.DebugState); // the pool is left undisposed then: its ring cannot stop
        await all;
        file.Dispose();
        await pool.DisposeAsync();
        byte[] content = File.ReadAllBytes(path);
        for (int i = 0; i < 3; i++)
            Assert.Equal(i, content[(64 + i) * 4096]);
    }

    // ---- R6: more operations cancelled at once than the ring keeps cancellations in flight ----------------

    // Beyond 8 cancellations in flight, the ring posted the cancellation again to itself, a new object each time: its
    // inbox was never empty, so its turns never reached the point where they submit fewer than Depth / 2 built
    // operations, and the 8 cancellations it had built were never submitted. 20 reads on a device that does not
    // answer, one token cancelled: none ended, a whole processor spent and 3 GiB/s allocated.
    [Fact]
    public async Task Twenty_reads_in_flight_on_a_hung_device_end_when_their_token_is_cancelled()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1 }); // the default depth
        if (!HungDevice.Works(pool))
        {
            await pool.DisposeAsync();
            return;
        }

        HungDevice device = await HungDevice.OpenAsync(pool, _dir);
        using RingMemory memory = RingMemory.Allocate(20 * 4096);
        using var cts = new CancellationTokenSource();
        Task<int>[] reads = Enumerable.Range(0, 20).Select(i => device.File.ReadAsync(0, memory.Memory.Slice(i * 4096, 4096), cts.Token).AsTask()).ToArray();
        await Task.Delay(200);
        Assert.All(reads, r => Assert.False(r.IsCompleted));

        cts.Cancel();
        Task ended = Task.WhenAll(reads.Select(r => r.ContinueWith(_ => { }, TaskScheduler.Default)));
        bool completed = await Task.WhenAny(ended, Task.Delay(5_000)) == ended;
        if (!completed)
            device.Feed(20 * 4096); // let them end, so that the pool can be disposed
        await ended;
        Assert.True(completed, "the reads did not end after their token was cancelled");
        Assert.All(reads, r => Assert.True(r.IsCanceled));
        device.Dispose();
        await pool.DisposeAsync();
    }

    // The kernel took nothing more as the cancellations were given to it (it was out of memory): nobody asked again, and the stop of the pool waited for the device
    [Theory]
    [InlineData(false, 20)]
    [InlineData(true, 20)]
    [InlineData(false, 1)] // no other cancellation completes, by which the ring would ask again
    [InlineData(true, 1)]
    public async Task Cancellations_that_the_kernel_refuses_are_asked_for_again(bool byThePool, int count)
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        if (!HungDevice.Works(pool))
        {
            await pool.DisposeAsync();
            return;
        }

        HungDevice device = await HungDevice.OpenAsync(pool, _dir);
        using RingMemory memory = RingMemory.Allocate(20 * 4096);
        using var cts = new CancellationTokenSource();
        Task<int>[] reads = [.. Enumerable.Range(0, count).Select(i => device.File.ReadAsync(0, memory.Memory.Slice(i * 4096, 4096), cts.Token).AsTask())];
        await Task.Delay(100);
        int refused = 0;
        RaceWindow.RefusesCancelHook = ring => ring.Pool == pool && Volatile.Read(ref refused) < 3 && Interlocked.Increment(ref refused) > 0;
        Task ended = Task.WhenAll(reads.Select(r => r.ContinueWith(_ => { }, TaskScheduler.Default)));
        try
        {
            Task stopped = byThePool ? pool.DisposeAsync().AsTask() : Task.CompletedTask;
            if (!byThePool)
                await cts.CancelAsync();
            bool completed = await Task.WhenAny(ended, Task.Delay(10_000)) == ended;
            if (!completed)
                device.Feed(20 * 4096); // let them end, so that the pool can be disposed
            await ended;
            Assert.True(completed, $"The reads did not end: {pool.DebugState}");
            Assert.Equal(3, refused);
            await stopped;
        }
        finally
        {
            RaceWindow.RefusesCancelHook = null;
        }

        device.Dispose();
        await pool.DisposeAsync();
    }

    // ---- Cancelling one operation aborted another one on the same file, issued by another ring -----------
    // The rings of a pool share a file's handle until the file earns their own, and each ring numbers its operations from
    // 0. Windows finds the operation to cancel by file and user data, whatever ring issued it: ring A cancelling its
    // operation 3 aborted ring B's operation 3 on the same file (found by the endurance trial). Each ring's user data is
    // now its own.
    [Fact]
    public async Task Cancelling_reads_never_aborts_a_read_nobody_cancelled()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4, Depth = 4, Buffers = 0, OwnHandlesRate = int.MaxValue });
        using RingFile file = RingFile.Open(NewBlockFile(256), pool: pool); // one handle for every ring, for the whole test
        int aborted = 0, cancelled = 0;
        var stop = Task.Delay(2000);
        Task Plain(int seed) => Task.Run(async () =>
        {
            using var memory = RingMemory.Allocate(4096);
            var random = new Random(seed);
            while (!stop.IsCompleted)
            {
                try
                {
                    await file.ReadAsync(random.Next(256) * 4096L, memory.Memory);
                }
                catch (IoRingException)
                {
                    Interlocked.Increment(ref aborted);
                }
            }
        });
        Task Cancelling(int seed) => Task.Run(async () =>
        {
            using var memory = RingMemory.Allocate(4096);
            var random = new Random(seed);
            while (!stop.IsCompleted)
            {
                using var cts = new CancellationTokenSource();
                ValueTask<int> read = file.ReadAsync(random.Next(256) * 4096L, memory.Memory, cts.Token);
                cts.Cancel();
                try
                {
                    await read;
                }
                catch (OperationCanceledException)
                {
                    Interlocked.Increment(ref cancelled);
                }
            }
        });

        await Task.WhenAll(Enumerable.Range(0, 16).Select(i => i % 2 == 0 ? Plain(i) : Cancelling(i)));
        Assert.True(cancelled > 0, "no read was cancelled: the test proves nothing");
        Assert.Equal(0, aborted);
    }

    // ---- R7: an operation waiting in its ring did not hear its token ------------------------------------

    // A token is watched once its operation starts. While it waits for a buffer (or a slot), only the next turn of the
    // ring looks at the token, and on Windows a ring sleeps until something happens: the cancellation waited for the
    // next event, for ever if none came.
    [Fact]
    public async Task An_operation_waiting_for_a_buffer_ends_when_its_token_is_cancelled()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 1, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(8), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        IoLease held = await file.ReadAsync(0, 4096); // the ring's only buffer
        using var cts = new CancellationTokenSource();
        Task<IoLease> waiting = file.ReadAsync(4096, 4096, cts.Token).AsTask();
        await Task.Delay(100);
        Assert.False(waiting.IsCompleted);

        cts.Cancel();
        bool ended = await Task.WhenAny(waiting, Task.Delay(500)) == waiting;
        held.Dispose();
        Assert.True(ended, "the read did not end within 500 ms of its token being cancelled");
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
    }

    // ---- R5: an operation issued on a disposed pool ------------------------------------------------------

    // Nothing looked at whether the pool was disposed: the operation was posted to the inbox of a thread that had
    // ended, and its task never completed, with no exception.
    // Each cancellation went over every operation that waited in the ring: 32,000 reads that timed out one by one, as they
    // do when a device falls behind, held their ring for 4 seconds. A cancellation takes its own operations out now,
    // wherever they are in the queue; the others keep their order.
    [Theory]
    [InlineData(true)]  // a token each
    [InlineData(false)] // a token for 32 of them
    public async Task Cancelled_operations_leave_the_queue_and_the_others_keep_their_order(bool one)
    {
        const int Reads = 6000;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 1, BufferSize = 4096 }); // one buffer: one read at a time
        using RingFile file = RingFile.Open(NewBlockFile(16), FileMode.Open, FileAccess.Read, pool: pool);
        int perToken = one ? 1 : 32;
        var sources = Enumerable.Range(0, (Reads + perToken - 1) / perToken).Select(_ => new CancellationTokenSource()).ToArray();
        var random = new Random(7);
        bool[] cancelled = sources.Select(_ => random.Next(3) != 0).ToArray();
        var served = new List<int>();
        int refused = 0;
        RingThread? ring = null;
        var release = new TaskCompletionSource();

        Task reads = pool.Run(async () =>
        {
            IoLease held = await file.ReadAsync(0, 4096); // the buffer: the reads below wait
            Task all = Task.WhenAll(Enumerable.Range(0, Reads).Select(async i =>
            {
                try
                {
                    using IoLease lease = await file.ReadAsync(i % 16 * 4096L, 4096, sources[i / perToken].Token);
                    Assert.Equal(i % 16, lease.Span[0]);
                    served.Add(i);
                }
                catch (OperationCanceledException)
                {
                    refused++;
                }
            }));
            Volatile.Write(ref ring, RingThread.Current);
            await release.Task;
            held.Dispose();
            await all;
        });
        Assert.True(await Eventually.Until(() => Volatile.Read(ref ring) is { Waiting: Reads }), $"{ring?.Waiting} reads wait");
        foreach (int i in Enumerable.Range(0, sources.Length).Where(i => cancelled[i]).OrderBy(_ => random.Next()))
            sources[i].Cancel();
        int expected = Enumerable.Range(0, Reads).Count(i => cancelled[i / perToken]);
        Assert.True(await Eventually.Until(() => Volatile.Read(ref refused) == expected), $"{refused} cancelled of {expected}");
        Assert.Empty(served);
        Assert.Equal(Reads - expected, ring!.Waiting);

        release.SetResult();
        await reads.WaitAsync(Eventually.Guard);
        Assert.Equal(expected, refused);
        Assert.Equal(Enumerable.Range(0, Reads).Where(i => !cancelled[i / perToken]), served);
    }

    [Fact]
    public async Task Operations_issued_on_a_disposed_pool_are_refused()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 8, Buffers = 2, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(8), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        Assert.Equal(4096, await file.ReadAsync(0, memory.Memory));
        await pool.DisposeAsync();

        Assert.Throws<ObjectDisposedException>(() => { _ = file.ReadAsync(0, memory.Memory); });
        Assert.Throws<ObjectDisposedException>(() => { _ = file.ReadAsync(0, 4096); });
        Assert.Throws<ObjectDisposedException>(() => { _ = pool.Run(() => new ValueTask<int>(1)); });
    }

    // ---- A ring that always has something else to run -----------------------------------------------------

    // Operations are submitted when the ring has nothing left to run. A flow that yields in a loop always leaves it
    // something: no read of its ring reached the device before the flow ended.
    [Fact]
    public async Task A_flow_that_yields_in_a_loop_does_not_hold_the_reads_of_its_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(16), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        bool stop = false;
        Task busy = pool.Run(async () =>
        {
            while (!Volatile.Read(ref stop))
                await Task.Yield();
        });
        Task<int> read = pool.Run(async () => await file.ReadAsync(3 * 4096, memory.Memory));
        try
        {
            Assert.Equal(4096, await read.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(3, memory.Memory.Span[0]);
        }
        finally
        {
            Volatile.Write(ref stop, true);
            await busy;
        }
    }

    // A chain of direct calls never goes back to the loop of its ring, which runs the alarms: set for 20 ms, one rang when
    // the chain ended.
    [Fact]
    public async Task An_alarm_rings_at_its_time_beside_a_chain_of_direct_calls()
    {
        // A direct call however long the machine takes for it: a runner under load ended the chain by itself
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096, DirectSlowMicroseconds = 1_000_000 });
        using RingFile file = RingFile.Open(NewBlockFile(1), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        bool rang = false;
        bool inTime = await pool.Run(async () =>
        {
            long start = Stopwatch.GetTimestamp();
            Assert.NotNull(RingAlarm.TrySet(TimeSpan.FromMilliseconds(20), _ => rang = true));
            while (!rang && Stopwatch.GetElapsedTime(start) < TimeSpan.FromSeconds(3))
                await file.ReadAsync(0, memory.Memory);
            return rang;
        });
        Assert.True(inTime, "the alarm waited for the end of the chain");
    }

    // Code that lives on a ring and reads in a loop kept a stopped pool alive: its reads were served for ever, and the
    // disposal gave up after 5 seconds with a TimeoutException.
    [Fact]
    public async Task Disposing_a_pool_ends_the_code_that_reads_in_a_loop_on_its_ring()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(1), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        bool stop = false;
        Task loop = pool.Run(async () =>
        {
            while (!Volatile.Read(ref stop))
                await file.ReadAsync(0, memory.Memory);
        });
        await Task.Delay(100); // the loop runs
        try
        {
            await pool.DisposeAsync().AsTask().WaitAsync(Eventually.Guard);
            await Assert.ThrowsAsync<ObjectDisposedException>(() => loop.WaitAsync(Eventually.Guard));
        }
        finally
        {
            Volatile.Write(ref stop, true);
        }
    }

    // ---- R8: disposing a pool whose device does not answer ---------------------------------------------

    // DisposeAsync waited for every operation in flight, and nothing cancelled them: one read on a device that does not
    // answer held it for ever. It now waits a second, then cancels what is in flight and fails what waits.
    // The second one returned at once: its caller deleted the files of a pool that still wrote them
    [Fact]
    public async Task Whoever_disposes_a_pool_waits_for_its_end()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using var until = new ManualResetEventSlim();
        var holds = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task code = pool.Run(() =>
        {
            holds.SetResult();
#pragma warning disable EVA1003 // what it is about: the ring is held
            until.Wait();
#pragma warning restore EVA1003
            return ValueTask.CompletedTask;
        });
        await holds.Task.WaitAsync(Eventually.Guard);
        Task first = pool.DisposeAsync().AsTask(), second = pool.DisposeAsync().AsTask();
        await Task.Delay(50);
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);
        until.Set();
        await Task.WhenAll(first, second, code).WaitAsync(Eventually.Guard);
        await pool.DisposeAsync(); // and later, at once
    }

    // Until its end it was given to whoever asked: a file opened then was bound to a pool that refused it, for good
    [Fact]
    public async Task The_shared_pool_that_stops_is_given_to_nobody()
    {
        RingPool stopping = RingPool.Shared;
        using var until = new ManualResetEventSlim();
        var holds = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task code = stopping.Run(() =>
        {
            holds.SetResult();
#pragma warning disable EVA1003 // what it is about: the ring is held
            until.Wait();
#pragma warning restore EVA1003
            return ValueTask.CompletedTask;
        });
        await holds.Task.WaitAsync(Eventually.Guard);
        Task stopped = stopping.DisposeAsync().AsTask();
        RingPool next = RingPool.Shared;
        until.Set();
        await Task.WhenAll(stopped, code).WaitAsync(Eventually.Guard);
        Assert.NotSame(stopping, next);
        Assert.Same(next, RingPool.Shared);
        Assert.Equal(1, await next.Run(() => ValueTask.FromResult(1)));
    }

    // A file opened on the shared pool asked for it at each use. Once RingPool.Shared was disposed, that was another pool,
    // and the file used there the places it had in the tables of the first one's rings: it read the bytes of the file that
    // held them (1,696 reads of 2,560), or ended the process when it closed.
    [Fact]
    public async Task A_file_opened_on_the_shared_pool_does_not_move_to_the_next_one()
    {
        using RingMemory memory = RingMemory.Allocate(4096);
        using RingFile before = RingFile.Open(NewBlockFile(4), FileMode.Open, FileAccess.Read);
        Assert.Equal(4096, await before.ReadAsync(4096, memory.Memory));
        await RingPool.Shared.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await before.ReadAsync(4096, memory.Memory));

        using RingFile after = RingFile.Open(NewBlockFile(4), FileMode.Open, FileAccess.Read); // a new shared pool
        Assert.Equal(4096, await after.ReadAsync(2 * 4096, memory.Memory));
        Assert.Equal(2, memory.Memory.Span[0]);
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await before.ReadAsync(4096, memory.Memory));
    }

    [Fact]
    public async Task Disposing_a_pool_ends_a_read_on_a_hung_device()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        if (!HungDevice.Works(pool))
        {
            await pool.DisposeAsync();
            return;
        }

        HungDevice device = await HungDevice.OpenAsync(pool, _dir);
        using RingMemory memory = RingMemory.Allocate(4096);
        Task<int> read = device.File.ReadAsync(0, memory.Memory).AsTask();
        await Task.Delay(100);
        Assert.False(read.IsCompleted);

        Task disposed = pool.DisposeAsync().AsTask();
        bool done = await Task.WhenAny(disposed, Task.Delay(5_000)) == disposed;
        if (!done)
            device.Break(); // let the read end, so that the test host does not keep a ring for ever
        await disposed;
        Assert.True(done, "DisposeAsync waited for a read that never completes");
        await Assert.ThrowsAsync<ObjectDisposedException>(() => read);
        device.Dispose();
    }

    [Fact]
    public async Task Disposing_a_pool_fails_the_operations_waiting_for_a_buffer()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 1, BufferSize = 4096 });
        RingFile file = RingFile.Open(NewBlockFile(8), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        IoLease held = await file.ReadAsync(0, 4096); // never given back before the pool is disposed
        Task<IoLease> waiting = file.ReadAsync(4096, 4096).AsTask();
        await Task.Delay(100);

        Task disposed = pool.DisposeAsync().AsTask();
        bool done = await Task.WhenAny(disposed, Task.Delay(5_000)) == disposed;
        if (!done)
            held.Dispose(); // the buffer comes back: the read starts and the pool can stop
        await disposed;
        Assert.True(done, "DisposeAsync waited for a read that waits for a buffer nobody gives back");
        await Assert.ThrowsAsync<ObjectDisposedException>(() => waiting);
        if (done)
            held.Dispose();
        file.Dispose();
    }

    // ---- R9: ring threads kept the execution context of the code that created the pool ---------------------

    // Thread.Start captures its caller's ExecutionContext: the 32 ring threads lived in the context of whoever created the
    // pool (for RingPool.Shared, the first request that touched a file). pool.Run saw that request's AsyncLocals, its
    // Activity, its culture, instead of its own caller's, and kept them alive as long as the pool.
    [Fact]
    public async Task Code_run_on_a_ring_sees_the_context_of_its_caller_not_of_the_pool_creator()
    {
        var ambient = new AsyncLocal<string?>();
        RingPool pool = await Task.Run(() =>
        {
            ambient.Value = "the creator of the pool";
            return new RingPool(new RingPoolOptions { Rings = 2, Depth = 8, Buffers = 2, BufferSize = 4096 });
        });
        try
        {
            string? seen = await Task.Run(async () =>
            {
                ambient.Value = "the caller";
                return await pool.Run(() => new ValueTask<string?>(ambient.Value));
            });
            Assert.Equal("the caller", seen); // pool.Run flows its caller's context, as Task.Run does

            string? none = await Task.Run(async () => await pool.Run(() => new ValueTask<string?>(ambient.Value)));
            Assert.Null(none);
        }
        finally
        {
            await pool.DisposeAsync();
        }
    }

    // ---- R10: code of the callers ran on smaller stacks than the thread pool's -------------------------

    // Ring threads had 1 MiB of stack and drainers 256 KiB, against 1.5 MiB for a worker of the thread pool, and both
    // run the callers' continuations: a recursion that passes on the pool overflowed there, or met
    // InsufficientExecutionStackException, only when a ring or a drainer happened to run it.
    [Fact]
    public async Task Continuations_on_rings_and_drainers_get_the_stack_of_a_thread_pool_worker()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        int onThePool = await Task.Run(StackDepth);
        int onTheRing = await pool.Run(() => new ValueTask<int>(StackDepth()));
        Assert.True(onTheRing >= onThePool * 9 / 10, $"a ring thread: {onTheRing} frames, a thread-pool worker: {onThePool}");

        // With the pool starved, the drainer stays (a pool that starts its probe at once lets it leave within
        // microseconds, and the probe then went to the pool as well: whoever came last named the thread)
        var probe = new StackProbe();
        using (new StarvedThreadPool())
        {
            PoolContinuations.Capture(another: false);   // a drainer, as when the thread pool is starved
            PoolContinuations.Queue(probe);              // kept for it while it runs
            Assert.True(probe.Ran.Wait(TimeSpan.FromSeconds(10)), "never run");
        }

        Assert.Equal("Evariops.IO continuations", probe.Thread);
        Assert.True(probe.Depth >= onThePool * 9 / 10, $"a drainer: {probe.Depth} frames, a thread-pool worker: {onThePool}");
    }

    /// <summary>How deep a small recursion goes on this thread before RuntimeHelpers.TryEnsureSufficientExecutionStack refuses.</summary>
    private static int StackDepth() => Recurse(0);

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static int Recurse(int depth)
    {
        Span<long> frame = stackalloc long[8];
        frame[depth & 7] = depth;
        if (!System.Runtime.CompilerServices.RuntimeHelpers.TryEnsureSufficientExecutionStack())
            return depth;
        return Recurse(depth + 1) + (int)(frame[0] & 0);
    }

    /// <summary>Runs once, for whoever takes it first, as the library's carriers do.</summary>
    private sealed class StackProbe : IPoolCarrier
    {
        private IPoolCarrier? _next;
        private int _taken;
        public readonly ManualResetEventSlim Ran = new();
        public string? Thread;
        public int Depth;

        public ref IPoolCarrier? NextCaptive => ref _next;

        public void Execute()
        {
            if (Interlocked.Exchange(ref _taken, 1) != 0)
                return;
            Thread = System.Threading.Thread.CurrentThread.Name;
            Depth = StackDepth();
            Ran.Set();
        }
    }

    // ---- R11: an awaiter that flows its execution context escaped the resumption policy -----------------

    // With an ExecutionContext to restore (OnCompleted instead of UnsafeOnCompleted), the signal went straight to the
    // dispatch, which ran the continuation where it was: on the ring, even in the mode "always on the thread pool", and
    // in the adaptive mode without the budget or the overrun count seeing it.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_continuation_that_flows_its_context_follows_the_resumption_policy(bool alwaysOnThePool)
    {
        ExternalContinuations mode = alwaysOnThePool ? ExternalContinuations.ThreadPool : ExternalContinuations.Adaptive;
        var pool = new RingPool(new RingPoolOptions { Rings = 1 }.With(mode));
        if (!HungDevice.Works(pool))
        {
            await pool.DisposeAsync();
            return;
        }

        HungDevice device = await HungDevice.OpenAsync(pool, _dir);
        using RingMemory memory = RingMemory.Allocate(4096);
        var ran = new TaskCompletionSource<(bool OnRing, string Thread)>(TaskCreationOptions.RunContinuationsAsynchronously);
        ValueTaskAwaiter<int> awaiter = device.File.ReadAsync(0, memory.Memory).GetAwaiter();
        await Task.Run(() => awaiter.OnCompleted(() => // flows the ExecutionContext, unlike await; no SynchronizationContext to go back to
        {
            bool onRing = RingThread.Current is not null;
            string thread = Thread.CurrentThread.IsThreadPoolThread ? "thread pool" : Thread.CurrentThread.Name ?? "?";
#pragma warning disable EVA1001 // the continuation: the read has completed
            awaiter.GetResult();
#pragma warning restore EVA1001
            ran.SetResult((onRing, thread));
        }));
        await Task.Delay(100);
        long inlinedBefore = pool.GetStatistics().InlineContinuations;
        device.Feed(4096);
        (bool onRing, string where) = await ran.Task.WaitAsync(TimeSpan.FromSeconds(10));

        if (mode == ExternalContinuations.ThreadPool)
        {
            // The thread pool, or a drainer if one is running (the pool seemed starved): never the ring
            Assert.False(onRing, "the mode 'always on the thread pool' ran a continuation on the ring");
            Assert.Contains(where, new[] { "thread pool", "Evariops.IO continuations" });
        }
        else if (onRing)
        {
            Assert.Equal(inlinedBefore + 1, pool.GetStatistics().InlineContinuations); // run inline, and counted as such
        }

        device.Dispose();
        await pool.DisposeAsync();
    }

    // ---- R12: operations were never collected -------------------------------------------------------------

    // Every operation was registered with its ring for good (the index that links it in the ring's lock-free stack):
    // a burst of 20,000 concurrent reads left 20,000 operations for the life of the pool, and a ValueTask dropped
    // without being awaited kept its operation (and its file) for ever. A ring now registers a working set; the
    // operations beyond it are ordinary objects, collected once dropped.
    [Fact]
    public async Task A_burst_of_operations_does_not_stay_registered_with_its_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 16, Buffers = 2, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(16), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        RingThread ring = pool.Rings[0];

        Task<int>[] burst = Enumerable.Range(0, 20_000).Select(i => file.ReadAsync((i & 15) * 4096L, memory.Memory).AsTask()).ToArray();
        await Task.WhenAll(burst);
        long before = pool.GetStatistics().Operations;
        for (int i = 0; i < 20_000; i++)
            _ = file.ReadAsync((i & 15) * 4096L, memory.Memory); // dropped: the caller's bug
        for (int wait = 0; wait < 500 && pool.GetStatistics().Operations - before < 20_000; wait++)
            await Task.Delay(10);

        Assert.InRange(ring.OpRegistry.Count, 1, RingThread.RegisteredOps(16) + 64); // a working set, not the bursts
        Assert.InRange(ring.WaitCapacity, 1, 2048);                                   // its queues back to their first size
    }

    // ---- R16: a file opened for writing got a handle per ring at once -----------------------------------

    // A file opened for reading keeps its own handle for its first 256 operations: a small file read once pays one open.
    // A file opened for writing reopened itself on every ring at its first operation there: written from the thread
    // pool, a small file paid an open (hundreds of µs behind a file-system filter) on each ring, and a pool of 32 rings
    // left 96 handles for one file.
    [WindowsFact]
    public async Task A_file_written_a_little_keeps_its_one_handle()
    {
        // at any pace (a slow runner does not reach 256 operations in 10 ms): the count of operations is what this test checks
        await using var pool = new RingPool(new RingPoolOptions { Rings = 8, Depth = 8, Buffers = 2, BufferSize = 4096, OwnHandlesRate = 0 });
        using RingFile file = RingFile.Open(NewBlockFile(64), FileMode.Open, FileAccess.ReadWrite, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        for (int i = 0; i < 100; i++)
            await Task.Run(async () => await file.WriteAsync((i & 63) * 4096L, memory.Memory)); // round robin over the rings
        Assert.Equal(0, file.OpenedHandles);

        for (int i = 0; i < 1000; i++)
            await Task.Run(async () => await file.WriteAsync((i & 63) * 4096L, memory.Memory));
        Assert.InRange(file.OpenedHandles, 1, 16); // a file written a lot: each ring its own, as measured best
    }

    // ---- R17: a pool that fails to start leaks nothing -----------------------------------------------------

    // When a ring could not be created, the pool told the rings already created to stop; their threads had never
    // started, so nobody disposed their engines: each kept its kernel ring, its events and its slab for good. And the
    // Windows engine allocated its slab before checking the depth, which it then leaked when it refused it.
    [Fact]
    public void A_pool_that_fails_to_start_releases_the_rings_it_created()
    {
        int before = RingEngine.LiveSlabs;
        int created = 0;
        RaceWindow.Hook = site =>
        {
            if (site == RaceWindow.PoolRingCreated && ++created == 3)
                throw new InvalidOperationException("the fourth ring cannot be created");
        };
        try
        {
            Assert.Throws<InvalidOperationException>(() => new RingPool(new RingPoolOptions { Rings = 4, Depth = 8, Buffers = 2, BufferSize = 4096 }));
        }
        finally
        {
            RaceWindow.Hook = null;
        }

        Assert.Equal(before, RingEngine.LiveSlabs);
    }

    // io_uring clamped a queue larger than the kernel's maximum (IORING_SETUP_CLAMP) without a word: the ring then failed
    // operations with EBUSY once it held more than the kernel's queue.
    [LinuxFact]
    public async Task A_depth_beyond_the_kernel_queues_is_refused_without_a_leak()
    {
        if (UringEngine.Refusal() is not null)
            return; // the fallback engine has no queue to bound
        int before = RingEngine.LiveSlabs;
        RingPool? pool = null;
        try
        {
            pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 32768, Buffers = 2, BufferSize = 4096 });
        }
        catch (ArgumentOutOfRangeException)
        {
        }

        if (pool is not null)
        {
            await pool.DisposeAsync();
            Assert.Fail("rings were created with queues the kernel clamped");
        }

        Assert.Equal(before, RingEngine.LiveSlabs);
    }

    // ---- R15: a ring whose thread cannot start -----------------------------------------------------------

    // The pool starts its rings' threads at the end of its constructor. One that could not start (the process at its
    // limit of threads or of memory) failed the constructor, but the rings started before ran on with no pool to stop
    // them, and the others never released their engines: kernel rings, events and slabs for the life of the process.
    [Fact]
    public async Task A_pool_whose_ring_thread_cannot_start_throws_and_leaks_nothing()
    {
        int slabs = RingEngine.LiveSlabs;
        int starting = 0;
        RaceWindow.Hook = site =>
        {
            if (site == RaceWindow.RingStarting && Interlocked.Increment(ref starting) == 2)
                throw new OutOfMemoryException("Injected: no thread."); // the second ring
        };
        try
        {
            Assert.Throws<OutOfMemoryException>(() => new RingPool(new RingPoolOptions { Rings = 4, Depth = 8, Buffers = 2, BufferSize = 4096 }));
        }
        finally
        {
            RaceWindow.Hook = null;
        }

        for (int wait = 0; wait < 100 && RingEngine.LiveSlabs != slabs; wait++)
            await Task.Delay(20);
        Assert.Equal(slabs, RingEngine.LiveSlabs); // every ring stopped and released its engine and its slab
    }

    // Every ring had its thread from the start, whatever the load: 32 on 32 processors, next to those of a server whose
    // connections never used one
    [UnixFact]
    public async Task Rings_get_their_threads_as_the_load_comes()
    {
        int slabs = RingEngine.LiveSlabs;
        await using (var pool = new RingPool(new RingPoolOptions { Rings = 8, Depth = 16, Buffers = 8, BufferSize = 4096 }))
        {
            Assert.Equal(2, pool.Rings.Count(r => r.IsStarted)); // one that serves, one that watches
            using RingFile file = RingFile.Open(NewBlockFile(256), FileMode.Open, FileAccess.Read, pool: pool);
            for (int i = 0; i < 100; i++)
            {
                using IoLease lease = await file.ReadAsync(i * 4096L, 4096);
            }

            if (!pool.Contended)
                Assert.InRange(pool.Rings.Count(r => r.IsStarted), 2, 4);
            using var stop = new CancellationTokenSource();
            Task[] flows = [.. Enumerable.Range(0, 128).Select(_ => Task.Run(async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    using IoLease lease = await file.ReadAsync(Random.Shared.Next(256) * 4096L, 4096);
                }
            }))];
            bool grown = await Eventually.Until(() => pool.Rings.Count(r => r.IsStarted) >= 4);
            stop.Cancel();
            await Task.WhenAll(flows);
            Assert.True(grown, $"{pool.Rings.Count(r => r.IsStarted)} threads for 128 flows");
        }

        Assert.True(await Eventually.Until(() => RingEngine.LiveSlabs == slabs), "a ring without a thread kept its engine");
    }

    // The threads that a pool cannot have are no reason to stop: those it has serve
    [UnixFact]
    public async Task A_pool_that_cannot_have_more_threads_serves_with_those_it_has()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 8, Depth = 16, Buffers = 8, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(256), FileMode.Open, FileAccess.Read, pool: pool);
        int refused = 0;
        RaceWindow.Hook = site =>
        {
            if (site != RaceWindow.RingStarting)
                return;
            Interlocked.Increment(ref refused);
            throw new OutOfMemoryException("Injected: no thread.");
        };
        try
        {
            using var stop = new CancellationTokenSource();
            long reads = 0;
            Task[] flows = [.. Enumerable.Range(0, 128).Select(_ => Task.Run(async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    using IoLease lease = await file.ReadAsync(Random.Shared.Next(256) * 4096L, 4096);
                    Interlocked.Increment(ref reads);
                }
            }))];
            bool tried = await Eventually.Until(() => Volatile.Read(ref refused) > 2);
            long before = Interlocked.Read(ref reads);
            bool serves = await Eventually.Until(() => Interlocked.Read(ref reads) > before + 1000);
            stop.Cancel();
            await Task.WhenAll(flows);
            Assert.True(tried, "it never asked for one");
            Assert.True(serves, "it stopped serving");
            Assert.Equal(1, pool.ActiveRings);
            using RingFile written = RingFile.Open(NewPath(), FileMode.CreateNew, FileAccess.ReadWrite, pool: pool);
            await using (RingWriter writer = written.CreateWriter(0, parallelism: 4, bufferCount: 4, bufferSize: 4096))
                await writer.WriteAsync(new byte[64 * 1024]);
            Assert.Equal(64 * 1024, written.Length);
            Assert.Equal(2, pool.Rings.Count(r => r.IsStarted));
        }
        finally
        {
            RaceWindow.Hook = null;
        }
    }

    // Every ring that takes callers held at once, by code that waits for one of them: the ring that takes none sees it
    [UnixFact]
    public async Task When_every_ring_that_serves_is_held_another_one_takes_the_callers()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 8, Depth = 16, Buffers = 8, BufferSize = 4096 });
        using var gate = new ManualResetEventSlim();
        try
        {
            for (int held = 1; held <= 3; held++)
            {
                RingThread ring = pool.Rings[held - 1];
                Assert.True(await Eventually.Until(() => ring.IsStarted), $"ring {ring.Index} has no thread");
                ring.Post(new Holds(gate));
                Assert.True(await Eventually.Until(() => pool.IsServiceRingHeld(ring.Index)), $"nobody saw ring {ring.Index} held");
                RingThread next = pool.NextRing();
                Assert.False(pool.IsServiceRingHeld(next.Index), $"callers still go to ring {next.Index}");
            }
        }
        finally
        {
            gate.Set();
        }
    }

    private static bool WatchSees(RingPool pool, params int[] held) =>
        pool.WatchCodeRings(Stopwatch.GetTimestamp()) && held.All(pool.IsServiceRingHeld);

    // A machine that stops for a moment stops every ring, and the next watch finds them all held: three of them go on at once, beside one that a deadlock holds for good. The round robin gave that one its share of what came
    // until the watch after that.
    [Fact]
    public async Task When_every_ring_looks_held_callers_go_to_the_one_that_served_last()
    {
        using var gate = new ManualResetEventSlim(); // gone after the pool: a ring may wait for it still
        await using var pool = new RingPool(new RingPoolOptions { Rings = 4, AdaptiveRings = false });
        try
        {
            RingThread deadlocked = pool.Rings[2];
            deadlocked.Post(new Holds(gate));
            Assert.True(await Eventually.Until(() => WatchSees(pool, deadlocked.Index)), "nobody saw the first one held");
            foreach (RingThread other in pool.Rings.Where(r => r != deadlocked))
                other.Post(new Holds(gate));
            Assert.True(await Eventually.Until(() => WatchSees(pool, 0, 1, 2, 3)), "nobody saw them all held");
            Assert.DoesNotContain(deadlocked, Enumerable.Range(0, 8).Select(_ => pool.NextRing()));
        }
        finally
        {
            gate.Set();
        }
    }

    // A ring has more than it takes at once, and the one that is added for it is held: it took callers once, and was left aside since
    [UnixFact]
    public async Task A_burst_does_not_go_to_a_ring_that_is_held()
    {
        const int Depth = 16;
        using var gate = new ManualResetEventSlim(); // gone after the pool: a ring may wait for it still
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = Depth, Buffers = 8, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(Depth), FileMode.Open, FileAccess.Read, pool: pool);
        Task<byte>[] reads;
        try
        {
            pool.Rings[1].Post(new Holds(gate));
            Assert.True(await Eventually.Until(() => WatchSees(pool, 1)), "nobody saw it held");
            Assert.Equal(1, pool.ActiveRings);
            pool.Rings[0].Post(new Holds(gate)); // what comes waits there. Nobody watches any more: it is not seen held
            reads = [.. Enumerable.Range(0, Depth).Select(ReadAsync)];
            Assert.Equal(0, pool.NextRing().Index);
            Assert.Equal(2, pool.ActiveRings);
        }
        finally
        {
            gate.Set();
        }

        Assert.Equal(Enumerable.Range(0, Depth).Select(b => (byte)b), await Task.WhenAll(reads));

        async Task<byte> ReadAsync(int block)
        {
            using IoLease lease = await file.ReadAsync(block * 4096L, 4096);
            return lease.Span[0];
        }
    }

    // A crowded ring sends its flows to those that the last regulation found room in: one of them may be held since
    [Fact]
    public async Task A_crowded_ring_sends_no_flow_to_a_ring_that_is_held()
    {
        using var gate = new ManualResetEventSlim(); // gone after the pool: a ring may wait for it still
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, AdaptiveRings = false }); // nothing regulates: the test does
        RingThread crowded = pool.Rings[0];
        object moved = new(), other = new();
        try
        {
            crowded.SpreadOperations = 100;
            Volatile.Write(ref crowded.SpreadEpoch, 1);
            Volatile.Write(ref crowded.SpreadRoom, 0b10);
            Assert.Equal(1, await RingFor(moved)); // as long as it serves
            pool.Rings[1].Post(new Holds(gate));
            Assert.True(await Eventually.Until(() => WatchSees(pool, 1)), "nobody saw it held");
            Assert.Equal((0, 0), (await RingFor(other), await RingFor(moved)));
            gate.Set();
            Assert.True(await Eventually.Until(() => pool.WatchCodeRings(Stopwatch.GetTimestamp()) && !pool.IsServiceRingHeld(1)), "it is free, and seen held still");
            Assert.Equal((1, 1), (await RingFor(other), await RingFor(moved)));
        }
        finally
        {
            gate.Set();
        }

        // The ring that the next operation of a flow goes to, which ordinary code issues as it resumes on the crowded one
        Task<int> RingFor(object flow)
        {
            var to = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            crowded.Post(new Runs(() =>
            {
                crowded.TryBeginInline();
                crowded.RunInline(_ => to.SetResult(pool.RingForCaller().Index), null, flow);
            }));
            return to.Task;
        }
    }

    // A writer keeps its rings for as long as it lives: none of them is one that is held as it begins
    [Fact]
    public async Task A_writer_takes_no_ring_that_is_held()
    {
        using var gate = new ManualResetEventSlim(); // gone after the pool: a ring may wait for it still
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, AdaptiveRings = false });
        byte[] content = new byte[64 * 1024];
        new Random(1).NextBytes(content);
        string path = NewPath();
        using RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, pool: pool);
        try
        {
            pool.Rings[1].Post(new Holds(gate));
            Assert.True(await Eventually.Until(() => WatchSees(pool, 1)), "nobody saw it held");
            Task written = Task.Run(async () =>
            {
                await using RingWriter writer = file.CreateWriter(0, parallelism: 2, bufferCount: 4, bufferSize: 4096);
                await writer.WriteAsync(content);
            });
            await Eventually.Until(() => written.IsCompleted, TimeSpan.FromSeconds(10));
            bool through = written.IsCompleted;
            gate.Set();
            await written;
            Assert.True(through, "it waited for the ring that is held");
        }
        finally
        {
            gate.Set();
        }

        using RingMemory read = RingMemory.Allocate(content.Length);
        await file.ReadAsync(0, read.Memory);
        Assert.Equal(content, read.Memory.ToArray());
    }

    private sealed class Runs(Action action) : RingWorkItem
    {
        public override void Execute() => action();
    }

    private sealed class Holds(ManualResetEventSlim gate) : RingWorkItem
    {
        public override void Execute() => gate.Wait();
    }

    // ---- R26: one engine for every ring of a pool --------------------------------------------------------

    // When io_uring could not be set up for one ring (the locked-memory limit, reached at the twentieth ring), that
    // ring fell back to worker threads and the others kept io_uring: the round robin sent them the same load, and the
    // slowest ring set the pace, with nothing but the Backend string to say so.
    [LinuxFact]
    public async Task A_pool_whose_rings_cannot_all_have_io_uring_runs_them_all_on_threads()
    {
        if (UringEngine.Refusal() is not null)
            return;
        int creating = 0;
        RaceWindow.Hook = site =>
        {
            if (site == RaceWindow.UringCreating && ++creating == 2)
                throw new UringUnavailableException("io_uring_setup ran out of locked memory (simulated)");
        };
        RingPool pool;
        try
        {
            pool = new RingPool(new RingPoolOptions { Rings = 4, Depth = 8, Buffers = 2, BufferSize = 4096 });
        }
        finally
        {
            RaceWindow.Hook = null;
        }

        await using (pool)
        {
            Assert.StartsWith("threads", pool.Backend);
            Assert.DoesNotContain(";", pool.Backend); // one engine for all the rings
            using RingFile file = RingFile.Open(NewBlockFile(8), FileMode.Open, FileAccess.Read, pool: pool);
            using RingMemory memory = RingMemory.Allocate(4096);
            Assert.Equal(4096, await file.ReadAsync(4096, memory.Memory));
        }
    }

    // ---- R18, R20, R21: the platform --------------------------------------------------------------------

    // Every 64-bit Linux was accepted, but the futex system call number was right for x64 and arm64 only (on RISC-V or
    // LoongArch, 202 is another call) and O_DIRECT differs on POWER: the fallback engine would have called something else.
    [Fact]
    public void Linux_is_supported_on_the_architectures_the_bindings_were_written_for()
    {
        Assert.True(RingEngine.SupportsLinuxArchitecture(Architecture.X64));
        Assert.True(RingEngine.SupportsLinuxArchitecture(Architecture.Arm64));
        foreach (Architecture other in Enum.GetValues<Architecture>().Where(a => a is not (Architecture.X64 or Architecture.Arm64)))
            Assert.False(RingEngine.SupportsLinuxArchitecture(other), other.ToString());
    }

    // One that came later is found missing on RHEL 8, when it is first called: gettid (2.30) is a system call for that reason.
    // The C library here knows in which of its versions each function came
    [LinuxFact]
    public unsafe void Every_function_of_the_C_library_is_in_glibc_2_28()
    {
        if (!NativeLibrary.TryLoad("libc.so.6", out nint libc) || !NativeLibrary.TryGetExport(libc, "dlvsym", out nint dlvsym))
            return; // not glibc, or one from before 2.34, which has dlvsym in another library

        string[] until = ["2.2.5", "2.2.6", "2.3", "2.3.2", "2.3.3", "2.3.4", .. Enumerable.Range(4, 25).Select(minor => $"2.{minor}")];
        string[] since = [.. Enumerable.Range(29, 71).Select(minor => $"2.{minor}")];
        bool Has(string function, string version)
        {
            fixed (byte* name = Encoding.UTF8.GetBytes(function + '\0'), node = Encoding.UTF8.GetBytes($"GLIBC_{version}\0"))
                return ((delegate* unmanaged<nint, byte*, byte*, nint>)dlvsym)(libc, name, node) != 0;
        }

        // Since 2.34 the C library also has what was in libpthread, libdl and librt, under the old versions too: 2.28 does not
        bool TooRecent(string function) => !until.Any(v => Has(function, v)) || since.Any(v => Has(function, v));
        Assert.True(TooRecent("gettid") && TooRecent("pthread_create") && !TooRecent("statx"), "the versions of the C library are not read");

        string[] called = [.. typeof(RingPool).Assembly.GetTypes()
            .SelectMany(t => t.GetMethods(BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            .Select(m => m.GetCustomAttribute<DllImportAttribute>()).OfType<DllImportAttribute>()
            .Where(i => i.Value == "libc").Select(i => i.EntryPoint!).Distinct()];
        Assert.Contains("statx", called);
        string[] recent = [.. called.Where(TooRecent)];
        Assert.True(recent.Length == 0, $"not in the C library of RHEL 8 (glibc 2.28): {string.Join(", ", recent)}. Use the system call, as for gettid");
    }

    // The high-priority queue of the thread pool is reached by reflection: renamed by a runtime, the library would fall
    // back to the ordinary queue without a word, and lose its standing next to a busy pool.
    [Fact]
    public void The_thread_pool_high_priority_queue_is_found_on_this_runtime()
    {
        Assert.True(ThreadPoolHighPriority.IsAvailable);
    }

    // The ring was created at the highest version the system offered: a later Windows may change what a caller of
    // version 4 relies on (a structure, the meaning of a flag) for a caller that asks for its new version. It is created
    // at the version its bindings were written for.
    [WindowsFact]
    public void A_Windows_ring_is_created_at_the_version_its_bindings_were_written_for()
    {
        var engine = (IoRingEngine)RingEngine.Create(8, new RingPoolOptions { Buffers = 1, BufferSize = 4096 });
        try
        {
            Assert.Equal(400, engine.Version);
        }
        finally
        {
            engine.Dispose();
            engine.FreeSlab();
        }
    }

    // A thread that took the right to wake a sleeping ring could be preempted before SetEvent while the ring, woken by
    // something else, stopped and closed its events: the late SetEvent then hit a closed handle, or one given since to
    // another object. The Linux engines counted references for this; the Windows engine did not.
    [WindowsFact]
    public async Task A_wake_up_late_for_a_ring_that_has_stopped_touches_nothing()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        RingThread ring = pool.Rings[0];
        await Task.Delay(100); // the ring sleeps
        using var held = new ManualResetEventSlim();
        using var inside = new ManualResetEventSlim();
        RaceWindow.Hook = site =>
        {
            if (site == RaceWindow.WakeTaken && !inside.IsSet)
            {
                inside.Set();
                held.Wait(); // the waker stays here, the wake-up taken and not sent
            }
        };
        var waker = new Thread(() => ring.TryPost(new NoOpItem()));
        try
        {
            waker.Start();
            Assert.True(inside.Wait(5000));
            await pool.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10)); // its sleep ends within a second: it stops
        }
        finally
        {
            RaceWindow.Hook = null;
            held.Set();
            waker.Join();
        }

        Assert.Equal(0, ring.WakesSent); // the late wake-up was not sent to the closed event
    }

    private sealed class NoOpItem : RingWorkItem
    {
        public override void Execute()
        {
        }
    }

    // ---- R22: a sparse flow while the thread pool is starved ---------------------------------------------

    // A drainer leaves after 2 ms without a continuation, and a ring asks for one again only after 100 ms without a
    // start. A flow that resumes through the pool, on a device that answers in 5 ms, then paid about 100 ms and a
    // thread per operation for as long as the pool was starved: its drainer had left each time its next completion came.
    [Fact]
    public async Task A_sparse_flow_keeps_its_pace_while_the_thread_pool_is_starved()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 }.With(ExternalContinuations.ThreadPool));
        if (!HungDevice.Works(pool))
        {
            await pool.DisposeAsync();
            return;
        }

        HungDevice device = await HungDevice.OpenAsync(pool, _dir);
        const int Reads = 40;
        int issued = 0, completed = 0;
        bool stop = false;
        Exception? failure = null;
        using var flowDone = new ManualResetEventSlim();
        using var never = new CancellationTokenSource(); // a cancellable token: no direct calls, which would block the ring on the pipe

        // The device: each read is answered 5 ms after it was issued
        var feeder = new Thread(() =>
        {
            int fed = 0;
            while (!Volatile.Read(ref stop))
            {
                if (Volatile.Read(ref issued) == fed)
                {
                    Thread.Sleep(0);
                    continue;
                }

                long due = System.Diagnostics.Stopwatch.GetTimestamp() + System.Diagnostics.Stopwatch.Frequency / 200;
                while (System.Diagnostics.Stopwatch.GetTimestamp() < due)
                    Thread.Sleep(0);
                device.Feed(4096);
                fed++;
            }
        }) { IsBackground = true };

        async Task Flow()
        {
            try
            {
                using RingMemory memory = RingMemory.Allocate(4096);
                for (int i = 0; i < Reads; i++)
                {
                    Interlocked.Increment(ref issued);
                    await device.File.ReadAsync(0, memory.Memory, never.Token);
                    Interlocked.Increment(ref completed);
                }
            }
            catch (Exception e)
            {
                failure = e;
            }
            finally
            {
                flowDone.Set();
            }
        }

        var elapsed = TimeSpan.Zero;
        feeder.Start();
        try
        {
            using (new StarvedThreadPool())
            {
                var clock = System.Diagnostics.Stopwatch.StartNew();
                var starter = new Thread(() => _ = Flow()); // from its first await on, it goes on wherever the library resumes it
                starter.Start();
                starter.Join();
                Assert.True(flowDone.Wait(TimeSpan.FromSeconds(30)), $"{completed} reads of {Reads} in 30 s");
                elapsed = clock.Elapsed;
            }
        }
        finally
        {
            Volatile.Write(ref stop, true);
            feeder.Join();
        }

        Assert.Null(failure);

        // One detection of the starvation (100 ms), or two: the drainer stays while the flow goes on. Before, every read
        // paid one, 100 ms each. The test used to time the reads (under 25 ms each), which a CI runner with two
        // processors did not meet with the drainer working (1.6 s for 40 reads, 2 detections): it counts the detections.
        long stalls = Volatile.Read(ref pool.Rings[0].PoolStalls);
        Assert.True(stalls <= Reads / 4, $"the ring found the thread pool starved {stalls} times in {Reads} reads ({elapsed.TotalMilliseconds:N0} ms); captures {PoolContinuations.Captures} drained {PoolContinuations.Drained} handed {pool.GetStatistics().HandedOverContinuations}");
        device.Dispose();
        await pool.DisposeAsync();
    }

    // A drainer took back what the rings of the pool that asked for it had just handed to the starved thread pool, and
    // nothing of the other pools: their continuations waited there until their own rings saw the starvation, 100 ms on.
    [Fact]
    public async Task A_drainer_takes_back_the_continuations_of_every_pool()
    {
        await using var other = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 }.With(ExternalContinuations.ThreadPool));
        if (!HungDevice.Works(pool))
        {
            await pool.DisposeAsync();
            return;
        }

        // A read that completes only when the test feeds the device: its continuation is registered by then, and the
        // ring hands it over (one that completed before its await would be handed over by the awaiting thread itself)
        HungDevice device = await HungDevice.OpenAsync(pool, _dir);
        using RingMemory memory = RingMemory.Allocate(4096);
        using var never = new CancellationTokenSource(); // a cancellable token: no direct calls
        using var done = new ManualResetEventSlim();
        long resumed = 0, captured;

        async Task Read()
        {
            await device.File.ReadAsync(0, memory.Memory, never.Token);
            resumed = System.Diagnostics.Stopwatch.GetTimestamp();
            done.Set();
        }

        using (new StarvedThreadPool())
        {
            var starter = new Thread(() => _ = Read());
            starter.Start();
            starter.Join();
            device.Feed(4096);
            for (int wait = 0; wait < 200 && pool.Rings[0].HandedOverNotStarted == 0; wait++)
                Thread.Sleep(1);
            Assert.Equal(1, pool.Rings[0].HandedOverNotStarted); // the continuation waits in the starved thread pool
            captured = System.Diagnostics.Stopwatch.GetTimestamp();
            PoolContinuations.Capture(another: false); // a drainer, as when a ring of the other pool sees the starvation
            Assert.True(done.Wait(TimeSpan.FromSeconds(5)), "never resumed");
        }

        double after = System.Diagnostics.Stopwatch.GetElapsedTime(captured, resumed).TotalMilliseconds;
        Assert.True(after < 50, $"resumed {after:N0} ms after a drainer started");
        device.Dispose();
        await pool.DisposeAsync();
    }

    // The ring remembers what it last handed to the thread pool, for a drainer to take back: it kept those 64 operations' last
    // awaiters, and all they refer to, until others took their places
    [Fact]
    public async Task A_ring_forgets_what_the_thread_pool_has_started()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 }.With(ExternalContinuations.ThreadPool));
        using RingFile file = RingFile.Open(NewBlockFile(8), FileMode.Open, FileAccess.Read, pool: pool);
        RingThread ring = pool.Rings[0];
        await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            for (int i = 0; i < 50; i++)
            {
                using IoLease lease = await file.ReadAsync(i % 8 * 4096L, 4096);
            }
        })));
        Assert.True(pool.GetStatistics().HandedOverContinuations > 0, "nothing was handed over: nothing tested");
        Assert.True(await Eventually.Until(() => ring.RecentlyHandedOver.All(c => c is null)), "it still holds some");
    }

    // An operation that completed between the await's look and the registration of its continuation: the awaiting thread
    // itself handed the continuation over, to the thread pool. No ring counted it, so none could see that the pool started
    // nothing, and no drainer knew it: from a thread outside the pool, it waited for the pool's next new thread.
    [Theory]
    [InlineData(true)]  // the hand-off
    [InlineData(false)] // the adaptive mode
    public async Task A_continuation_registered_after_its_operation_completed_resumes_while_the_thread_pool_is_starved(bool handOff)
    {
        ExternalContinuations mode = handOff ? ExternalContinuations.ThreadPool : ExternalContinuations.Adaptive;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 }.With(mode));
        using RingFile file = RingFile.Open(NewBlockFile(4), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        using var never = new CancellationTokenSource(); // a cancellable token: through the ring, no direct call
        using var resumed = new ManualResetEventSlim();
        double after = 0;
        int bytes = 0;

        using (new StarvedThreadPool())
        {
            var thread = new Thread(() =>
            {
                ValueTaskAwaiter<int> awaiter = file.ReadAsync(0, memory.Memory, never.Token).GetAwaiter();
                while (!awaiter.IsCompleted)
                    Thread.Sleep(1); // completed before its continuation is registered: the race, made certain
                long registered = System.Diagnostics.Stopwatch.GetTimestamp();
                awaiter.UnsafeOnCompleted(() =>
                {
                    bytes = awaiter.GetResult();
                    after = System.Diagnostics.Stopwatch.GetElapsedTime(registered).TotalMilliseconds;
                    resumed.Set();
                });
            });
            thread.Start();
            thread.Join();
            Assert.True(resumed.Wait(TimeSpan.FromSeconds(10)), "never resumed");
        }

        Assert.Equal(4096, bytes);
        Assert.True(after < 300, $"resumed {after:N0} ms after its registration ({mode})");
    }

    // A drainer runs callers' code. One that blocks waits, if what it waits for is behind it, for good: the drainers were
    // all lost that way, one per processor, and with them every continuation of the process, long after the thread pool
    // had recovered. What a drainer took and has not run goes to the next one now, and to the thread pool without one.
    [Fact]
    public async Task Code_that_blocks_its_drainer_ends_once_the_thread_pool_recovers()
    {
        int flows = Environment.ProcessorCount * 4, ended = 0;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 64, Buffers = 2, BufferSize = 4096 }.With(ExternalContinuations.ThreadPool));
        using RingFile file = RingFile.Open(NewBlockFile(flows), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(flows * 4096);
        using (new StarvedThreadPool())
        {
            var starter = new Thread(() =>
            {
                for (int i = 0; i < flows; i++)
                    _ = Flow(i);
            });
            starter.Start();
            starter.Join();
            Thread.Sleep(300 + 150 * Environment.ProcessorCount); // each drainer has started, and is blocked
        }

        Assert.True(await Eventually.Until(() => Volatile.Read(ref ended) == flows), $"{ended} flows of {flows} ended");

        async Task Flow(int i)
        {
            Memory<byte> page = memory.Memory.Slice(i * 4096, 4096);
            await file.ReadAsync(i * 4096L, page).ConfigureAwait(false);
#pragma warning disable xUnit1031, EVA1001 // the fault this test is about: a caller that blocks where it resumes
            file.ReadAsync(0, page).AsTask().Wait();
#pragma warning restore xUnit1031, EVA1001
            Interlocked.Increment(ref ended);
        }
    }

    // The wait before a drainer starts began again at each collection, for the pause may explain it: in a process that
    // collects more often than the wait lasts (100 ms), it never ended, and a starved pool got no drainer.
    [Fact]
    public async Task A_starved_thread_pool_gets_a_drainer_however_often_the_process_collects()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 }.With(ExternalContinuations.ThreadPool));
        using RingFile file = RingFile.Open(NewBlockFile(32), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        using var done = new ManualResetEventSlim();
        bool stop = false;
        int reads = 0;
        var collector = new Thread(() =>
        {
            while (!Volatile.Read(ref stop))
            {
                GC.Collect(0);
                Thread.Sleep(20);
            }
        }) { IsBackground = true };
        try
        {
            using (new StarvedThreadPool())
            {
                collector.Start();
                var starter = new Thread(() => _ = Flow());
                starter.Start();
                starter.Join();
                Assert.True(done.Wait(TimeSpan.FromSeconds(10)), $"{reads} reads of 32 in 10 s");
            }
        }
        finally
        {
            Volatile.Write(ref stop, true);
            collector.Join();
        }

        async Task Flow()
        {
            for (int i = 0; i < 32; i++)
            {
                await file.ReadAsync(i * 4096L, memory.Memory).ConfigureAwait(false);
                reads = i + 1;
            }

            done.Set();
        }
    }

    // A drainer is started by a ring's thread. With no thread to be had (the pids limit of a container, which is also how a
    // pool starves), the failure left on that thread and ended the process.
    [Fact]
    public async Task A_drainer_that_cannot_start_leaves_the_continuations_to_the_thread_pool()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 }.With(ExternalContinuations.ThreadPool));
        using RingFile file = RingFile.Open(NewBlockFile(4), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        using var tried = new ManualResetEventSlim();
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        RaceWindow.Hook = site =>
        {
            if (site != RaceWindow.DrainerStarting)
                return;
            tried.Set();
            throw new OutOfMemoryException("Injected: no thread.");
        };
        try
        {
            using (new StarvedThreadPool())
            {
                var starter = new Thread(() => _ = Flow());
                starter.Start();
                starter.Join();
                Assert.True(tried.Wait(Eventually.Guard), "no drainer was asked for");
            }

            await done.Task.WaitAsync(Eventually.Guard);
        }
        finally
        {
            RaceWindow.Hook = null;
        }

        Assert.Equal(3, memory.Memory.Span[0]);

        async Task Flow()
        {
            Thread starting = Thread.CurrentThread; // left first: reads that complete before they are awaited need no drainer
            do
            {
                await file.ReadAsync(0, memory.Memory).ConfigureAwait(false);
            }
            while (ReferenceEquals(Thread.CurrentThread, starting));

            for (int i = 0; i < 4; i++)
                await file.ReadAsync(i * 4096L, memory.Memory).ConfigureAwait(false);
            done.SetResult();
        }
    }

    // Two drainers, one blocked by the code it runs. Once the thread pool had recovered the other left, and what came was
    // still kept for the one that was blocked: each continuation waited 100 ms for a ring to start another.
    [Fact]
    public async Task A_blocked_drainer_does_not_slow_the_others_once_the_thread_pool_recovers()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 64, Buffers = 2, BufferSize = 4096 }.With(ExternalContinuations.ThreadPool));
        string path = NewBlockFile(4);
        using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, pool: pool), cached = RingFile.Open(path, FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        using RingMemory memory = RingMemory.Allocate(2 * 4096);
        using var release = new ManualResetEventSlim();
        using var blocked = new ManualResetEventSlim();
        var free = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bool stop = false;
        Task? served = null;
        var reader = new Thread(() => served = Reads(file, int.MaxValue));
        try
        {
            using (new StarvedThreadPool())
            {
                var starter = new Thread(() => _ = Blocks());
                starter.Start();
                starter.Join();
                Assert.True(blocked.Wait(Eventually.Guard), "no drainer ran the code that blocks");
                reader.Start(); // not joined yet: it reads on for as long as its reads complete before they are awaited
                Thread.Sleep(500); // another drainer serves this one
            }

            await Task.Delay(300); // and leaves, the pool being fine
            Volatile.Write(ref stop, true);
            Assert.True(reader.Join(Eventually.Guard), "the reads did not stop");
            await served!.WaitAsync(Eventually.Guard);
            var clock = System.Diagnostics.Stopwatch.StartNew();
            await Task.Run(() => Reads(cached, 60)).WaitAsync(Eventually.Guard); // not from the disk: that of a Windows CI runner took up to six seconds for as many, by .NET itself too
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(3), $"60 reads took {clock.Elapsed.TotalSeconds:F1} s");
        }
        finally
        {
            release.Set();
        }

        await free.Task.WaitAsync(Eventually.Guard);

        async Task Blocks()
        {
            // A read that completed before it was awaited goes on here: this thread would block, and the test that joins it
            Thread starting = Thread.CurrentThread;
            do
            {
                await file.ReadAsync(0, memory.Memory[..4096]).ConfigureAwait(false);
            }
            while (ReferenceEquals(Thread.CurrentThread, starting));

            blocked.Set();
            release.Wait();
            free.SetResult();
        }

        async Task Reads(RingFile from, int count)
        {
            for (int i = 0; i < count && (count != int.MaxValue || !Volatile.Read(ref stop)); i++)
                await from.ReadAsync(4096, memory.Memory[4096..]).ConfigureAwait(false);
        }
    }

    // ---- Scans and writers: a failure, a coincidence --------------------------------------------------------

    // The allocation failed once the chunk was taken and the file counted: neither was given back. The file never closed.
    [Fact]
    public async Task A_scan_without_memory_fails_and_its_file_closes()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        RingFile file = RingFile.Open(NewBlockFile(64), pool: pool);
        RaceWindow.Hook = site =>
        {
            if (site == RaceWindow.ChunkAllocating)
                throw new OutOfMemoryException("Injected: no memory.");
        };
        try
        {
            for (int i = 0; i < 8; i++) // more often than a window has chunks
            {
                await Assert.ThrowsAsync<OutOfMemoryException>(async () =>
                {
                    await foreach (IoBlock block in file.ScanAsync())
                        Assert.Fail("a block without memory");
                }).WaitAsync(Eventually.Guard);
            }
        }
        finally
        {
            RaceWindow.Hook = null;
        }

        int blocks = 0;
        await foreach (IoBlock block in file.ScanAsync())
            blocks += block.Length / 4096;
        Assert.Equal(64, blocks);
        file.Dispose();
        Assert.True(await Eventually.Until(() => file.Handle.IsClosed), "the failed scan kept the file open");
    }

    // An enumeration driven by hand that goes on after a failure waited for ever: the block of the refused offset counted
    // among those to come, and nothing said again that the window could not be filled.
    [Fact]
    public async Task An_enumeration_that_failed_fails_again()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        using RingFile file = RingFile.Open(NewBlockFile(8), pool: pool);
        await using IAsyncEnumerator<IoBlock> blocks = file.ReadManyAsync(new long[] { 0, 4097, 8192 }, 4096).GetAsyncEnumerator();
        int failures = 0;
        for (int i = 0; i < 6; i++)
        {
            try
            {
                await blocks.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch (ArgumentException)
            {
                failures++;
            }
        }

        Assert.True(failures >= 5, $"{failures} failures");
    }

    // A write that completed as a first writer started, between its look at the length and its look at what is in flight:
    // the writer took the file for cut meanwhile, forgot the write, and cut it off when it completed.
    [Fact]
    public async Task A_write_that_ends_as_a_writer_starts_stays_in_the_file()
    {
        const long Beyond = 10 << 20;
        string path = NewBlockFile(1);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 8, Buffers = 2, BufferSize = 4096 });
        using (RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, pool: pool))
        {
            using RingMemory memory = RingMemory.Allocate(4096);
            memory.Memory.Span.Fill(7);
            Task<int>? write = null;
            RaceWindow.Hook = site =>
            {
                if (site == RaceWindow.WriterStarting && write is null)
                {
                    write = Task.Run(async () => await file.WriteAsync(Beyond, memory.Memory));
                    SpinWait.SpinUntil(() => write.IsCompleted, TimeSpan.FromSeconds(10));
                }
            };
            RingWriter writer;
            try
            {
                writer = file.CreateWriter();
            }
            finally
            {
                RaceWindow.Hook = null;
            }

            Assert.Equal(4096, await write!);
            await writer.WriteAsync(new byte[2 << 20]);
            await writer.DisposeAsync();
        }

        byte[] after = File.ReadAllBytes(path);
        Assert.Equal(Beyond + 4096, after.Length);
        Assert.All(after.AsSpan((int)Beyond).ToArray(), b => Assert.Equal(7, b));
    }

    // ---- Large native memory ----------------------------------------------------------------------------

    // Sixteen scans at once found two windows kept for them, and allocated the others each time. Those that have just
    // served are all kept, then given back to the system once nobody has used them for a second.
    [Fact]
    public async Task Scan_windows_that_have_just_served_are_kept_and_go_back_to_the_system_at_rest()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        long before = pool.NativeBytes;
        ScanWindow[] windows = Enumerable.Range(0, 8).Select(_ => pool.RentScanWindow(5)).ToArray();
        foreach (ScanWindow window in windows)
        {
            for (int i = 0; i < 4; i++)
                Assert.True(window.TryTake(4 << 20, out _));
        }

        Array.ForEach(windows, pool.ReturnScanWindow);
        Assert.Equal(128 << 20, pool.NativeBytes - before);
        ScanWindow[] again = Enumerable.Range(0, 8).Select(_ => pool.RentScanWindow(5)).ToArray();
        Assert.Equal(windows.ToHashSet(), again.ToHashSet());
        Array.ForEach(again, pool.ReturnScanWindow);
        Assert.True(await Eventually.Until(() => pool.NativeBytes - before <= 40 << 20), $"{pool.NativeBytes - before} bytes still kept");
        Assert.True(pool.NativeBytes > before, "none kept");
    }

    // A ReadManyAsync, which takes windows of 33 chunks, freed those of the scans on its way.
    [Fact]
    public async Task A_window_too_small_for_one_stays_for_the_others()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        ScanWindow small = pool.RentScanWindow(5);
        pool.ReturnScanWindow(small);
        ScanWindow large = pool.RentScanWindow(33);
        ScanWindow[] others = Enumerable.Range(0, 100).Select(_ => new ScanWindow(5, pool)).ToArray();
        Assert.Same(small, pool.RentScanWindow(5));
        Array.ForEach(others, pool.ReturnScanWindow);
        pool.ReturnScanWindow(large);
        Assert.Same(large, pool.RentScanWindow(33)); // though small ones had every place
        large.Free();
        small.Free();
    }

    // The allocator of the C library kept large blocks in its heaps after the first of them was freed: a process that
    // scanned in bursts stayed at 205 MiB for 43 MiB of buffers. (Once it has freed a block, it takes the smaller ones
    // from its heap: the first round frees chunks of 4 MiB, as a scan that has reached its largest requests.)
    [LinuxFact]
    public unsafe void Large_blocks_freed_leave_the_process()
    {
        const int Chunks = 48;
        var pinned = new List<nint>();
        long[] left = new long[3];
        long before = Resident();
        for (int round = 0; round < left.Length; round++)
        {
            int size = round == 0 ? 4 << 20 : 1 << 20;
            var window = new ScanWindow(Chunks);
            for (int i = 0; i < Chunks; i++)
            {
                Assert.True(window.TryTake(size, out int slot));
                new Span<byte>((void*)window.Address(slot), size).Fill(1);
                pinned.Add((nint)NativeMemory.Alloc(1024)); // what the rest of the process allocates meanwhile
            }

            window.Free();
            left[round] = Resident() - before;
        }

        pinned.ForEach(p => NativeMemory.Free((void*)p));
        Assert.True(left[^1] < 24 << 20, $"{string.Join(", ", left.Select(l => l >> 20))} MiB left after each round");

        static long Resident() => long.Parse(File.ReadAllText("/proc/self/statm").Split(' ')[1], System.Globalization.CultureInfo.InvariantCulture) * Environment.SystemPageSize;
    }

    // ---- R25: the workers of the fallback engine ---------------------------------------------------------

    // The threads that block in the system calls of the fallback engine never ended: after a peak, up to 512 of them
    // stayed for the life of the process. Idle for a while (20 s, as the thread pool's workers), a worker ends; the next
    // operation starts one again.
    [UnixFact]
    public async Task The_workers_of_the_fallback_engine_end_when_idle()
    {
        TimeSpan before = ThreadEngine.WorkerIdleTimeout;
        ThreadEngine.WorkerIdleTimeout = TimeSpan.FromMilliseconds(100);
        try
        {
            await using var pool = new RingPool(new RingPoolOptions { Rings = 2, Depth = 64, Buffers = 2, BufferSize = 4096, DirectIo = false, LinuxBackend = LinuxBackend.Threads });
            using RingFile file = RingFile.Open(NewBlockFile(64), FileMode.Open, FileAccess.Read, pool: pool);
            using RingMemory memory = RingMemory.Allocate(64 * 4096);
            await Task.WhenAll(Enumerable.Range(0, 64).Select(i => file.ReadAsync(i * 4096L, memory.Memory.Slice(i * 4096, 4096)).AsTask()));
            Assert.True(ThreadEngine.WorkerThreads > 0);

            Assert.True(await WorkersEnd(), $"{ThreadEngine.WorkerThreads} workers still there");
            Assert.Equal(4096, await file.ReadAsync(5 * 4096L, memory.Memory[..4096]).AsTask().WaitAsync(TimeSpan.FromSeconds(5))); // one starts again
            Assert.Equal(5, memory.Memory.Span[0]);
        }
        finally
        {
            ThreadEngine.WorkerIdleTimeout = before;
        }
    }

    // A worker that could not be started (the process at its limit of threads: the pids limit of a container) stayed
    // counted as a free worker: the items queued next counted on a thread that did not exist, and once the real workers
    // had ended, nothing ever started one again. The failure also went up to the ring thread, and ended the process.
    [UnixFact]
    public async Task A_worker_that_could_not_start_is_not_counted()
    {
        TimeSpan before = ThreadEngine.WorkerIdleTimeout;
        ThreadEngine.WorkerIdleTimeout = TimeSpan.FromMilliseconds(100);
        try
        {
            // Workers left by the tests before took the reads below without a start, or filled the limit of workers: no
            // start could fail (1 run in 5 of the suite on two processors, 13 December)
            Assert.True(await WorkersEnd(), $"{ThreadEngine.WorkerThreads} workers left by the tests before");
            await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 64, Buffers = 2, BufferSize = 4096, DirectIo = false, LinuxBackend = LinuxBackend.Threads });
            using RingFile file = RingFile.Open(NewBlockFile(64), FileMode.Open, FileAccess.Read, pool: pool);
            using RingMemory memory = RingMemory.Allocate(64 * 4096);
            Assert.Equal(4096, await file.ReadAsync(0, memory.Memory[..4096])); // a worker
            int failed = 0, already = ThreadEngine.WorkerThreads;
            using var tried = new ManualResetEventSlim();
            RaceWindow.Hook = site =>
            {
                // Not the only worker: with none at all, the ring runs the reads itself (the test after this one)
                if (site == RaceWindow.WorkerStarting && ThreadEngine.WorkerThreads > 1 && Interlocked.Exchange(ref failed, 1) == 0)
                {
                    tried.Set();
                    throw new OutOfMemoryException("Injected: no thread.");
                }

                // The workers there are wait until a start was tried: the reads queue up, and the ring starts another.
                // (Free, the one worker took the 64 reads as they came on two processors, and nothing had to start.)
                if (site == RaceWindow.WorkerTaking && Volatile.Read(ref failed) == 0)
                    tried.Wait(Eventually.Guard);
            };
            try
            {
                await Task.WhenAll(Enumerable.Range(0, 64).Select(i => file.ReadAsync(i * 4096L, memory.Memory.Slice(i * 4096, 4096)).AsTask())).WaitAsync(Eventually.Guard * 2);
            }
            finally
            {
                RaceWindow.Hook = null;
            }

            Assert.True(failed == 1, $"no start failed: {already} workers when the hook was set, {ThreadEngine.WorkerThreads} now");
            Assert.True(await WorkersEnd(), $"{ThreadEngine.WorkerThreads} workers still counted");
            Assert.Equal(4096, await file.ReadAsync(7 * 4096L, memory.Memory[..4096]).AsTask().WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(7, memory.Memory.Span[0]);
        }
        finally
        {
            ThreadEngine.WorkerIdleTimeout = before;
        }
    }

    // With no worker left and no thread to be had (the pids limit of a container), the failure was thrown on the ring's
    // thread and ended the process. The ring makes the calls itself then, one after the other.
    [UnixFact]
    public async Task Without_a_thread_to_be_had_the_fallback_engine_works_on_its_ring()
    {
        TimeSpan before = ThreadEngine.WorkerIdleTimeout;
        ThreadEngine.WorkerIdleTimeout = TimeSpan.FromMilliseconds(100);
        try
        {
            Assert.True(await WorkersEnd(), $"{ThreadEngine.WorkerThreads} workers left by the tests before");
            await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 64, Buffers = 2, BufferSize = 4096, DirectIo = false, LinuxBackend = LinuxBackend.Threads });
            using RingFile file = RingFile.Open(NewBlockFile(64), FileMode.Open, FileAccess.Read, pool: pool);
            using RingMemory memory = RingMemory.Allocate(64 * 4096);
            int failed = 0;
            RaceWindow.Hook = site =>
            {
                if (site != RaceWindow.WorkerStarting)
                    return;
                Interlocked.Increment(ref failed);
                throw new OutOfMemoryException("Injected: no thread.");
            };
            try
            {
                for (int round = 0; round < 2; round++)
                    await Task.WhenAll(Enumerable.Range(0, 64).Select(i => file.ReadAsync(i * 4096L, memory.Memory.Slice(i * 4096, 4096)).AsTask())).WaitAsync(Eventually.Guard);
            }
            finally
            {
                RaceWindow.Hook = null;
            }

            Assert.True(failed is > 0 and < 64, $"{failed} threads asked for: not one per read");
            Assert.All(Enumerable.Range(0, 64), i => Assert.Equal(i, memory.Memory.Span[i * 4096]));
            for (int wait = 0; wait < 100 && ThreadEngine.WorkerThreads == 0; wait++) // a second at most before the next try
            {
                await file.ReadAsync(0, memory.Memory[..4096]);
                await Task.Delay(50);
            }

            Assert.True(ThreadEngine.WorkerThreads > 0, "no worker came back once threads could be created");
        }
        finally
        {
            ThreadEngine.WorkerIdleTimeout = before;
        }
    }

    // A ring that makes the calls itself counts as a worker meanwhile. An item queued by another ring as it stopped, which
    // had counted on it, was taken by nobody: its read never completed, unless another came.
    [UnixFact]
    public async Task Without_a_thread_to_be_had_a_ring_leaves_nothing_another_ring_queued()
    {
        TimeSpan before = ThreadEngine.WorkerIdleTimeout;
        ThreadEngine.WorkerIdleTimeout = TimeSpan.FromMilliseconds(100);
        try
        {
            Assert.True(await WorkersEnd(), $"{ThreadEngine.WorkerThreads} workers left by the tests before");
            var options = new RingPoolOptions { Rings = 1, Buffers = 2, BufferSize = 4096, DirectIo = false, LinuxBackend = LinuxBackend.Threads };
            string path = NewBlockFile(2);
            await using var firstPool = new RingPool(options);
            await using var secondPool = new RingPool(options);
            using RingFile first = RingFile.Open(path, pool: firstPool);
            using RingFile second = RingFile.Open(path, pool: secondPool);
            using RingMemory memory = RingMemory.Allocate(2 * 4096);
            Task<int>? late = null;
            RaceWindow.Hook = site =>
            {
                if (site == RaceWindow.WorkerStarting)
                    throw new OutOfMemoryException("Injected: no thread.");
                if (site != RaceWindow.RingLeavingWorkers || late is not null)
                    return;
                late = second.ReadAsync(4096, memory.Memory[4096..]).AsTask();
                long submitted = secondPool.GetStatistics().Submissions;
                for (long end = Stopwatch.GetTimestamp() + Stopwatch.Frequency; submitted == 0 && Stopwatch.GetTimestamp() < end;)
                    submitted = secondPool.GetStatistics().Submissions; // queued by the other ring, which counted on this one
                Thread.Sleep(20);
            };
            try
            {
                await first.ReadAsync(0, memory.Memory[..4096]).AsTask().WaitAsync(Eventually.Guard);
                Assert.True(await Eventually.Until(() => Volatile.Read(ref late) is not null), "the ring never stopped counting as a worker: nothing measured");
                Assert.Equal(4096, await late!.WaitAsync(TimeSpan.FromSeconds(5)));
            }
            finally
            {
                RaceWindow.Hook = null;
            }
        }
        finally
        {
            ThreadEngine.WorkerIdleTimeout = before;
        }
    }

    private static async Task<bool> WorkersEnd()
    {
        for (int wait = 0; wait < 100 && ThreadEngine.WorkerThreads > 0; wait++)
            await Task.Delay(20);
        return ThreadEngine.WorkerThreads == 0;
    }

    // ---- Cancellation, the same on every engine ----------------------------------------------------------

    // The token of an enumeration was looked at between two blocks only: on a device that does not answer, the wait for the
    // next one went on after the cancellation, for ever.
    [LinuxTheory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Cancelling_an_enumeration_ends_the_wait_for_its_next_block(bool scan, bool onRing)
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        if (!HungDevice.Works(pool))
            return;
        using HungDevice device = await HungDevice.OpenAsync(pool, _dir);
        RingFile file = device.File;
        using var cancel = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
        IAsyncEnumerable<IoBlock> blocks = scan ? file.ScanAsync(0, 1 << 20) : file.ReadManyAsync(new long[] { 0, 4096 }, 4096);
        async Task LoopAsync()
        {
            await foreach (IoBlock _ in blocks.WithCancellation(cancel.Token))
            {
            }
        }

        Task loop = onRing ? pool.Run(async () => await LoopAsync()) : LoopAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => loop.WaitAsync(Eventually.Guard));
    }

    // The fallback engine never cancelled: a cancellation completed at once with "already running", and the operation
    // ran anyway, even when no worker had taken it yet. Like io_uring now: what has not started is cancelled.
    [UnixFact]
    public async Task The_fallback_engine_cancels_an_operation_no_worker_has_taken()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096, LinuxBackend = LinuxBackend.Threads });
        using RingFile file = RingFile.Open(NewBlockFile(8), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        using RingMemory memory = RingMemory.Allocate(4096);
        var engine = new ThreadEngine(16, pool.Options, "test");

        var op = new IoOp(pool.Rings[0]); // an operation to describe the read; the ring of the pool never sees it
        op.Bind(file, OpKind.Read, 4096, 4096);
        op.Address = AddressOf(memory);
        Assert.True(engine.TryBuild(op, file.Handle.DangerousGetHandle(), 3) >= 0);
        Assert.True(engine.TryBuildCancel(file.Handle.DangerousGetHandle(), 3, 99) >= 0); // before any worker took it
        engine.Submit();
        await Task.Delay(200); // a worker that took the read would have run it by now

        var completions = new RingCompletion[8];
        int n = engine.TryPopMany(completions);
        Assert.Equal(2, n);
        RingCompletion read = completions.Take(n).Single(c => c.UserData == 3);
        RingCompletion cancel = completions.Take(n).Single(c => c.UserData == 99);
        Assert.Equal(Interop.Native.HRESULT_OPERATION_ABORTED, read.Status);
        Assert.Equal(0, cancel.Status);
        Assert.Equal(0, memory.GetSpan()[0]); // never read: block 1 holds ones
        Assert.Equal(0, engine.InFlight);
        engine.Dispose();
        engine.FreeSlab();
    }

    // ---- R27: the fallback engine lost an operation after cancellations ------------------------------------------

    // Its queue has a place for each id of its ring. A cancelled operation that no worker had taken completed at once and
    // gave its id to the next operation, while it still held its place in the queue: cancelled faster than the workers
    // took them (a busy machine with two CPUs), the queue overflowed and the next operation overwrote one nobody had
    // taken. That one never completed, nor did the disposal of its pool (a test run hung on CI, 13 December).
    [UnixFact]
    public async Task Cancelled_operations_never_push_another_out_of_the_fallback_queue()
    {
        const int Depth = 24; // the queue: 32 places (the ids and the reserve of cancellations, up to a power of two)
        var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = Depth, Buffers = 0, DirectIo = false, LinuxBackend = LinuxBackend.Threads });
        using RingFile file = RingFile.Open(NewBlockFile(2 * Depth), FileMode.Open, FileAccess.Read, pool: pool);
        using RingMemory memory = RingMemory.Allocate(2 * Depth * 4096);
        Task<int> Read(int block, CancellationToken token) => file.ReadAsync(block * 4096L, memory.Memory.Slice(block * 4096, 4096), token).AsTask();
        using var never = new CancellationTokenSource(); // a token: no read runs as a direct call, on the ring thread
        using var cancelling = new CancellationTokenSource();
        using var gate = new ManualResetEventSlim();
        int held = 0;
        RaceWindow.Hook = site =>
        {
            if (site == RaceWindow.WorkerTaking)
            {
                Interlocked.Increment(ref held);
                gate.Wait(); // no worker takes anything: what the ring submits stays in the queue
            }
        };
        Task<int> plain;
        Task<int>[] cancelled, next;
        try
        {
            plain = Read(1, never.Token);
            cancelled = [.. Enumerable.Range(2, Depth - 1).Select(b => Read(b, cancelling.Token))];
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref held) == Depth, 5_000), $"{held} reads queued of {Depth}");
            cancelling.Cancel();
            SpinWait.SpinUntil(() => cancelled.All(t => t.IsCompleted), 300); // before: at once, their ids free
            next = [.. Enumerable.Range(Depth + 1, Depth - 1).Select(b => Read(b, never.Token))];
            // Before: submitted at once, over the cancelled ones. Now: they wait for the ids those keep until a worker takes them.
            SpinWait.SpinUntil(() => pool.GetStatistics() is { Waiting: 0, InFlight: Depth }, 300);
            await Task.Delay(50);
        }
        finally
        {
            gate.Set();
            RaceWindow.Hook = null;
        }

        // A lost read would hold the disposal of the pool for ever: the pool is disposed only once every read has completed
        Assert.True(await Task.WhenAny(plain, Task.Delay(10_000)) == plain, "a read nobody cancelled never completed");
        Assert.Equal(4096, await plain);
        Assert.Equal(1, memory.Memory.Span[4096]);
        Assert.Equal(Depth - 1, (await Task.WhenAll(next).WaitAsync(TimeSpan.FromSeconds(10))).Count(n => n == 4096));
        for (int b = Depth + 1; b < 2 * Depth; b++)
            Assert.Equal(b, memory.Memory.Span[b * 4096]);
        await Task.WhenAll(cancelled.Select(t => t.ContinueWith(_ => { }, TaskScheduler.Default))).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.All(cancelled, t => Assert.True(t.IsCanceled));
        await pool.DisposeAsync();
    }

    private static unsafe nint AddressOf(RingMemory memory)
    {
        using System.Buffers.MemoryHandle pin = memory.Pin();
        return (nint)pin.Pointer;
    }

    // ---- R3: a lease still out when the pool is disposed -------------------------------------------------

    // DisposeAsync freed the slab of every ring, and a lease still out pointed into freed memory: an access violation.
    [Fact]
    public async Task A_lease_still_out_when_its_pool_is_disposed_keeps_its_bytes_until_disposed()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 2, BufferSize = 4096 });
        RingFile file = RingFile.Open(NewBlockFile(8), FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
        IoLease lease = await file.ReadAsync(5 * 4096L, 4096);
        file.Dispose();
        await pool.DisposeAsync();

        Assert.False(pool.Rings[0].SlabFreed); // before the read below: freed, it would end the process
        for (int i = 0; i < 32; i++)
            GC.KeepAlive(new byte[1 << 20]); // other allocations, that could reuse freed memory
        Assert.Equal(5, lease.Span[0]);
        lease.Dispose();                     // the last one out frees the slab
        Assert.True(pool.Rings[0].SlabFreed);
    }
}

/// <summary>
/// A device that does not answer: a pipe nobody writes to (a named pipe on Windows, a FIFO on Linux), opened as a
/// <see cref="RingFile"/>. Its reads stay in flight until the test feeds it or closes it. Linux needs io_uring: the
/// fallback engine's pread fails on a pipe.
/// </summary>
internal sealed class HungDevice : IDisposable
{
    private readonly NamedPipeServerStream? _server;
    private readonly string? _fifo;
    private int _writer = -1;

    private HungDevice(RingFile file, NamedPipeServerStream? server, string? fifo, int writer)
    {
        File = file;
        _server = server;
        _fifo = fifo;
        _writer = writer;
    }

    public RingFile File { get; }

    /// <summary>Whether reads on a pipe stay in flight with this pool's engine.</summary>
    public static bool Works(RingPool pool) => OperatingSystem.IsWindows() || pool.Backend.StartsWith("io_uring", StringComparison.Ordinal);

    public static async Task<HungDevice> OpenAsync(RingPool pool, string dir)
    {
        if (OperatingSystem.IsWindows())
        {
            string name = "evariops-io-hung-" + Guid.NewGuid().ToString("N");
            // Synchronous: a write on an asynchronous pipe waits for a completion that a worker of the thread pool
            // delivers, and a test that starves the pool could not feed the device
            var server = new NamedPipeServerStream(name, PipeDirection.Out, 1, PipeTransmissionMode.Byte, PipeOptions.None);
            Task connected = server.WaitForConnectionAsync();
            RingFile file = RingFile.Open(@"\\.\pipe\" + name, FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
            await connected;
            return new HungDevice(file, server, null, -1);
        }

        string fifo = Path.Combine(dir, "hung-" + Guid.NewGuid().ToString("N"));
        if (mkfifo(fifo, 0x180 /* 0600 */) != 0)
            throw new IOException($"mkfifo failed: {Marshal.GetLastPInvokeError()}");
        int writer = open(fifo, 2 /* O_RDWR: never blocks on a FIFO */ | 0x80000 /* O_CLOEXEC */);
        if (writer < 0)
            throw new IOException($"open of the FIFO failed: {Marshal.GetLastPInvokeError()}");
        return new HungDevice(RingFile.Open(fifo, FileMode.Open, FileAccess.Read, buffered: true, pool: pool), null, fifo, writer);
    }

    /// <summary>Gives the device bytes: pending reads complete with them.</summary>
    public void Feed(int bytes)
    {
        byte[] data = new byte[bytes];
        if (_server is not null)
        {
            _server.Write(data);
            return;
        }

        unsafe
        {
            fixed (byte* p = data)
                write(_writer, (nint)p, (nuint)bytes);
        }
    }

    /// <summary>Breaks the device: pending reads fail (Windows) or end (Linux).</summary>
    public void Break()
    {
        _server?.Dispose();
        if (_writer >= 0)
        {
            close(_writer);
            _writer = -1;
        }
    }

    public void Dispose()
    {
        Break();
        File.Dispose();
        if (_fifo is not null)
            System.IO.File.Delete(_fifo);
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int mkfifo([MarshalAs(UnmanagedType.LPUTF8Str)] string path, uint mode);

    [DllImport("libc", SetLastError = true)]
    private static extern int open([MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags);

    [DllImport("libc", SetLastError = true)]
    private static extern nint write(int fd, nint buffer, nuint count);

    [DllImport("libc")]
    private static extern int close(int fd);
}
