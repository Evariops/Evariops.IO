using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Evariops.IO.Rings.Interop;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// What macOS does its own way (Interop/MacOS.cs). The rest of the suite runs there too, on the worker threads: these are the
/// calls whose mistakes it would not show.
/// </summary>
[Collection("Alone")]
[SupportedOSPlatform("macos14.4")] // built on Windows too, whose analyzer refuses the calls of Unix
public sealed class MacOSTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "evariops-io-macos-" + Guid.NewGuid().ToString("N"));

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

    [MacFact]
    public async Task The_rings_run_on_worker_threads_and_say_why()
    {
        Assert.True(RingPool.IsSupported);
        await using var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        Assert.Equal("threads (compatibility mode: macOS has no I/O ring)", pool.Backend);
        Assert.False(pool.TryCarryStreams()); // Kestrel keeps its sockets
    }

    // open is variadic: on Apple silicon the mode goes on the stack. Passed as an ordinary third argument, a new file had
    // whatever permissions the stack held.
    [MacFact]
    public void A_new_file_has_the_permissions_net_gives_its_own()
    {
        string ours = NewPath(), nets = NewPath();
        for (int i = 0; i < 20; i++) // the stack is not the same each time
        {
            RingFile.Open(ours, FileMode.CreateNew, FileAccess.ReadWrite).Dispose();
            File.WriteAllBytes(nets, []);
            Assert.Equal(File.GetUnixFileMode(nets), File.GetUnixFileMode(ours));
            File.Delete(ours);
            File.Delete(nets);
        }
    }

    // An unbuffered file that is cached all the same reads and writes well: only the cache can tell. (It does not tell how fcntl,
    // variadic too, is bound: any argument but 0 turns the cache off, what the stack holds included.)
    [MacFact]
    public async Task An_unbuffered_file_leaves_nothing_in_the_cache()
    {
        const int Size = 8 << 20;
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingMemory memory = RingMemory.Allocate(Size);
        memory.GetSpan().Fill(0x5A);
        var cached = new double[2];
        foreach (bool buffered in new[] { false, true })
        {
            string path = NewPath();
            using (RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite, buffered: buffered, pool: pool))
            {
                Assert.Equal(Size, await file.WriteAsync(0, memory.Memory));
                await file.FlushAsync();
                Assert.Equal(Size, await file.ReadAsync(0, memory.Memory));
            }

            cached[buffered ? 1 : 0] = ShareInCache(path, Size);
        }

        Assert.True(cached[1] > 0.5, $"precondition: {cached[1]:P0} of the buffered file is in the cache");
        Assert.True(cached[0] < 0.1, $"{cached[0]:P0} of the unbuffered file is in the cache");
    }

    private static unsafe double ShareInCache(string path, int size)
    {
        using var file = File.OpenHandle(path, access: FileAccess.ReadWrite); // mincore only tells who may write the file
        nint mapped = mmap(0, (nuint)size, 1 /* PROT_READ */, 1 /* MAP_SHARED */, (int)file.DangerousGetHandle(), 0);
        Assert.NotEqual(-1, mapped);
        try
        {
            var pages = new byte[size / Environment.SystemPageSize];
            fixed (byte* p = pages)
                Assert.Equal(0, mincore(mapped, (nuint)size, p));
            return pages.Count(p => (p & 1) != 0) / (double)pages.Length;
        }
        finally
        {
            _ = munmap(mapped, (nuint)size);
        }
    }

    // The errno of Linux and of macOS part at 35, and a few below: a cancellation taken for an error, a full quota for a lost flush
    [MacFact]
    public void Errors_have_the_numbers_of_the_system()
    {
        Assert.Equal((35, 37, 69, 89), (Posix.EAGAIN, Posix.EALREADY, Posix.EDQUOT, Posix.ECANCELED));
        Assert.Equal(Native.HRESULT_OPERATION_ABORTED, Posix.StatusFromErrno(MacOS.ECANCELED));
        Assert.Equal(Native.HRESULT_OPERATION_ABORTED, Posix.StatusFromErrno(Posix.EINTR));
        Assert.Contains("temporarily unavailable", new IoRingException(Posix.StatusFromErrno(MacOS.EAGAIN), 0).Message, StringComparison.Ordinal);

        Assert.Throws<FileNotFoundException>(() => RingFile.Open(NewPath()));
        Exception refused = Assert.Throws<UnauthorizedAccessException>(() => RingFile.Open(_dir, access: FileAccess.ReadWrite)).InnerException!;
        Assert.Contains("Is a directory", refused.Message, StringComparison.Ordinal);
    }

    // A file system without F_FULLFSYNC has fsync; any other failure is one
    [MacFact]
    public async Task A_flush_that_fails_is_not_hidden_by_a_weaker_one()
    {
        using (var file = File.OpenHandle(NewPath(), FileMode.CreateNew, FileAccess.ReadWrite))
            Assert.Equal(0, MacOS.FullSync((int)file.DangerousGetHandle()));
        Assert.Equal(-1, MacOS.FullSync(-1));
        Assert.Equal(9 /* EBADF */, Marshal.GetLastPInvokeError());

        // And a write that has to be durable fails with its flush, not only with itself
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        using RingFile durable = RingFile.Open(NewPath(), FileMode.CreateNew, FileAccess.ReadWrite, pool: pool);
        using RingMemory memory = RingMemory.Allocate(2 * 4096);
        await pool.Run(async () =>
        {
            for (int i = 0; i < 20; i++) // the last ones would be direct calls, which would hold the ring for the time of a flush
                Assert.Equal(4096, await durable.WriteAsync(i * 4096L, memory.Memory[..4096], writeThrough: true));
            await durable.FlushAsync();
        });
        Assert.Equal(2 * 4096, await durable.WriteGatherAsync(0, new[] { memory.Memory[4096..], memory.Memory[..4096] }, writeThrough: true));
        Assert.Equal(0, pool.GetStatistics().DirectOperations);
    }

    [MacFact]
    public unsafe void A_thread_waits_on_an_address_until_it_changes_is_woken_or_runs_out_of_time()
    {
        int* word = (int*)NativeMemory.AlignedAlloc(64, 64);
        try
        {
            *word = -1; // every bit of the value counts, and none beyond it
            word[1] = 7;
            nint address = (nint)word;
            var clock = Stopwatch.StartNew();
            Posix.FutexWait(address, 0);                    // it holds something else: no wait
            Posix.FutexWait(address, -1, 0);                // no time: no wait
            Assert.True(clock.ElapsedMilliseconds < 1000, $"{clock.ElapsedMilliseconds} ms for nothing");
            clock.Restart();
            Posix.FutexWait(address, -1, 50_000_000);
            Assert.InRange(clock.ElapsedMilliseconds, 45, 5000);
            Posix.FutexWake(address, 1);                    // nobody: it returns

            foreach (int sleepers in new[] { 1, 3, 20 })    // one by one, and all at once
            {
                *word = -1;
                int woken = 0;
                Thread[] threads = [.. Enumerable.Range(0, sleepers).Select(_ => new Thread(() =>
                {
                    while (Volatile.Read(ref *(int*)address) == -1)
                        Posix.FutexWait(address, -1);
                    Interlocked.Increment(ref woken);
                }))];
                Array.ForEach(threads, t => t.Start());
                Thread.Sleep(50);
                Assert.Equal(0, Volatile.Read(ref woken));
                Volatile.Write(ref *word, 0);
                Posix.FutexWake(address, sleepers);
                Assert.All(threads, t => Assert.True(t.Join(Eventually.Guard), $"{sleepers - woken} of {sleepers} threads still sleep"));
            }
        }
        finally
        {
            NativeMemory.AlignedFree(word);
        }
    }

    [MacFact]
    public void The_processor_time_of_a_thread_is_the_time_it_ran()
    {
        int thread = 0;
        using var asked = new ManualResetEventSlim();
        using var done = new ManualResetEventSlim();
        var worker = new Thread(() =>
        {
            Volatile.Write(ref thread, MacOS.CurrentThread());
            var clock = Stopwatch.StartNew();
            while (clock.ElapsedMilliseconds < 200)
                Thread.SpinWait(100);
            asked.Set();
            done.Wait();
        });
        worker.Start();
        Assert.True(asked.Wait(Eventually.Guard));
        long ran = MacOS.CpuNanoseconds(thread);
        Thread.Sleep(100);
        long later = MacOS.CpuNanoseconds(thread);
        done.Set();
        worker.Join();
        Assert.InRange(ran, 20_000_000, 400_000_000);              // a busy machine may have kept it waiting
        Assert.InRange(later - ran, 0, 50_000_000);                // it slept
    }

    [DllImport("libc", SetLastError = true)]
    private static extern nint mmap(nint address, nuint length, int prot, int flags, int fd, long offset);

    [DllImport("libc")]
    private static extern int munmap(nint address, nuint length);

    [DllImport("libc", SetLastError = true)]
    private static extern unsafe int mincore(nint address, nuint length, byte* pages);
}
