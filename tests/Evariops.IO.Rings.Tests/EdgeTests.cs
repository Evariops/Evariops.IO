using System.IO.Pipes;
using System.Runtime.InteropServices;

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

    // ---- R1: a file closed with an operation not handed to the kernel yet ------------------------------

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

        Assert.Equal(4096, written);
        Assert.Equal(0xAA, File.ReadAllBytes(target)[4096]); // the write reached its file
        foreach (string other in others)
            Assert.Equal(1, File.ReadAllBytes(other)[4096]);  // and no other one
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
            var server = new NamedPipeServerStream(name, PipeDirection.Out, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);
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
