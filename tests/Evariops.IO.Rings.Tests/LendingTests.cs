using System.Buffers;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// The memory that the library lends (a lease, a block of a scan) goes from one caller to the next. Whatever a caller does with it, no byte of one gets to
/// another: memory kept too long throws, and memory that an operation holds is lent to nobody else.
/// </summary>
public sealed class LendingTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("evariops-io-lending-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    /// <summary>Block i is full of the byte i + 1.</summary>
    private RingFile Open(RingPool pool, int blocks)
    {
        string path = Path.Combine(_dir, Guid.NewGuid().ToString("N"));
        File.WriteAllBytes(path, [.. Enumerable.Range(0, blocks * 4096).Select(static i => (byte)(i / 4096 + 1))]);
        return RingFile.Open(path, FileMode.Open, FileAccess.ReadWrite, buffered: true, pool: pool);
    }

    private static RingPool Pool(int buffers = 2) => new(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = buffers, BufferSize = 4096 });

    [Fact]
    public async Task The_memory_of_a_lease_that_is_kept_throws()
    {
        await using RingPool pool = Pool(buffers: 1);
        using RingFile file = Open(pool, 4);
        IoLease lease = await file.ReadAsync(0, 4096);
        Memory<byte> kept = lease.Memory, part = kept[100..200];
        Assert.Equal(1, part.Span[0]);
        lease.Dispose();
        using IoLease next = await file.ReadAsync(4096, 4096); // the same buffer, for another
        Assert.Equal(2, next.Span[0]);
        Assert.Throws<ObjectDisposedException>(() => kept.Span[0]);
        Assert.Throws<ObjectDisposedException>(() => part.Pin());
        Assert.Throws<ObjectDisposedException>(() => { _ = file.WriteAsync(0, kept); });
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await File.WriteAllBytesAsync(Path.Combine(_dir, "stolen"), kept));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_buffer_that_an_operation_holds_goes_to_nobody_else(bool onRing)
    {
        await using RingPool pool = Pool(buffers: 2);
        using RingFile file = Open(pool, 8);
        async ValueTask Holds()
        {
            IoLease lease = await file.ReadAsync(0, 4096);
            MemoryHandle first = lease.Memory.Pin(), second = lease.Memory.Pin(); // two operations that nobody awaited
            nint address = Address(first);
            lease.Dispose();
            for (int i = 1; i < 6; i++)
            {
                using IoLease other = await file.ReadAsync(i * 4096L, 4096); // there is one buffer left
                Assert.NotEqual(address, AddressOf(other));
                Assert.Equal((i + 1, 1), (other.Span[0], Read(address)));
            }

            first.Dispose();
            using (IoLease one = await file.ReadAsync(4096, 4096))
                Assert.NotEqual(address, AddressOf(one)); // the second holds it still
            second.Dispose();
            using IoLease a = await file.ReadAsync(4096, 4096), b = await file.ReadAsync(8192, 4096); // both, now
            Assert.Contains(address, new[] { AddressOf(a), AddressOf(b) });
        }

        if (onRing)
            await pool.Run(Holds);
        else
            await Holds();
    }

    private static unsafe nint Address(MemoryHandle pin) => (nint)pin.Pointer;

    private static unsafe byte Read(nint address) => *(byte*)address;

    private static nint AddressOf(IoLease lease)
    {
        using MemoryHandle pin = lease.Memory.Pin();
        return Address(pin);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task A_block_that_is_kept_throws_and_one_that_is_held_keeps_its_bytes(bool onRing, bool scan)
    {
        await using RingPool pool = Pool(buffers: 2);
        using RingFile file = Open(pool, 64);
        async ValueTask Keeps()
        {
            var kept = new List<(IoBlock Block, ReadOnlyMemory<byte> Memory)>();
            var held = new List<(MemoryHandle Pin, byte First)>();
            long[] offsets = [.. Enumerable.Range(0, 64).Select(static i => i * 4096L)];
            await foreach (IoBlock block in scan ? file.ScanAsync(0, 64 * 4096, chunkSize: 4096) : file.ReadManyAsync(offsets, 4096))
            {
                // Off the ring, the last one is its consumer's until the ring takes it back: its bytes until then, and never another's. The ring may take it back between the span and its first
                // byte, which a span cannot tell: what was read counts if the block is still lent afterwards
                foreach ((IoBlock before, ReadOnlyMemory<byte> memory) in kept)
                {
                    int own = (int)(before.Offset / 4096 + 1);
                    Assert.Contains(Seen(() => before.Span[0], () => _ = before.Span), new int?[] { null, own });
                    Assert.Contains(Seen(() => memory.Span[0], () => _ = memory.Span), new int?[] { null, own });
                }

                Assert.Equal(block.Offset / 4096 + 1, block.Span[0]);
                kept.Add((block, block.Memory));
                if (block.Offset % (5 * 4096) == 0)
                    held.Add((block.Memory.Pin(), block.Span[0]));
            }

            Assert.Equal((64, 13), (kept.Count, held.Count));
            Assert.All(kept, static k =>
            {
                Assert.Throws<ObjectDisposedException>(() => k.Block.Span[0]);
                Assert.Throws<ObjectDisposedException>(() => k.Block.Memory);
                Assert.Throws<ObjectDisposedException>(() => k.Memory.Span[0]);
                Assert.Throws<ObjectDisposedException>(() => k.Memory.Pin());
            });
            for (int i = 0; i < 2; i++) // others, with the windows of before
            {
                await foreach (IoBlock block in file.ScanAsync(0, 64 * 4096, chunkSize: 4096))
                    Assert.Equal(block.Offset / 4096 + 1, block.Span[0]);
            }

            Assert.All(held, static h => Assert.Equal(h.First, Read(Address(h.Pin))));
            Assert.Equal(held.Count, held.Select(static h => Address(h.Pin)).Distinct().Count());
            held.ForEach(static h => h.Pin.Dispose());
        }

        if (onRing)
            await pool.Run(Keeps);
        else
            await Keeps();
    }

    /// <summary>What it reads, or null when it is refused: then, or once it is read.</summary>
    private static int? Seen(Func<byte> read, Action isLent)
    {
        try
        {
            byte seen = read();
            Interlocked.MemoryBarrier(); // read before the lending is looked at again
            isLent();
            return seen;
        }
        catch (ObjectDisposedException)
        {
            return null;
        }
    }

    /// <summary>What is held once its window is gone goes back to the system as it is let go, and is counted.</summary>
    [Fact]
    public async Task What_is_held_is_freed_once_it_is_let_go()
    {
        var pool = new RingPool(new RingPoolOptions { Rings = 1, Buffers = 2, BufferSize = 4096 });
        RingFile file = Open(pool, 64);
        long slab = pool.NativeBytes;
        MemoryHandle block = default;
        await foreach (IoBlock one in file.ScanAsync(0, 8 * 4096, chunkSize: 4096))
        {
            if (one.Index == 0)
                block = one.Memory.Pin();
        }

        IoLease lease = await file.ReadAsync(0, 4096);
        MemoryHandle buffer = lease.Memory.Pin();
        lease.Dispose();
        file.Dispose();
        await pool.DisposeAsync();
        Assert.False(pool.Rings[0].SlabFreed);
        Assert.Equal((1, 1), (Read(Address(block)), Read(Address(buffer))));
        buffer.Dispose();
        Assert.True(pool.Rings[0].SlabFreed);
        long before = pool.NativeBytes;
        block.Dispose();
        Assert.Equal((4096, 0), (before - pool.NativeBytes, pool.NativeBytes));
        Assert.True(slab > 0);
    }

    /// <summary>Threads that pin and let go while the lending ends: whoever is told that nobody holds it is one, each time.</summary>
    [Fact]
    public void One_of_those_that_let_go_gives_it_back()
    {
        const int Rounds = 20_000, Threads = 4;
        int state = 0, free = 1, given = 0, wrong = 0;
        using var barrier = new Barrier(Threads + 1);
        var threads = Enumerable.Range(0, Threads).Select(_ => new Thread(() =>
        {
            for (int round = 0; round < Rounds; round++)
            {
                barrier.SignalAndWait();
                int generation = Lending.Generation(Volatile.Read(ref state));
                if (Lending.TryPin(ref state, generation, (1 << 20) - 1))
                {
                    if (Volatile.Read(ref free) != 0)
                        Interlocked.Increment(ref wrong);
                    if (Lending.Unpin(ref state, out bool _))
                        GivenBack();
                }

                barrier.SignalAndWait();
            }
        })).ToArray();
        void GivenBack()
        {
            Interlocked.Increment(ref given);
            if (Interlocked.Exchange(ref free, 1) != 0)
                Interlocked.Increment(ref wrong);
        }

        Array.ForEach(threads, static t => t.Start());
        for (int round = 0; round < Rounds; round++)
        {
            Volatile.Write(ref free, 0);
            int generation = Lending.Begin(ref state);
            barrier.SignalAndWait();
            Assert.True(Lending.TryEnd(ref state, generation, (1 << 20) - 1, out bool isFree, out _));
            if (isFree)
                GivenBack();
            barrier.SignalAndWait();
            Assert.False(Lending.IsHeld(state));
            Assert.False(Lending.TryEnd(ref state, generation, (1 << 20) - 1, out _, out _));
        }

        Array.ForEach(threads, static t => t.Join());
        Assert.Equal((Rounds, 0), (given, wrong));
    }

    [Fact]
    public async Task The_memory_of_a_writer_throws_once_it_is_disposed_and_a_writer_that_is_forgotten_gives_its_own_back()
    {
        await using RingPool pool = Pool();
        using RingFile file = Open(pool, 1);
        Memory<byte> kept;
        await using (RingWriter writer = file.CreateWriter())
        {
            kept = writer.GetMemory();
            kept.Span[0] = 9;
            writer.Advance(1);
        }

        Assert.Throws<ObjectDisposedException>(() => kept.Span[0]);
        Assert.Throws<ObjectDisposedException>(() => kept.Pin());
        long before = pool.NativeBytes;
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
        void Forget() => file.CreateWriter();
        Forget();
        Assert.True(pool.NativeBytes >= before + (8 << 20));
        for (int i = 0; i < 100 && pool.NativeBytes != before; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(10);
        }

        Assert.Equal(before, pool.NativeBytes);
    }
}
