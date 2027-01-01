using System.Runtime.CompilerServices;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>The memory that waits to be used again (BlockStock): as little as serves, whatever the threads, and none for long.</summary>
[Collection("Alone")] // the stock is everybody's: those that run beside keep some of its blocks
public sealed class BlockStockTests
{
    // Each thread that had served once kept a set of its own, 460 KB, for as long as it lived
    [RingsFact]
    public void Threads_that_serve_one_after_the_other_use_the_same_blocks()
    {
        const int Threads = 100;
        using var over = new ManualResetEventSlim();
        var seen = new HashSet<nint>();
        Thread[] threads = [.. Enumerable.Range(0, Threads).Select(_ => new Thread(() =>
        {
            Block block = Block.Rent(Block.Large);
            lock (seen)
            {
                seen.Add(block.Address);
                block.Return();
                Monitor.PulseAll(seen);
            }

            over.Wait(); // it lives on, as a worker of the thread pool does
        }, 256 * 1024))];
        foreach (Thread thread in threads)
        {
            lock (seen)
            {
                thread.Start();
                Monitor.Wait(seen);
            }
        }

        over.Set();
        Array.ForEach(threads, t => t.Join());
        Assert.InRange(seen.Count, 1, Threads / 2); // the tests that run beside this one take some
    }

    [RingsFact]
    public async Task What_nobody_used_for_a_while_goes_to_the_collector()
    {
        WeakReference block = await Task.Run(UsedOnce);
        bool gone = false;
        for (int i = 0; i < 100 && !gone; i++) // a thread that rents at that moment has them in its hands
        {
            BlockStock.Trim(calm: -1000);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            gone = !block.IsAlive;
            await Task.Delay(10);
        }

        Assert.True(gone, "kept for good");

        [MethodImpl(MethodImplOptions.NoInlining)]
        static WeakReference UsedOnce()
        {
            Block block = Block.Rent(Block.Medium);
            block.Return();
            return new WeakReference(block);
        }
    }

    /// <summary>What a rush left on the shelves that all share stays while they serve, and goes once nobody came for a while.</summary>
    [RingsFact]
    public void What_a_rush_left_stays_while_it_serves_and_goes_after()
    {
        const int Rush = 200, OfOneProcessor = 16; // which keeps that many beside the shelves
        BlockStock.Trim(calm: -1000); // what other tests left
        Thread.Sleep(1_100);
        WeakReference[] blocks = Used();
        AssertKept(); // they came to the shelves just now
        Thread.Sleep(1_100);
        WhileSomeServe(AssertKept); // some left them just now
        for (int i = 0; i < 100 && blocks.Any(static b => b.IsAlive); i++, Thread.Sleep(10))
        {
            BlockStock.Trim(calm: -1000);
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        Assert.DoesNotContain(blocks, static b => b.IsAlive);

        void AssertKept()
        {
            BlockStock.Trim(calm: 1_000);
            GC.Collect();
            Assert.InRange(blocks.Count(static b => b.IsAlive), Rush / 2, Rush); // the tests that run beside this one take some
        }

        [MethodImpl(MethodImplOptions.NoInlining)] // what it holds is on no stack once it returned
        static void WhileSomeServe(Action then)
        {
            Block[] taken = [.. Enumerable.Range(0, 3 * OfOneProcessor).Select(static _ => Block.Rent(Block.Medium))];
            then();
            Array.ForEach(taken, static b => b.Return());
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        static WeakReference[] Used()
        {
            Block[] rush = [.. Enumerable.Range(0, Rush).Select(_ => Block.Rent(Block.Medium))];
            Array.ForEach(rush, static b => b.Return());
            return [.. rush.Select(static b => new WeakReference(b))];
        }
    }

    // Each was a new one: 454 full collections for 5,000 answers of 300 KB
    [RingsTheory]
    [InlineData(Block.Large + 1, 2 * Block.Large)]
    [InlineData(2 * Block.Large, 2 * Block.Large)]
    [InlineData(2 * Block.Large + 1, 4 * Block.Large)]
    [InlineData(300_000, 512 * 1024)]
    [InlineData(1 << 20, 1 << 20)]
    public void The_memory_of_a_whole_answer_is_used_again(int asked, int capacity)
    {
        var seen = new HashSet<nint>();
        for (int i = 0; i < 100; i++)
        {
            Block block = Block.Rent(asked);
            Assert.Equal(capacity, block.Capacity);
            Assert.Equal(capacity, block.Left);
            seen.Add(block.Address);
            block.Written = asked;
            block.Return();
        }

        Assert.Single(seen);
    }

    /// <summary>As much as a few answers at once need, and none of it for long.</summary>
    [RingsFact]
    public void What_is_kept_of_such_memory_is_bounded_and_goes_once_nobody_comes()
    {
        WeakReference[] blocks = Used(60, 1 << 20);
        GC.Collect();
        Assert.InRange(blocks.Count(static b => b.IsAlive), 1, 16);
        Assert.DoesNotContain(Used(3, (1 << 20) + 1), static b => Collected(b));
        for (int i = 0; i < 100 && blocks.Any(static b => b.IsAlive); i++, Thread.Sleep(10))
        {
            BlockStock.Trim(calm: -1000);
            GC.Collect();
        }

        Assert.DoesNotContain(blocks, static b => b.IsAlive);

        static bool Collected(WeakReference block)
        {
            GC.Collect();
            return block.IsAlive;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        static WeakReference[] Used(int count, int size)
        {
            Block[] rented = [.. Enumerable.Range(0, count).Select(_ => Block.Rent(size))];
            Array.ForEach(rented, static b => b.Return());
            return [.. rented.Select(static b => new WeakReference(b))];
        }
    }

    // Each piece of a file that was sent, and each piece of memory of the application, had an object made for it
    [RingsFact]
    public void Pieces_sent_one_after_the_other_use_the_same_blocks()
    {
        string path = Path.GetTempFileName();
        try
        {
            SafeFileHandle file = File.OpenHandle(path);
            var seen = new HashSet<Block>(ReferenceEqualityComparer.Instance);
            for (int i = 0; i < 1000; i++)
            {
                Block piece = Block.OfFile(file, position: i, length: 10);
                Assert.True(piece is { IsFile: true, IsWritten: true, Lent: null, Capacity: 10 });
                Assert.Equal(i, piece.Position);
                seen.Add(piece);
                piece.Return();
                var memory = new LentMemory();
                Block lent = Block.OfMemory(memory, address: 4096 + i, length: 20);
                Assert.True(lent is { IsFile: false, IsWritten: true, Capacity: 20 });
                Assert.Equal(4096 + i, lent.Address);
                Assert.Same(memory, lent.Lent);
                seen.Add(lent);
                Assert.False(memory.IsBack);
                lent.Return();
                Assert.True(memory.IsBack);
            }

            Assert.InRange(seen.Count, 1, 1000); // of 2,000 pieces; the tests that run beside this one take some
            Block last = Block.OfFile(file, 0, 1);
            file.Dispose();
            Assert.False(file.IsClosed && Closed(last), "closed while a piece of it waited to be sent");
            last.Return();
            Assert.Throws<ObjectDisposedException>(() => Block.OfFile(file, 0, 1));
        }
        finally
        {
            File.Delete(path);
        }

        static bool Closed(Block piece) => !File.Exists($"/proc/self/fd/{piece.Descriptor}");
    }

    [RingsFact]
    public async Task A_block_is_never_in_two_hands()
    {
        var hands = new ConditionalWeakTable<Block, StrongBox<int>>();
        int shared = 0;
        await Task.WhenAll(Enumerable.Range(0, 2 * Environment.ProcessorCount).Select(n => Task.Factory.StartNew(() =>
        {
            var random = new Random(n);
            var mine = new Stack<Block>();
            for (int i = 0; i < 20_000; i++)
            {
                if (mine.Count == 0 || (mine.Count < 40 && random.Next(2) == 0))
                {
                    int kind = random.Next(4);
                    Block block = kind == 3 ? Block.OfMemory(new LentMemory(), 4096, 1) : Block.Rent(kind switch { 0 => Block.Small, 1 => Block.Medium, _ => Block.Large });
                    if (Interlocked.Increment(ref hands.GetOrCreateValue(block).Value) != 1)
                        Interlocked.Increment(ref shared);
                    mine.Push(block);
                }
                else
                {
                    Block block = mine.Pop();
                    Interlocked.Decrement(ref hands.GetOrCreateValue(block).Value);
                    block.Return();
                }

                if (i % 5000 == 0)
                    BlockStock.Trim(calm: -1000);
            }

            while (mine.TryPop(out Block? block))
            {
                Interlocked.Decrement(ref hands.GetOrCreateValue(block).Value);
                block.Return();
            }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default))); // threads of their own: the tests beside this one need those of the pool
        Assert.Equal(0, shared);
    }
}
