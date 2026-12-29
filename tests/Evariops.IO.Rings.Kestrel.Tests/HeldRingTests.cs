using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Http;
using static Evariops.IO.Rings.Kestrel.Tests.Served;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>
/// Tests that measure what others wait for on the thread pool, which the whole process shares: beside a class that hands it
/// hundreds of pieces of work, they would measure that class.
/// </summary>
[CollectionDefinition("Alone", DisableParallelization = true)]
public sealed class AloneCollection;

/// <summary>An application that blocks: its own requests wait for it, and those of the others hardly do.</summary>
[Collection("Alone")]
public class HeldRingTests
{
    // Without the thread pool's part, each of the fifteen requests that block would hold the other connection of the ring for
    // 100 ms. One does, or two; the rest of the margin is for a machine that has other things to do
    [RingsFact]
    public async Task Code_that_blocks_is_served_by_the_thread_pool_after_its_first_time()
    {
        // One that blocks and one that serves the other connection. The pool has as many as the machine has processors, and makes one more only
        // after a while: by itself, on two processors, this test failed each time
        ThreadPool.GetMinThreads(out int workers, out int others);
        ThreadPool.SetMinThreads(Math.Max(workers, 4), others);
        try
        {
            await ServeBesideCodeThatBlocks();
        }
        finally
        {
            ThreadPool.SetMinThreads(workers, others);
        }
    }

    private static async Task ServeBesideCodeThatBlocks()
    {
        await using Served server = await Start(async context =>
        {
            if (context.Request.Path == "/block")
                Thread.Sleep(100);
            await context.Response.WriteAsync("ok");
        }, pool: new RingPool(new RingPoolOptions { Rings = 1 }));
        using Socket slow = await server.Connect(), quick = await server.Connect();
        await quick.Get();
        await quick.Answer();
        bool done = false;
        Task blocking = Task.Run(async () =>
        {
            for (int i = 0; i < 15; i++)
            {
                await slow.Get("/block");
                await slow.Answer();
            }

            Volatile.Write(ref done, true);
        });
        int late = 0, all = 0;
        while (!Volatile.Read(ref done))
        {
            long start = Stopwatch.GetTimestamp();
            await quick.Get();
            await quick.Answer();
            all++;
            if (Stopwatch.GetElapsedTime(start).TotalMilliseconds > 60)
                late++;
        }

        await blocking;
        Assert.True(all > 100 && late <= 7, $"{late} of {all} requests waited for the one that blocks");
        Assert.InRange(server.Pool.CodeRings.Sum(r => r.StreamHolds), 1, 3);
    }

    // One hold of a few milliseconds in a while is seldom the code's: a collection, a host that takes the processor back. It
    // sent the requests of the whole ring to the thread pool for a hundred times as long: a sixth of the time under a load
    // that allocates. The machine of a test may add holds of its own: one try of ten has to show it
    [RingsFact]
    public async Task Code_that_holds_its_ring_once_in_a_while_stays_there()
    {
        await using Served server = await Start(WhereItRuns, pool: new RingPool(new RingPoolOptions { Rings = 1 }));
        using Socket client = await server.Connect();
        for (int i = 0; i < 10; i++)
        {
            await Task.Delay(1000); // the credit is whole again
            if (await Ask(client, "/hold") && await Ask(client, "/"))
                return;
        }

        Assert.Fail("After each hold of 3 ms, the thread pool served the next request");
    }

    // And code that does so at each request is sent there: past the credit, each hold on the ring sends the next ones away for
    // 300 ms. Counted over all of them, for a machine that stops for that long lets one more in
    [RingsFact]
    public async Task Code_that_holds_its_ring_each_time_goes_to_the_thread_pool()
    {
        await using Served server = await Start(WhereItRuns, pool: new RingPool(new RingPoolOptions { Rings = 1 }));
        using Socket client = await server.Connect();
        await Ask(client, "/");
        int onRing = 0;
        for (int i = 0; i < 40; i++) // 120 ms, where 10 are allowed
            onRing += await Ask(client, "/hold") ? 1 : 0;
        Assert.InRange(onRing, 0, 20);
    }

    private static Task WhereItRuns(HttpContext context)
    {
        bool onRing = RingThread.Current is not null;
        if (context.Request.Path == "/hold")
            Thread.Sleep(3);
        return context.Response.WriteAsync(onRing ? "ring" : "pool");
    }

    private static async Task<bool> Ask(Socket client, string path)
    {
        await client.Get(path);
        (_, byte[] body) = await client.Answer();
        return Encoding.ASCII.GetString(body) == "ring";
    }

    // A file read by the pool that carries the connections completes on the ring that serves the request, without a hop
    [RingsFact]
    public async Task Files_of_the_same_pool_are_read_by_the_ring_that_serves_the_request()
    {
        string path = Path.Combine(AppContext.BaseDirectory, $"served-{Guid.NewGuid():n}.bin");
        byte[] content = Wire.Bytes(300_000);
        await File.WriteAllBytesAsync(path, content);
        var pool = new RingPool(new RingPoolOptions { Rings = 2 });
        try
        {
            using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
            int stayed = 0; // in a row
            await using Served server = await Start(async context =>
            {
                RingThread? ring = RingThread.Current;
                var buffer = new byte[content.Length];
                int read = await file.ReadAsync(0, buffer);
                stayed = ring is not null && RingThread.Current == ring ? stayed + 1 : 0;
                context.Response.ContentLength = read;
                await context.Response.Body.WriteAsync(buffer.AsMemory(0, read));
            }, pool: pool);
            using Socket client = await server.Connect();
            long start = Stopwatch.GetTimestamp();
            while (stayed < 10) // the first ones compile the code they run, which may hold the ring: the thread pool then serves for a while
            {
                Assert.True(Stopwatch.GetElapsedTime(start) < Guard, "The ring never serves ten requests in a row");
                await client.Get();
                (string head, byte[] body) = await client.Answer();
                Assert.True(head.StartsWith("HTTP/1.1 200", StringComparison.Ordinal), head + server.Log);
                Wire.Same(content, body);
            }
        }
        finally
        {
            File.Delete(path);
        }
    }

    // A ring reads and flushes by plain calls for code that is alone there and does one operation after the other: it would
    // wait for the device anyway. With connections, what the others wrote would wait for the device too
    [RingsFact]
    public async Task A_ring_with_connections_never_waits_for_a_device_in_a_call()
    {
        string path = Path.Combine(AppContext.BaseDirectory, $"flushed-{Guid.NewGuid():n}.bin");
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        try
        {
            using RingFile file = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, buffered: true, pool: pool);
            await using Served server = await Start(async context =>
            {
                for (int i = 0; i < 50; i++)
                {
                    await file.WriteAsync(i * 4096, new byte[4096]);
                    await file.ReadAsync(i * 4096, new byte[4096]);
                }

                await context.Response.WriteAsync("ok");
            }, pool: pool);
            using Socket one = await server.Connect(), other = await server.Connect();
            await other.Get();
            await other.Answer();
            RingThread ring = pool.CodeRings.Single();
            long before = ring.DirectOps;
            for (int i = 0; i < 10; i++)
            {
                await one.Get();
                await one.Answer();
            }

            Assert.Equal(before, ring.DirectOps);
        }
        finally
        {
            File.Delete(path);
        }
    }
}
