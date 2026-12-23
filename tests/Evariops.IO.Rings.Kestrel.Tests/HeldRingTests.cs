using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Http;
using static Evariops.IO.Rings.Kestrel.Tests.Served;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>An application that blocks: its own requests wait for it, and those of the others hardly do.</summary>
public class HeldRingTests
{
    // Without the thread pool's part, each of the fifteen requests that block would hold the other connection of the ring for
    // 100 ms. One does, or two; the rest of the margin is for a machine that has other things to do
    [RingsFact]
    public async Task Code_that_blocks_is_served_by_the_thread_pool_after_its_first_time()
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

    // Kestrel's code runs on the ring without its synchronization context: what an async method awaits there never needs the
    // ring to go on, so a thread of the ring that waits for that method gets its answer
    [RingsFact]
    public async Task Code_that_blocks_on_an_async_method_does_not_deadlock()
    {
        static async Task<int> Later()
        {
            await Task.Delay(5);
            await Task.Yield();
            return 42;
        }

        await using Served server = await Start(context => context.Response.WriteAsync($"{Later().Result}"));
        using Socket client = await server.Connect();
        for (int i = 0; i < 20; i++)
        {
            await client.Get();
            Assert.Equal("42", Encoding.ASCII.GetString((await client.Answer()).Body));
        }
    }

    // A file read by the pool that carries the connections completes on the ring that serves the request: blocking on it
    // there is the one wait that could never end, and the pool refuses it with an exception, as for any code of a ring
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
                Assert.Null(SynchronizationContext.Current);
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

    // Code of the ring's own (RingPool.Run) that awaits its ring with ConfigureAwait(false) goes on in the ring's context. A
    // request did too: what it awaited next had to come back to the ring, and a wait for that there never ended
    [RingsFact]
    public async Task A_request_that_awaits_a_file_without_a_context_goes_on_without_one()
    {
        static async Task<int> Later()
        {
            await Task.Delay(1);
            return 42;
        }

        string path = Path.Combine(AppContext.BaseDirectory, $"bare-{Guid.NewGuid():n}.bin");
        await File.WriteAllBytesAsync(path, new byte[4096]);
        var pool = new RingPool(new RingPoolOptions { Rings = 1 });
        try
        {
            using RingFile file = RingFile.Open(path, FileMode.Open, FileAccess.Read, buffered: true, pool: pool);
            int stayed = 0; // in a row
            string? seen = null;
            await using Served server = await Start(async context =>
            {
                bool began = RingThread.Current is not null;
                await file.ReadAsync(0, new byte[4096]).ConfigureAwait(false);
                seen ??= SynchronizationContext.Current?.ToString();
                stayed = began && RingThread.Current is not null ? stayed + 1 : 0;
                int answer = seen is null && stayed == 3 ? Later().Result : 42; // once: it holds the ring, which then serves on the thread pool
                await context.Response.WriteAsync($"{answer}").ConfigureAwait(false);
            }, pool: pool);
            using Socket client = await server.Connect();
            long start = Stopwatch.GetTimestamp();
            for (int longest = 0; longest < 3; longest = Math.Max(longest, stayed))
            {
                Assert.True(Stopwatch.GetElapsedTime(start) < Guard, "The ring never serves three requests in a row");
                await client.Get();
                string answer = Encoding.ASCII.GetString((await client.Answer()).Body);
                Assert.Null(seen);
                Assert.Equal("42", answer);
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
