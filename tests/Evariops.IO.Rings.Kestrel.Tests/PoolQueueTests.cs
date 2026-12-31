using System.Diagnostics;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using Microsoft.AspNetCore.Http;
using static Evariops.IO.Rings.Kestrel.Tests.RequestTests;
using static Evariops.IO.Rings.Kestrel.Tests.Served;

namespace Evariops.IO.Rings.Kestrel.Tests;

/// <summary>A ring whose code waits for the lock of the thread pool's queue.</summary>
[Collection("Alone")] // the thread pool is everybody's
public class PoolQueueTests
{
    // The thread pool's queue has a lock, for when it grows. A request that queues work waited for it, and what the ring served meanwhile, on the same thread, had to queue
    // as well: the lock came back, and the ring slept for good. It takes a pool whose threads are all busy, and that the owner of the lock is stopped for a millisecond
    [RingsFact]
    public Task A_request_that_waits_for_the_queue_of_the_thread_pool_does_not_stop_its_ring() => Retry(async () =>
    {
        const BindingFlags Hidden = BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static;
        object work = typeof(ThreadPool).GetField("s_workQueue", Hidden)!.GetValue(null)!, queue = work.GetType().GetField("workItems", Hidden)!.GetValue(work)!;
        object grows = queue.GetType().GetField("_crossSegmentLock", Hidden)!.GetValue(queue)!;
        using var held = new ManualResetEventSlim();
        using var free = new ManualResetEventSlim();
        ThreadPool.GetMinThreads(out int least, out int leastIo);
        ThreadPool.GetMaxThreads(out int most, out int mostIo);
        int threads = Math.Max(Environment.ProcessorCount, 4); // what runs the tests keeps two of them: with no other, on two processors, nobody was left to answer
        bool onRing = false;
        (Served server, Socket quick, Socket blocked) = await StartWarm(context =>
        {
            onRing = RingThread.Current is not null;
            if (!onRing)
                return context.Response.WriteAsync("elsewhere");
            int busy = 0;
            for (int i = 0; i < threads; i++)
            {
                ThreadPool.UnsafeQueueUserWorkItem(_ =>
                {
                    Interlocked.Increment(ref busy);
                    free.Wait(Guard);
                }, null);
            }

            for (int seen = -1; seen != Volatile.Read(ref busy); Thread.Sleep(50)) // until no thread is left to take one, and make room
                seen = Volatile.Read(ref busy);
            var holder = new Thread(() =>
            {
                lock (grows)
                {
                    held.Set();
                    free.Wait(Guard);
                }
            });
            holder.Start();
            held.Wait(Guard);
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < 1_000_000 && Stopwatch.GetElapsedTime(start) < TimeSpan.FromMilliseconds(100); i++)
                ThreadPool.UnsafeQueueUserWorkItem(static _ => { }, null); // until there is no room
            return context.Response.WriteAsync("queued");
        });
        await using (server)
        using (quick)
        using (blocked)
        {
            // Threads of their own from here on: the pool has none left
            ThreadPool.SetMinThreads(threads, leastIo);
            ThreadPool.SetMaxThreads(threads, mostIo);
            try
            {
                string? answer = null, other = null;
                var asks = new Thread(() =>
                {
                    blocked.Send("GET /block HTTP/1.1\r\nHost: a\r\n\r\n"u8);
                    if (held.Wait(TimeSpan.FromSeconds(5)))
                    {
                        Thread.Sleep(150);
                        quick.Send("GET / HTTP/1.1\r\nHost: a\r\n\r\n"u8); // the ring receives it from inside the wait, and gives it to the pool
                        Thread.Sleep(100);
                        free.Set();
                        other = ReceiveOnce(quick);
                    }

                    answer = ReceiveOnce(blocked);
                });
                asks.Start();
                Assert.True(asks.Join(Guard), "The ring never answered");
                Assert.Contains(onRing ? "queued" : "elsewhere", answer, StringComparison.Ordinal);
                if (onRing)
                    Assert.StartsWith("HTTP/1.1 200", other, StringComparison.Ordinal);
                return onRing;
            }
            finally
            {
                free.Set();
                ThreadPool.SetMaxThreads(most, mostIo);
                ThreadPool.SetMinThreads(least, leastIo);
            }
        }

        static string ReceiveOnce(Socket socket)
        {
            socket.ReceiveTimeout = 10_000;
            var bytes = new byte[4096];
            try
            {
                return Encoding.ASCII.GetString(bytes, 0, socket.Receive(bytes));
            }
            catch (SocketException e)
            {
                return $"nothing: {e.Message}"; // the thread it runs on is the test's own
            }
        }
    });
}
