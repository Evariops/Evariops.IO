using System.Reflection.Metadata;
using System.Reflection.Metadata.Ecma335;
using System.Reflection.PortableExecutable;

namespace DiskRing.Tests;

/// <summary>The library takes no lock (docs/experiments.md, phase 13), and its lock-free building blocks hold under stress.</summary>
public class LockFreeTests
{
    // Types whose use means a thread may wait for another one to release something (or a type that locks inside)
    private static readonly string[] s_forbiddenTypes =
    [
        "System.Threading.Monitor", "System.Threading.Lock", "System.Threading.SpinLock", "System.Threading.SpinWait",
        "System.Threading.SemaphoreSlim", "System.Threading.Semaphore", "System.Threading.Mutex", "System.Threading.WaitHandle",
        "System.Threading.EventWaitHandle", "System.Threading.ManualResetEvent", "System.Threading.ManualResetEventSlim",
        "System.Threading.AutoResetEvent", "System.Threading.ReaderWriterLock", "System.Threading.ReaderWriterLockSlim",
        "System.Threading.Barrier", "System.Threading.CountdownEvent", "System.Threading.LazyInitializer", "System.Lazy`1",
        "System.Threading.ThreadLocal`1", "System.Threading.Timer", "System.Threading.PeriodicTimer", "System.Threading.Tasks.Parallel",
        "System.Runtime.CompilerServices.ConditionalWeakTable`2", "System.Buffers.ArrayPool`1",
    ];

    // Native locks a P/Invoke could bring in (the waits on the kernel for work or I/O are not locks: events, futex, io_uring_enter)
    private static readonly string[] s_forbiddenImports =
    [
        "CriticalSection", "SRWLock", "Mutex", "Semaphore", "WaitOnAddress", "ConditionVariable", "LockFile",
        "pthread_mutex", "pthread_rwlock", "pthread_cond", "pthread_spin", "sem_wait", "flock", "lockf",
    ];

    // Members that block or spin on another thread's progress
    private static readonly string[] s_forbiddenMembers =
    [
        "System.Threading.Thread.Yield", "System.Threading.Thread.Sleep",
        "System.Threading.Thread.Join", "System.Threading.Tasks.Task.Wait", "System.Threading.Tasks.Task.WaitAll",
        "System.Threading.Tasks.Task.WaitAny", "System.Threading.Tasks.Task`1.get_Result",
    ];

    // A processor pause is allowed only where a thread waits for work, not for another thread to release something:
    // a ring polling its completion queue, a drainer waiting for the next continuation while the pool is starved
    private static readonly string[] s_pollingLoops = ["DiskRing.RingThread.WaitForWork", "DiskRing.PullRing.Wait", "DiskRing.PoolContinuations.Drain"];

    // A tripwire, not a proof: it sees every lock taken through an API (lock, Monitor, a synchronized method, a
    // concurrent collection, a native lock), not one written by hand as a loop on Interlocked, and not a wake-up
    // decided on a stale view (LockFreeRaceTests replays those).
    [Fact]
    public void The_library_references_no_lock_and_no_blocking_wait()
    {
        using FileStream stream = File.OpenRead(typeof(RingPool).Assembly.Location);
        using var pe = new PEReader(stream);
        MetadataReader metadata = pe.GetMetadataReader();
        var found = new List<string>();
        var pauses = new HashSet<int>();

        foreach (TypeReferenceHandle handle in metadata.TypeReferences)
        {
            string name = FullName(metadata, handle);
            if (s_forbiddenTypes.Contains(name) || name.StartsWith("System.Collections.Concurrent.", StringComparison.Ordinal)
                || name.StartsWith("System.Threading.Channels.", StringComparison.Ordinal))
                found.Add(name);
        }

        foreach (MethodDefinitionHandle handle in metadata.MethodDefinitions)
        {
            MethodDefinition method = metadata.GetMethodDefinition(handle);
            if ((method.ImplAttributes & System.Reflection.MethodImplAttributes.Synchronized) != 0)
                found.Add($"[MethodImpl(Synchronized)] on {metadata.GetString(method.Name)}"); // an implicit Monitor
            if ((method.Attributes & System.Reflection.MethodAttributes.PinvokeImpl) != 0)
            {
                MethodImport import = method.GetImport();
                string native = import.Name.IsNil ? metadata.GetString(method.Name) : metadata.GetString(import.Name);
                if (s_forbiddenImports.Any(lockName => native.Contains(lockName, StringComparison.OrdinalIgnoreCase)))
                    found.Add($"P/Invoke {native}");
            }
        }

        foreach (MemberReferenceHandle handle in metadata.MemberReferences)
        {
            MemberReference member = metadata.GetMemberReference(handle);
            string? parent = member.Parent.Kind switch
            {
                HandleKind.TypeReference => FullName(metadata, (TypeReferenceHandle)member.Parent),
                HandleKind.TypeSpecification => GenericName(metadata, (TypeSpecificationHandle)member.Parent),
                _ => null,
            };
            string name = $"{parent}.{metadata.GetString(member.Name)}";
            if (s_forbiddenMembers.Contains(name))
                found.Add(name);
            if (name == "System.Threading.Thread.SpinWait")
                pauses.Add(MetadataTokens.GetToken(handle));
        }

        // Which methods call Thread.SpinWait (a call or callvirt to its token in their IL)
        foreach (TypeDefinitionHandle typeHandle in metadata.TypeDefinitions)
        {
            TypeDefinition type = metadata.GetTypeDefinition(typeHandle);
            foreach (MethodDefinitionHandle methodHandle in type.GetMethods())
            {
                MethodDefinition method = metadata.GetMethodDefinition(methodHandle);
                if (method.RelativeVirtualAddress == 0)
                    continue;
                byte[] il = pe.GetMethodBody(method.RelativeVirtualAddress).GetILBytes()!;
                for (int i = 0; i + 4 < il.Length; i++)
                {
                    if (il[i] is 0x28 or 0x6F && pauses.Contains(BitConverter.ToInt32(il, i + 1)))
                    {
                        string caller = $"{metadata.GetString(type.Namespace)}.{metadata.GetString(type.Name)}.{metadata.GetString(method.Name)}";
                        if (!s_pollingLoops.Contains(caller))
                            found.Add($"Thread.SpinWait in {caller}");
                        break;
                    }
                }
            }
        }

        Assert.True(found.Count == 0, "DiskRing must not lock: " + string.Join(", ", found.Distinct()));
    }

    private static string FullName(MetadataReader metadata, TypeReferenceHandle handle)
    {
        TypeReference type = metadata.GetTypeReference(handle);
        string name = metadata.GetString(type.Name);
        if (type.ResolutionScope.Kind == HandleKind.TypeReference)
            return FullName(metadata, (TypeReferenceHandle)type.ResolutionScope) + "+" + name; // nested
        string ns = metadata.GetString(type.Namespace);
        return ns.Length == 0 ? name : ns + "." + name;
    }

    // The generic type a TypeSpecification instantiates (enough for Task<T>.get_Result)
    private static string? GenericName(MetadataReader metadata, TypeSpecificationHandle handle)
    {
        BlobReader blob = metadata.GetBlobReader(metadata.GetTypeSpecification(handle).Signature);
        if (blob.ReadSignatureTypeCode() != SignatureTypeCode.GenericTypeInstance)
            return null;
        blob.ReadSignatureTypeCode(); // class or value type
        EntityHandle generic = blob.ReadTypeHandle();
        return generic.Kind == HandleKind.TypeReference ? FullName(metadata, (TypeReferenceHandle)generic) : null;
    }

    // A ring keeps every operation it created (the registry behind its lock-free stack): the ones a thread held in
    // its cache when it ended must come back, or each thread that ends would leak them for good.
    [Fact]
    public async Task Operations_cached_by_a_thread_that_ends_go_back_to_their_ring()
    {
        await using var pool = new RingPool(new RingPoolOptions { Rings = 1, Depth = 8, Buffers = 0, BufferSize = 4096 });
        RingThread ring = pool.Rings[0];
        int before = ring.IdleOps;
        CacheOnAThreadThatEnds(ring, 5);
        for (int attempt = 0; attempt < 50 && ring.IdleOps < before + 5; attempt++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(20);
        }

        Assert.Equal(before + 5, ring.IdleOps);
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static void CacheOnAThreadThatEnds(RingThread ring, int count)
    {
        var thread = new Thread(() =>
        {
            for (int i = 0; i < count; i++)
                Assert.True(OpCache.TryAdd(new IoOp(ring)));
        });
        thread.Start();
        thread.Join();
    }

    private sealed class Item(int id)
    {
        public readonly int Id = id;
        public int Owner; // 1 while a thread holds it
    }

    [Fact]
    public async Task An_index_stack_never_hands_an_item_to_two_threads()
    {
        var registry = new IndexRegistry<Item>();
        var stack = new StackBox();
        const int items = 200, threads = 8, rounds = 200_000;
        for (int i = 0; i < items; i++)
            stack.Stack.Push(registry, registry.Register(new Item(i)));

        long popped = 0;
        await Task.WhenAll(Enumerable.Range(0, threads).Select(_ => Task.Run(() =>
        {
            var held = new Stack<int>();
            var random = new Random(Environment.CurrentManagedThreadId);
            for (int r = 0; r < rounds; r++)
            {
                if (held.Count < 8 && random.Next(2) == 0 && stack.Stack.TryPop(registry, out int index))
                {
                    Item item = registry[index];
                    Assert.Equal(0, Interlocked.Exchange(ref item.Owner, 1)); // nobody else holds it
                    held.Push(index);
                    Interlocked.Increment(ref popped);
                }
                else if (held.TryPop(out int back))
                {
                    Volatile.Write(ref registry[back].Owner, 0);
                    stack.Stack.Push(registry, back);
                }
            }

            while (held.TryPop(out int back))
            {
                Volatile.Write(ref registry[back].Owner, 0);
                stack.Stack.Push(registry, back);
            }
        })));

        Assert.True(popped > rounds, $"only {popped} pops");
        var seen = new HashSet<int>();
        while (stack.Stack.TryPop(registry, out int index))
            Assert.True(seen.Add(registry[index].Id));
        Assert.Equal(items, seen.Count);
    }

    private sealed class StackBox
    {
        public IndexStack Stack;
    }

    private sealed class QueueBox
    {
        public IndexQueue Queue;
    }

    [Fact]
    public async Task An_index_queue_hands_every_item_to_one_consumer_at_a_time_and_never_starves_one()
    {
        // Items circulate: whoever dequeues one checks nobody else holds it, then enqueues it again
        var registry = new IndexRegistry<Item>();
        var box = new QueueBox();
        const int items = 64, threads = 8, rounds = 200_000;
        for (int i = 0; i < items; i++)
            box.Queue.Enqueue(registry, registry.Register(new Item(i)));

        var dequeues = new long[items];
        await Task.WhenAll(Enumerable.Range(0, threads).Select(_ => Task.Run(() =>
        {
            for (int r = 0; r < rounds; r++)
            {
                if (!box.Queue.TryDequeue(registry, out int index))
                    continue;
                Item item = registry[index];
                Assert.Equal(0, Interlocked.Exchange(ref item.Owner, 1));
                Interlocked.Increment(ref dequeues[item.Id]);
                Volatile.Write(ref item.Owner, 0);
                box.Queue.Enqueue(registry, index);
            }
        })));

        var seen = new HashSet<int>();
        while (box.Queue.TryDequeue(registry, out int index))
            Assert.True(seen.Add(registry[index].Id));
        Assert.Equal(items, seen.Count);

        // First in, first out: every item gets its share (a LIFO would leave the bottom ones behind)
        double average = dequeues.Average();
        Assert.True(dequeues.Min() > average / 4, $"an item was dequeued {dequeues.Min()} times, the average is {average:F0}");
    }

    [Fact]
    public void An_index_queue_keeps_the_order_of_one_thread()
    {
        var registry = new IndexRegistry<Item>();
        var box = new QueueBox();
        for (int round = 0; round < 3; round++)
        {
            for (int i = 0; i < 1000; i++)
                box.Queue.Enqueue(registry, round == 0 ? registry.Register(new Item(i)) : i);
            for (int i = 0; i < 1000; i++)
            {
                Assert.True(box.Queue.TryDequeue(registry, out int index));
                Assert.Equal(i, registry[index].Id);
            }

            Assert.False(box.Queue.TryDequeue(registry, out _));
            Assert.True(box.Queue.IsEmpty);
        }
    }
}
