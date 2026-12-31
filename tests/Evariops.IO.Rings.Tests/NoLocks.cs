using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.Metadata.Ecma335;
using System.Reflection.PortableExecutable;

namespace Evariops.IO.Rings.Tests;

/// <summary>Finds what the libraries never use: a lock, or a wait for another thread (docs/rings/design.md).</summary>
internal static class NoLocks
{
    // Types whose use means a thread may wait for another one to release something (or a type that locks inside)
    private static readonly string[] s_forbiddenTypes =
    [
        "System.Threading.Monitor", "System.Threading.Lock", "System.Threading.SpinLock", "System.Threading.SpinWait",
        "System.Threading.SemaphoreSlim", "System.Threading.Semaphore", "System.Threading.Mutex", "System.Threading.ManualResetEvent", "System.Threading.ManualResetEventSlim",
        "System.Threading.AutoResetEvent", "System.Threading.ReaderWriterLock", "System.Threading.ReaderWriterLockSlim",
        "System.Threading.Barrier", "System.Threading.CountdownEvent", "System.Threading.LazyInitializer", "System.Lazy`1",
        "System.Threading.ThreadLocal`1", "System.Threading.Timer", "System.Threading.PeriodicTimer", "System.Threading.Tasks.Parallel",
        "System.Runtime.CompilerServices.ConditionalWeakTable`2", "System.Buffers.ArrayPool`1",
    ];

    // An event may be signaled, which waits for nobody (Attendant gives one back): all else that these offer is a wait
    private static readonly string[] s_eventTypes = ["System.Threading.WaitHandle", "System.Threading.EventWaitHandle"];
    private static readonly string[] s_signals = [".ctor", "Set", "set_SafeWaitHandle"];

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

    // A tripwire, not a proof: it sees every lock taken through an API (lock, Monitor, a synchronized method, a
    // concurrent collection, a native lock), not one written by hand as a loop on Interlocked, and not a wake-up
    // decided on a stale view (LockFreeRaceTests replays those).
    /// <summary>
    /// Everything in <paramref name="library"/> that locks, blocks or spins. <paramref name="pollingLoops"/>: the methods where
    /// a processor pause is allowed, because a thread waits there for work, not for another thread to release something.
    /// </summary>
    public static IEnumerable<string> LocksIn(Assembly library, params string[] pollingLoops)
    {
        using FileStream stream = File.OpenRead(library.Location);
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
            if (s_forbiddenMembers.Contains(name) || (s_eventTypes.Contains(parent) && !s_signals.Contains(metadata.GetString(member.Name))))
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
                        if (!pollingLoops.Contains(caller))
                            found.Add($"Thread.SpinWait in {caller}");
                        break;
                    }
                }
            }
        }

        return found.Distinct();
    }

    /// <summary>
    /// What makes a timer of .NET's in <paramref name="library"/>, most often without a word: one for each connection that ended cost a server a tenth of its processor time for each. The kernel, or an
    /// alarm of a ring, does without.
    /// </summary>
    public static IEnumerable<string> TimersIn(Assembly library)
    {
        using FileStream stream = File.OpenRead(library.Location);
        using var pe = new PEReader(stream);
        MetadataReader metadata = pe.GetMetadataReader();
        TypeReferenceHandle time = metadata.TypeReferences.FirstOrDefault(t => FullName(metadata, t) == "System.TimeSpan");
        var wanted = new BlobBuilder();
        wanted.WriteByte(0x11); // ELEMENT_TYPE_VALUETYPE, then which
        wanted.WriteCompressedInteger(CodedIndex.TypeDefOrRefOrSpec(time));
        foreach (MemberReferenceHandle handle in metadata.MemberReferences)
        {
            MemberReference member = metadata.GetMemberReference(handle);
            string name = metadata.GetString(member.Name);
            if (name is "Delay" or "CancelAfter" || (name is "WaitAsync" && !time.IsNil && metadata.GetBlobBytes(member.Signature).AsSpan().IndexOf(wanted.ToArray()) > 0))
                yield return name;
        }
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
}
