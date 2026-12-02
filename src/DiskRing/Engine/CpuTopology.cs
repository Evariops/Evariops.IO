using DiskRing.Interop;

namespace DiskRing;

/// <summary>Physical cores of processor group 0, as affinity masks (one bit per logical processor).</summary>
internal static unsafe class CpuTopology
{
    private static ulong[]? s_cores;

    public static ulong[] PhysicalCores => s_cores ??= Query();

    /// <summary>The first logical processor of the n-th physical core (wraps around).</summary>
    public static nint FirstLogicalOfCore(int core)
    {
        ulong[] cores = PhysicalCores;
        if (cores.Length == 0)
            return 0;
        ulong mask = cores[core % cores.Length];
        return (nint)(mask & (ulong)-(long)mask); // lowest set bit
    }

    private static ulong[] Query()
    {
        const int RelationProcessorCore = 0;
        uint length = 0;
        Native.GetLogicalProcessorInformationEx(RelationProcessorCore, null, &length);
        if (length == 0)
            return [];

        byte* buffer = stackalloc byte[(int)length];
        if (Native.GetLogicalProcessorInformationEx(RelationProcessorCore, buffer, &length) == 0)
            return [];

        var cores = new List<ulong>();
        for (uint offset = 0; offset < length;)
        {
            byte* entry = buffer + offset;
            uint size = *(uint*)(entry + 4);
            ushort group = *(ushort*)(entry + 40);
            if (group == 0)
                cores.Add(*(ulong*)(entry + 32));
            offset += size;
        }

        return cores.ToArray();
    }
}
