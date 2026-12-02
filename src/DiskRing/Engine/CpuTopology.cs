using DiskRing.Interop;

namespace DiskRing;

/// <summary>Physical cores of processor group 0 (Windows) or of CPUs 0-63 (Linux), as affinity masks (one bit per logical processor).</summary>
internal static unsafe class CpuTopology
{
    private static ulong[]? s_cores;

    public static ulong[] PhysicalCores => s_cores ??= OperatingSystem.IsLinux() ? QueryLinux() : Query();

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

    /// <summary>/sys/devices/system/cpu/cpuN/topology/thread_siblings_list ("0,16" or "0-1"), one mask per distinct list.</summary>
    private static ulong[] QueryLinux()
    {
        var cores = new List<ulong>();
        try
        {
            for (int cpu = 0; cpu < Math.Min(Environment.ProcessorCount, 64); cpu++)
            {
                string path = $"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list";
                if (!File.Exists(path))
                    continue;
                ulong mask = 0;
                foreach (string part in File.ReadAllText(path).Trim().Split(','))
                {
                    string[] range = part.Split('-');
                    int first = int.Parse(range[0]), last = range.Length > 1 ? int.Parse(range[1]) : first;
                    for (int i = first; i <= last && i < 64; i++)
                        mask |= 1UL << i;
                }

                if (mask != 0 && !cores.Contains(mask))
                    cores.Add(mask);
            }
        }
        catch (Exception e) when (e is IOException or FormatException or UnauthorizedAccessException)
        {
            return [];
        }

        return cores.ToArray();
    }
}
