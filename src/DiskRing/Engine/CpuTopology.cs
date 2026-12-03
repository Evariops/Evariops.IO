using System.Buffers.Binary;
using DiskRing.Interop;

namespace DiskRing;

/// <summary>Physical cores of processor group 0 (Windows) or of CPUs 0-63 (Linux), as affinity masks (one bit per logical processor).</summary>
internal static class CpuTopology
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
        Native.GetLogicalProcessorInformationEx(RelationProcessorCore, null, ref length);
        if (length == 0)
            return [];

        byte[] buffer = new byte[length];
        if (Native.GetLogicalProcessorInformationEx(RelationProcessorCore, buffer, ref length) == 0)
            return [];

        // SYSTEM_LOGICAL_PROCESSOR_INFORMATION_EX entries: their size at 4; for a core, the affinity mask of its
        // first group at 32 and that group's number at 40
        var cores = new List<ulong>();
        ReadOnlySpan<byte> entries = buffer.AsSpan(0, (int)Math.Min(length, (uint)buffer.Length));
        for (int offset = 0; offset < entries.Length;)
        {
            ReadOnlySpan<byte> entry = entries[offset..];
            uint size = BinaryPrimitives.ReadUInt32LittleEndian(entry[4..]);
            if (BinaryPrimitives.ReadUInt16LittleEndian(entry[40..]) == 0)
                cores.Add(BinaryPrimitives.ReadUInt64LittleEndian(entry[32..]));
            if (size == 0)
                break;
            offset += (int)size;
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
