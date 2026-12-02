using System.Diagnostics;
using System.Runtime.InteropServices;
using DiskRing;
using DiskRing.Interop;

namespace DiskRing.Bench;

/// <summary>Test files: every 4 KiB block starts with its own file offset, so any read can be verified for free.</summary>
internal static class TestData
{
    public const int Block = 4096;

    public static void Stamp(Span<byte> chunk, long offset)
    {
        Span<long> words = MemoryMarshal.Cast<byte, long>(chunk);
        for (int b = 0; b < words.Length; b += Block / 8)
        {
            long blockOffset = offset + (long)b * 8;
            words[b] = blockOffset;
            for (int i = 1; i < Block / 8; i++)
                words[b + i] = blockOffset ^ (i * unchecked((long)0x9E3779B97F4A7C15UL));
        }
    }

    public static bool Check(ReadOnlySpan<byte> block, long offset) => MemoryMarshal.Read<long>(block) == offset;

    /// <summary>Creates (or reuses) a stamped file of exactly <paramref name="size"/> bytes.</summary>
    public static void Ensure(string path, long size)
    {
        if (File.Exists(path) && new FileInfo(path).Length == size)
            return;

        Console.Write($"  creating {path} ({size >> 30} GiB)... ");
        var sw = Stopwatch.StartNew();
        const int chunk = 1 << 20;
        using (var file = RingFile.Open(path, FileMode.Create, FileAccess.ReadWrite, FileShare.None))
        using (var ring = new PullRing(16, chunk))
        using (PullWriter writer = ring.CreateWriter(file))
        {
            for (long offset = 0; offset < size; offset += chunk)
            {
                Span<byte> span = writer.GetSpan(chunk)[..chunk];
                Stamp(span, offset);
                writer.Advance(chunk);
            }

            writer.Complete(flushToDisk: true);
        }

        Console.WriteLine($"{size / sw.Elapsed.TotalSeconds / 1e9:F2} GB/s");
    }

    /// <summary>
    /// Drops the file from the Windows cache: opening a non-cached handle while no cached handle is open
    /// makes the file system flush and purge the file's cache section.
    /// </summary>
    public static void PurgeCache(string path)
    {
        using var handle = Native.CreateFileW(path, Native.GENERIC_READ, 7, 0, 3, Native.FILE_FLAG_NO_BUFFERING, 0);
        if (handle.IsInvalid)
            throw new IOException($"Cannot open {path} for cache purge: {Marshal.GetLastPInvokeError()}");
    }

    /// <summary>Random permutation of block offsets: no block is read twice in a run, so no accidental cache hit.</summary>
    public static long[] RandomBlockOffsets(long fileSize, int count, int seed)
    {
        long blocks = fileSize / Block;
        var rng = new Random(seed);
        if (count >= blocks)
        {
            var all = new long[blocks];
            for (long i = 0; i < blocks; i++)
                all[i] = i * Block;
            rng.Shuffle(all);
            return all;
        }

        var picked = new HashSet<long>(count);
        var result = new long[count];
        int n = 0;
        while (n < count)
        {
            long b = rng.NextInt64(blocks);
            if (picked.Add(b))
                result[n++] = b * Block;
        }

        return result;
    }
}
