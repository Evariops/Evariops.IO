using System.Diagnostics;
using System.Runtime.InteropServices;
using Evariops.IO.Rings.Interop;
using Microsoft.Win32.SafeHandles;

namespace Evariops.IO.Rings.Bench;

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
        WriteUnbuffered(path, size, chunk: 1 << 20);
        Console.WriteLine($"{size / sw.Elapsed.TotalSeconds / 1e9:F2} GB/s");
    }

    /// <summary>
    /// Drops the file from the Windows cache: opening a non-cached handle while no cached handle is open
    /// makes the file system flush and purge the file's cache section.
    /// </summary>
    public static void PurgeCache(string path)
    {
        if (OperatingSystem.IsLinux())
        {
            // Linux: write back, then drop the file's pages from the page cache (O_DIRECT reads never use it).
            if (!File.Exists(path))
                return;
            using SafeFileHandle file = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            int fd = (int)file.DangerousGetHandle();
            Linux.fdatasync(fd);
            Linux.posix_fadvise(fd, 0, 0, Linux.POSIX_FADV_DONTNEED);
            return;
        }

        if (OperatingSystem.IsMacOS())
        {
            MacBench.PurgeCache(path);
            return;
        }

        using var handle = Native.CreateFileW(path, Native.GENERIC_READ, 7, 0, 3, Native.FILE_FLAG_NO_BUFFERING, 0);
        if (handle.IsInvalid)
            throw new IOException($"Cannot open {path} for cache purge: {Marshal.GetLastPInvokeError()}");
    }

    /// <summary>1 MiB sequential unbuffered writes (O_DIRECT on Linux), then a flush: the device's cache holds none of it.</summary>
    private static unsafe void WriteUnbuffered(string path, long size, int chunk)
    {
        byte* buffer = (byte*)NativeMemory.AlignedAlloc((nuint)chunk, 4096);
        try
        {
            using SafeFileHandle file = Handles.Open(path, FileMode.Create, FileAccess.ReadWrite, FileShare.None, Handles.NoBuffering);
            var span = new Span<byte>(buffer, chunk);
            for (long offset = 0; offset < size; offset += chunk)
            {
                Stamp(span, offset);
                RandomAccess.Write(file, span, offset);
            }

            RandomAccess.FlushToDisk(file);
        }
        finally
        {
            NativeMemory.AlignedFree(buffer);
        }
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
