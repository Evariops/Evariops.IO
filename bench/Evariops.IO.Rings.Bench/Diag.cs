using System.Diagnostics;
using System.Runtime.InteropServices;

namespace Evariops.IO.Rings.Bench;

/// <summary>Why do synchronous NoBuffering handles collapse? Isolate share mode / hint / prior cached use.</summary>
internal static class Diag
{
    private const FileOptions NoBuffering = (FileOptions)0x20000000;

    public static void Run(string dir)
    {
        // probe.bin only: this deliberately pollutes the file with a buffered pass, never point it at the bench files.
        foreach (string name in new[] { "probe.bin" })
        {
            string path = Path.Combine(dir, name);
            long size = new FileInfo(path).Length;
            long[] offsets = TestData.RandomBlockOffsets(size, 1 << 20, seed: 3);
            Console.WriteLine(name);
            foreach (FileShare share in new[] { FileShare.Read, FileShare.ReadWrite })
            foreach (FileOptions hint in new[] { FileOptions.None, FileOptions.RandomAccess })
            {
                TestData.PurgeCache(path);
                Console.WriteLine($"  share={share,-9} hint={hint,-12} {Sync(path, offsets, share, NoBuffering | hint),10:N0} IOPS");
            }

            // after a buffered pass on the same file
            using (var h = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read))
            {
                var buf = new byte[4096];
                for (int i = 0; i < 20000; i++)
                    RandomAccess.Read(h, buf, offsets[i]);
            }

            TestData.PurgeCache(path);
            Console.WriteLine($"  after buffered pass + purge      {Sync(path, offsets, FileShare.Read, NoBuffering),10:N0} IOPS");
        }
    }

    private static unsafe double Sync(string path, long[] offsets, FileShare share, FileOptions options)
    {
        const int threads = 32;
        var handles = Enumerable.Range(0, threads).Select(_ => File.OpenHandle(path, FileMode.Open, FileAccess.Read, share, options)).ToArray();
        long total = 0;
        long t0 = Stopwatch.GetTimestamp();
        long deadline = t0 + Stopwatch.Frequency;
        var workers = Enumerable.Range(0, threads).Select(t => new Thread(() =>
        {
            byte* p = (byte*)NativeMemory.AlignedAlloc(4096, 4096);
            long n = 0;
            int stride = offsets.Length / threads;
            for (int i = t * stride; Stopwatch.GetTimestamp() < deadline; i++, n++)
                RandomAccess.Read(handles[t], new Span<byte>(p, 4096), offsets[i]);
            Interlocked.Add(ref total, n);
            NativeMemory.AlignedFree(p);
        })).ToList();
        workers.ForEach(w => w.Start());
        workers.ForEach(w => w.Join());
        double seconds = Stopwatch.GetElapsedTime(t0).TotalSeconds;
        foreach (var h in handles)
            h.Dispose();
        return total / seconds;
    }
}
