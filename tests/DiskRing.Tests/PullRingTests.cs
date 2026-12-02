using System.Runtime.InteropServices;

namespace DiskRing.Tests;

public sealed class PullRingTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "diskring-tests-" + Guid.NewGuid().ToString("N"));

    public PullRingTests() => Directory.CreateDirectory(_dir);

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private string NewPath() => Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".bin");

    private static byte Expected(long position) => (byte)(position * 31 + (position >> 9));

    [WindowsFact]
    public void Writer_with_odd_sizes_round_trips_and_trims_padding()
    {
        string path = NewPath();
        long total = (3 << 20) + 12_345; // not sector aligned
        var rng = new Random(1);

        using (RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite))
        using (var ring = new PullRing(depth: 4, bufferSize: 64 * 1024))
        {
            PullWriter writer = ring.CreateWriter(file);
            long position = 0;
            while (position < total)
            {
                int want = (int)Math.Min(rng.Next(1, 20_000), total - position);
                Span<byte> span = writer.GetSpan(want);
                for (int i = 0; i < want; i++)
                    span[i] = Expected(position + i);
                writer.Advance(want);
                position += want;
            }

            writer.Complete(flushToDisk: true);
            Assert.Equal(total, file.Length);

            long seen = 0;
            foreach (PullBlock chunk in ring.Scan(file))
            {
                Assert.Equal(seen, chunk.Offset);
                for (int i = 0; i < chunk.Data.Length; i++)
                    Assert.Equal(Expected(chunk.Offset + i), chunk.Data[i]);
                seen += chunk.Data.Length;
            }

            Assert.Equal(total, seen);
        }

        Assert.Equal(total, new FileInfo(path).Length);
    }

    [WindowsFact]
    public void Random_writes_then_random_reads_return_every_block_once()
    {
        string path = NewPath();
        const int blocks = 2048;
        using RingFile file = RingFile.Open(path, FileMode.CreateNew, FileAccess.ReadWrite);
        file.SetLength(blocks * 4096L);

        long[] offsets = Enumerable.Range(0, blocks).Select(i => i * 4096L).ToArray();
        new Random(2).Shuffle(offsets);

        using var ring = new PullRing(depth: 32, bufferSize: 4096);
        foreach (long offset in offsets)
        {
            Span<byte> buffer = ring.BeginWrite();
            buffer.Fill((byte)(offset / 4096));
            MemoryMarshal.Write(buffer, in offset);
            ring.CommitWrite(file, offset, 4096);
        }

        ring.Flush(file);
        Assert.Equal(0, ring.InFlight);

        var seen = new bool[blocks];
        foreach (PullBlock block in ring.Read(file, offsets))
        {
            Assert.Equal(offsets[block.Index], block.Offset);
            Assert.Equal(4096, block.Data.Length);
            Assert.Equal(block.Offset, MemoryMarshal.Read<long>(block.Data));
            Assert.Equal((byte)(block.Offset / 4096), block.Data[4095]);
            Assert.False(seen[block.Index]);
            seen[block.Index] = true;
        }

        Assert.All(seen, Assert.True);
    }

    [WindowsFact]
    public void Breaking_out_of_a_read_drains_the_ring_and_it_stays_usable()
    {
        string path = NewPath();
        File.WriteAllBytes(path, new byte[1 << 20]);
        using RingFile file = RingFile.Open(path);
        using var ring = new PullRing(depth: 16, bufferSize: 4096);
        long[] offsets = Enumerable.Range(0, 256).Select(i => i * 4096L).ToArray();

        int n = 0;
        foreach (PullBlock _ in ring.Read(file, offsets))
        {
            if (++n == 3)
                break;
        }

        Assert.Equal(0, ring.InFlight);
        Assert.Equal(256, CountBlocks(ring, file, offsets));

        static int CountBlocks(PullRing ring, RingFile file, long[] offsets)
        {
            int count = 0;
            foreach (PullBlock _ in ring.Read(file, offsets))
                count++;
            return count;
        }
    }

    [WindowsFact]
    public void Scan_of_a_sub_range_clamps_the_last_chunk()
    {
        string path = NewPath();
        byte[] content = Enumerable.Range(0, 1 << 20).Select(i => Expected(i)).ToArray();
        File.WriteAllBytes(path, content);
        using RingFile file = RingFile.Open(path);
        using var ring = new PullRing(depth: 4, bufferSize: 64 * 1024);

        long total = 0;
        foreach (PullBlock chunk in ring.Scan(file, offset: 4096, length: 200_000))
        {
            Assert.True(chunk.Data.SequenceEqual(content.AsSpan((int)chunk.Offset, chunk.Data.Length)));
            total += chunk.Data.Length;
        }

        Assert.Equal(200_000, total);
    }

    [WindowsFact]
    public void Unbuffered_files_reject_misaligned_requests_without_leaking_slots()
    {
        string path = NewPath();
        File.WriteAllBytes(path, new byte[64 * 1024]);
        using RingFile file = RingFile.Open(path);
        using var ring = new PullRing(depth: 2, bufferSize: 4096);

        Assert.Throws<ArgumentException>(() => Drain(ring, file, [100]));
        Assert.Equal(0, ring.InFlight);
        Assert.Equal(1, Drain(ring, file, [0])); // ring still fully usable

        static int Drain(PullRing ring, RingFile file, long[] offsets)
        {
            int count = 0;
            foreach (PullBlock _ in ring.Read(file, offsets))
                count++;
            return count;
        }
    }

    [WindowsFact]
    public void Buffered_files_accept_any_offset()
    {
        string path = NewPath();
        byte[] content = Enumerable.Range(0, 10_000).Select(i => Expected(i)).ToArray();
        File.WriteAllBytes(path, content);
        using RingFile file = RingFile.Open(path, options: RingFileOptions.None);
        using var ring = new PullRing(depth: 2, bufferSize: 4096);

        foreach (PullBlock block in ring.Read(file, [123L], length: 777))
            Assert.True(block.Data.SequenceEqual(content.AsSpan(123, 777)));
    }

    [WindowsFact]
    public void Failed_read_surfaces_as_IoRingException()
    {
        string path = NewPath();
        File.WriteAllBytes(path, new byte[4096]);
        using RingFile file = RingFile.Open(path);
        using var ring = new PullRing(depth: 2, bufferSize: 4096);

        var error = Assert.Throws<IoRingException>(() =>
        {
            foreach (PullBlock _ in ring.Read(file, [1L << 30])) // far past end of file
            {
            }
        });
        Assert.Equal(1L << 30, error.Offset);
        Assert.Equal(0, ring.InFlight);
    }
}
