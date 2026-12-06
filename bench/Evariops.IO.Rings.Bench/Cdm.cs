using Evariops.IO.Rings;

namespace Evariops.IO.Rings.Bench;

// The tests of CrystalDiskMark (SEQ1M Q8T1, RND4K Q32T1, RND4K Q1T1, mix 70/30), written with the library: one flow
// that keeps N operations in flight, from ordinary code with the default options (what an application gets), or on one
// code ring (the closest to one thread), and with several flows, which the library spreads over its rings. The reads
// go to the data file (or the raw device), the writes to the write file (or the raw device, which keeps no data).
internal static partial class Quick
{
    private static IEnumerable<QuickCase> CdmCases()
    {
        yield return new("cdm.seq.read.q8", "CDM SEQ1M Q8T1 read · one flow, 8 x 1 MiB in flight, default pool", () => Cdm(CdmKind.SeqRead, depth: 8, flows: 1, onRing: false));
        yield return new("cdm.seq.write.q8", "CDM SEQ1M Q8T1 write · one flow, 8 x 1 MiB in flight, default pool", () => Cdm(CdmKind.SeqWrite, depth: 8, flows: 1, onRing: false));
        yield return new("cdm.seq.read.q8.ring", "CDM SEQ1M Q8T1 read · one code ring, 8 x 1 MiB in flight", () => Cdm(CdmKind.SeqRead, depth: 8, flows: 1, onRing: true));
        yield return new("cdm.seq.write.q8.ring", "CDM SEQ1M Q8T1 write · one code ring, 8 x 1 MiB in flight", () => Cdm(CdmKind.SeqWrite, depth: 8, flows: 1, onRing: true));
        yield return new("cdm.seq.read.t4q8", "SEQ1M read · 4 flows x 8 x 1 MiB in flight, default pool", () => Cdm(CdmKind.SeqRead, depth: 8, flows: 4, onRing: false));
        yield return new("cdm.rnd.read.q32", "CDM RND4K Q32T1 read · one flow, 32 in flight, default pool", () => Cdm(CdmKind.RandomRead, depth: 32, flows: 1, onRing: false));
        yield return new("cdm.rnd.write.q32", "CDM RND4K Q32T1 write · one flow, 32 in flight, default pool", () => Cdm(CdmKind.RandomWrite, depth: 32, flows: 1, onRing: false));
        yield return new("cdm.rnd.mix.q32", "CDM RND4K Q32T1 mix 70/30 · one flow, 32 in flight, default pool", () => Cdm(CdmKind.RandomMix, depth: 32, flows: 1, onRing: false));
        yield return new("cdm.rnd.read.q32.ring", "CDM RND4K Q32T1 read · one code ring, 32 in flight", () => Cdm(CdmKind.RandomRead, depth: 32, flows: 1, onRing: true));
        yield return new("cdm.rnd.write.q32.ring", "CDM RND4K Q32T1 write · one code ring, 32 in flight", () => Cdm(CdmKind.RandomWrite, depth: 32, flows: 1, onRing: true));
        yield return new("cdm.rnd.read.t16q32", "RND4K read · 16 flows x 32 in flight, default pool", () => Cdm(CdmKind.RandomRead, depth: 32, flows: 16, onRing: false));
        yield return new("cdm.rnd.write.t16q32", "RND4K write · 16 flows x 32 in flight, default pool", () => Cdm(CdmKind.RandomWrite, depth: 32, flows: 16, onRing: false));
        yield return new("cdm.rnd.read.t16q32.ring", "RND4K read · 16 flows x 32 in flight, each on a code ring", () => Cdm(CdmKind.RandomRead, depth: 32, flows: 16, onRing: true, rings: 16));
        yield return new("cdm.rnd.write.t16q32.ring", "RND4K write · 16 flows x 32 in flight, each on a code ring", () => Cdm(CdmKind.RandomWrite, depth: 32, flows: 16, onRing: true, rings: 16));
        yield return new("cdm.rnd.read.q1", "CDM RND4K Q1T1 read · one flow, one at a time (latency = 1/IOPS)", () => Cdm(CdmKind.RandomRead, depth: 1, flows: 1, onRing: false));
        yield return new("cdm.rnd.write.q1", "CDM RND4K Q1T1 write · one flow, one at a time (latency = 1/IOPS)", () => Cdm(CdmKind.RandomWrite, depth: 1, flows: 1, onRing: false));
        yield return new("cdm.rnd.mix.q1", "CDM RND4K Q1T1 mix 70/30 · one flow, one at a time", () => Cdm(CdmKind.RandomMix, depth: 1, flows: 1, onRing: false));
    }

    private enum CdmKind { SeqRead, SeqWrite, RandomRead, RandomWrite, RandomMix }

    private static bool IsCdmBandwidth(string id) => id.StartsWith("cdm.seq");

    private static Setup Cdm(CdmKind kind, int depth, int flows, bool onRing, int rings = 1)
    {
        bool sequential = kind is CdmKind.SeqRead or CdmKind.SeqWrite;
        bool writes = kind is CdmKind.SeqWrite or CdmKind.RandomWrite or CdmKind.RandomMix;
        int size = sequential ? Large : Small;
        // On a raw device that keeps no data, the writes go there too; on a file system, to the write file
        string readPath = s_data;
        string writePath = s_rawDevice is not null ? s_data : s_write;
        RingPool pool = NewPool(onRing ? new RingPoolOptions { Rings = rings } : new RingPoolOptions());
        RingFile reader = RingFile.Open(readPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite, pool: pool);
        RingFile? writer = writes ? RingFile.Open(writePath, FileMode.Open, FileAccess.ReadWrite, FileShare.ReadWrite, pool: pool) : null;
        long readLength = s_rawDevice?.Bytes ?? new FileInfo(readPath).Length;
        long writeLength = s_rawDevice?.Bytes ?? new FileInfo(writePath).Length;
        long[] readOffsets = s_offsets;
        long[] writeOffsets = s_rawDevice is not null ? s_offsets : s_writeOffsets;

        return new Setup(() =>
        {
            Task<long> Start(int flow) => onRing ? pool.Run(() => new ValueTask<long>(Flow(flow))) : Task.Run(() => Flow(flow));
            long n = Harness.WaitFor(Task.WhenAll(Enumerable.Range(0, flows).Select(Start))).Sum();
            return (n, n * size);
        }, async () =>
        {
            reader.Dispose();
            writer?.Dispose();
            await pool.DisposeAsync();
        });

        // One flow: depth operations in flight; the oldest is awaited, then replaced (the queue of CrystalDiskMark's thread)
        async Task<long> Flow(int flow)
        {
            var memory = new RingMemory[depth];
            var pending = new ValueTask<int>[depth];
            for (int s = 0; s < depth; s++)
            {
                memory[s] = RingMemory.Allocate(size);
                memory[s].Memory.Span.Fill((byte)s);
            }

            long count = 0;
            int next = flow * 9973; // each flow its own place in the offsets
            long position = sequential ? (readLength / flows) * flow / size * size : 0;
            try
            {
                for (int s = 0; s < depth; s++)
                    pending[s] = Issue(s);
                int slot = 0;
                while (true)
                {
                    await pending[slot];
                    count++;
                    if (Expired)
                        break;
                    pending[slot] = Issue(slot);
                    slot = slot + 1 == depth ? 0 : slot + 1;
                }

                // The others still in flight complete before their memory is freed
                for (int k = 1; k < depth; k++)
                {
                    slot = slot + 1 == depth ? 0 : slot + 1;
                    await pending[slot];
                }
            }
            finally
            {
                foreach (RingMemory m in memory)
                    ((IDisposable)m).Dispose();
            }

            return count;

            ValueTask<int> Issue(int s)
            {
                if (sequential)
                {
                    long length = kind == CdmKind.SeqRead ? readLength : writeLength;
                    long offset = position;
                    position += size;
                    if (position + size > length)
                        position = 0;
                    return kind == CdmKind.SeqRead
                        ? reader.ReadAsync(offset, memory[s].Memory)
                        : writer!.WriteAsync(offset, memory[s].Memory);
                }

                int i = next++;
                bool write = kind == CdmKind.RandomWrite || (kind == CdmKind.RandomMix && i % 10 >= 7);
                if (write)
                    return writer!.WriteAsync(writeOffsets[(uint)i % (uint)writeOffsets.Length] % writeLength, memory[s].Memory);
                return reader.ReadAsync(readOffsets[(uint)i % (uint)readOffsets.Length], memory[s].Memory);
            }
        }
    }
}
