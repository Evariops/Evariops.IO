# DiskRing

Async-only disk I/O for .NET on the **Windows 11 I/O ring** (IoRing, the Windows counterpart of io_uring).
Awaits resume on the ring thread that completed the I/O: no thread hop and no allocation per operation.

```csharp
await using var pool = new RingPool(new RingPoolOptions { Rings = 4, Depth = 128, Buffers = 128, BufferSize = 4096 });
using RingFile file = RingFile.Open(@"data.bin", pool: pool);

using (IoLease page = await file.ReadAsync(offset, 4096))         // zero copy, into a ring-owned buffer
    Parse(page.Span);

await foreach (IoBlock block in file.ReadManyAsync(offsets))      // random reads, completion order
    Index(block.Index, block.Span);

await foreach (IoBlock chunk in file.ScanAsync())                 // sequential read-ahead, file order
    Hash(chunk.Span);

await file.WriteAsync(offset, record, writeThrough: true);        // durable 4 KiB commit, ~41 µs at p50

await file.ReadScatterAsync(offset, pageFrames);                  // 16 contiguous pages into 16 page buffers, 1 request

await using RingWriter writer = file.CreateWriter();             // PipeWriter-shaped sequential writer
```

Fastest form: run the pipeline **on** a ring thread, so every await resumes inline:

```csharp
Value[] values = await pool.Run(async () =>
{
    var results = new Value[keys.Length];
    for (int i = 0; i < keys.Length; i++)
        results[i] = await LookupAsync(file, keys[i]);   // dependent reads, no thread hop between them
    return results;
});
```

## Why

io_uring-style APIs submit and complete I/O in batches through rings shared with the kernel. In .NET the
benefit usually disappears in the completion path: each completion is handed to the thread pool, one hop per
I/O.

DiskRing keeps the async model and moves the continuation instead: each ring has a dedicated thread, and an
`await` issued from that thread resumes inline on it when the completion is reaped. On a ring thread, an
awaited read costs the same CPU as the synchronous pull loop of the proof of concept (measured: 0.50 vs 0.49
µs/op on the floor, 10.0-10.5 vs 10.3 µs/op on a real NVMe read).

## How it works

- **A `RingPool` is the executor.** A few dedicated threads, each owning one Windows I/O ring, a slab of
  aligned, pinned, kernel-registered buffers, and an inbox for work posted from other threads.
- **One turn of a ring:** drain the inbox, reap completions (resuming their awaiters inline, which issue new
  operations), submit everything built during the turn in one syscall, then sleep on "completion OR inbox".
- **Every operation is a pooled `IValueTaskSource`**: a steady stream of awaits allocates nothing (tested).
- **Called from any other thread**, an operation goes to the next ring's inbox and its awaiter resumes on the
  thread pool: two thread handoffs, so it costs about what `RandomAccess.ReadAsync` costs. Set
  `ResumeCallersOnRing` to resume those awaiters on the ring instead: the calling code then stays on the ring
  (880K random reads/s from 256 thread-pool tasks on 16 rings, vs 856K for `ReadAsync`, with 16 % less CPU).
- **Streams adapt to their consumer:** on a ring thread, `ScanAsync`/`ReadManyAsync` return ready blocks
  synchronously; elsewhere the ring keeps the read window full on its own and the consumer only waits when no
  block is ready.
- **Scale out with rings, not with QD:** the kernel I/O path costs several µs per operation, so one ring tops
  out around 110-135K random 4K reads per core; 32 rings reach 1.05M+.

## Performance

Ryzen 9 7950X (16C/32T), Samsung 9100 PRO 4 TB (PCIe 5.0), Windows 11 build 26300 with HVCI and BitLocker,
.NET 10. Cold cache, every block read verified, writes include a durable flush, median of 3. Full report:
bench/results/20261202-0949.md (sequential rewrite:
20261202-0951.md); lab notebook: [docs/experiments.md](docs/experiments.md).

| Scenario | DiskRing | Best .NET API | Throughput | CPU per op |
|---|---|---|---:|---:|
| Random read 4 KiB | **1,082,724 IOPS** (32 rings) | 848,525 (`RandomAccess.ReadAsync`, NoBuffering, QD512) | **1.28x** | 20.0 vs 23.1 µs |
| Sequential read 1 MiB | **14.68 GB/s** (1 ring) | 11.71 GB/s (`ReadAsync`, NoBuffering, QD8) | **1.25x** | 42 vs 104 µs |
| Random write 4 KiB | **467,664 IOPS** (32 rings) | 372,813 (32 synchronous threads, NoBuffering) | **1.25x** | 41 vs 55 µs |
| WAL: 4 KiB commits, each durable, 1 writer | **20,623/s**, p50/p99 44/90 µs | 15,058/s, 63/114 µs (write-through handle) | **1.37x** | 28 vs 54 µs |
| WAL, 16 writers² | 205,760/s (8 rings) | 227,979/s (16 synchronous threads) | 0.90x | 35 vs 47 µs |
| Sequential rewrite 1 MiB | 11.05 GB/s (4 rings) | 11.50 GB/s (`WriteAsync`, NoBuffering, QD8) | 0.96x | 250 vs 506 µs |
| New file, 1 MiB writes | 5.21 GB/s (8 rings) | 5.39 GB/s (`WriteAsync`, NoBuffering, QD8) | 0.97x | 262 vs 277 µs |
| `Stream.CopyToAsync` of a whole file¹ | **14.10 GB/s** (`RingStream`) | 3.34 GB/s (`FileStream`, 1 MiB copy buffer) | **4.2x** | 98 vs 134 µs/MiB |

¹ `quick --filter t.`, mean of 3, into `Stream.Null`. With its defaults (80 KiB copy buffer), `FileStream` reads
1.45 GB/s at 577 µs/MiB: 9.7x slower.
² Rerun of the WAL group with more shapes: 20261202-0954.md.

- **Reads: DiskRing wins everywhere**, with 2.5x less CPU on scans. Against what most code uses (`FileStream`,
  buffered `RandomAccess`, memory-mapped files), the gap is 5.8x on random reads (vs 187K IOPS) and 2.7x on
  scans (vs 5.42 GB/s).
- **Writes: DiskRing wins random writes and single-writer commits**, now that each ring writes through its own
  file object (K-14). Sequential writes run at the device ceiling, like the best .NET code, with half the CPU.
  Many concurrent durable commits still trail synchronous threads (0.90x), for 25 % less CPU per commit.
- "Best .NET" needs the undocumented `(FileOptions)0x20000000` (NoBuffering); `MemoryMappedFile` reaches
  131K IOPS and 1.94 GB/s cold.

## Usage rules

- **Never block a ring thread** (code started with `pool.Run`/`ForEachRing`, or resumed by an await on a
  ring): it would freeze every operation of that ring. `ConfigureAwait(false)` leaves the ring.
- **Dispose every `IoLease` exactly once**: an undisposed lease keeps a ring buffer out of circulation.
  `IoBlock`s of an enumeration are borrowed and returned automatically.
- **Unbuffered files** (the default) need sector-aligned offsets, lengths and memory addresses. Use
  `IoLease` buffers or `RingMemory.Allocate` for your own memory.
- **Open writable files with `FileShare.ReadWrite`** when several rings write to them: each ring then gets its
  own file object. Writes through one file object serialize in the kernel (235K vs 338K random 4K writes on
  8 rings); with a stricter share mode the rings fall back to one shared handle.
- **Where your code runs decides the cost:** on a ring (`Run`, `ForEachRing`, or `ResumeCallersOnRing`) an
  operation costs ~10 µs of CPU end to end on the test machine; from the thread pool without
  `ResumeCallersOnRing`, ~23 µs, like `RandomAccess.ReadAsync`.
- **Do not mix cached and uncached access to the same file**: once NTFS has a cache section for a file,
  uncached I/O on it can drop from 390K to 8K IOPS (see `docs/experiments.md`, E-04).
- `RingFile.Dispose` closes the handle: every operation on the file must have completed. Dispose a pool after
  its leases.
- Opening a file and changing its length are synchronous metadata calls, like `File.OpenHandle`.

## API

| Type | Role |
|---|---|
| `RingPool` | The executor: `Shared`, `Run`, `ForEachRing`, `DisposeAsync`. |
| `RingPoolOptions` | `Rings` (default: one per physical core, up to 16), `Depth` (operations in flight per ring), `Buffers` x `BufferSize` (ring-owned memory), `SpinBeforeSleep` (latency vs CPU), `ResumeCallersOnRing`. |
| `RingFile` | `Open`, `ReadAsync` (lease or caller memory), `WriteAsync` (optional write-through), `ReadScatterAsync` / `WriteGatherAsync` (a contiguous range to or from separate 4 KiB pages in one request), `FlushAsync`, `ReadManyAsync`, `ScanAsync`, `CreateWriter`, `Preallocate`, `TrySetValidLength`, `TryEnableBypassIo`. |
| `IoLease` / `IoBlock` | A read result in a ring buffer: owned (dispose it) / borrowed from an enumeration. |
| `RingWriter` | Sequential write-behind: `GetSpan`/`Advance`, `FlushAsync` (back-pressure), `WriteAsync`, `CompleteAsync`. `parallelism` spreads its writes over several rings. |
| `RingStream` | A `Stream` for code that takes one (`CopyToAsync`, hashing, serializers, HTTP responses): `RingStream.OpenRead`/`OpenWrite`, or `RingFile.CreateReadStream` (seekable, read-ahead) / `CreateWriteStream` (write-behind). Async only; `CopyToAsync` hands ring buffers to the destination without a copy. |
| `RingMemory` | 4 KiB-aligned native memory, already pinned. |

The public surface is tracked in [src/DiskRing/PublicAPI.Unshipped.txt](src/DiskRing/PublicAPI.Unshipped.txt).
Targets `net8.0` and `net10.0`; requires 64-bit Windows 11 (22H2 or later for writes).

## Build, test, measure

```powershell
dotnet test tests/DiskRing.Tests -c Release                                # 43 tests, net8.0 and net10.0
dotnet run -c Release --project bench/DiskRing.Bench -- quick             # inner loop: CPU per op, 5 reps (~3 min)
dotnet run -c Release --project bench/DiskRing.Bench -- quick --filter m  # multi-ring scaling
dotnet run -c Release --project bench/DiskRing.Bench -- compare a.json b.json
dotnet run -c Release --project bench/DiskRing.Bench -- bench             # full campaign vs every .NET API (~8 min, ~230 GB written)
```

Benchmarks default to `<bench dir>` (`--dir` to change it) and create ~100 GB of test files.
`quick` measures exact process cycles plus DPC/interrupt time, prints a noise gate (other processes burning
CPU), a line per case, and a watchdog dump if a case stalls. Results go to `bench/results/` as Markdown/JSON.

`tools/trace.ps1` records a kernel trace of one benchmark case (elevated terminal) to answer the open
questions in the lab notebook.

## Status

Experimental (0.2.0-preview). Not done yet: a fallback backend for Windows 10 and
Windows Server, unencrypted-volume measurements (BypassIO is blocked by BitLocker on the test machine).
License: MIT.
