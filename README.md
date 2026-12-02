# DiskRing

Async-only disk I/O for .NET on the **Windows 11 I/O ring** (IoRing, the Windows counterpart of io_uring).
An `await` resumes on the ring thread that completed the I/O whenever that is safe: no thread hop, no
allocation per operation, and nothing to tune.

```csharp
using RingFile file = RingFile.Open(@"data.bin");              // uses RingPool.Shared

using (IoLease page = await file.ReadAsync(offset, 4096))         // zero copy, into a ring-owned buffer
    Parse(page.Span);

await foreach (IoBlock block in file.ReadManyAsync(offsets, 4096)) // random reads, completion order
    Index(block.Index, block.Span);

await foreach (IoBlock chunk in file.ScanAsync())                 // sequential read-ahead, 1 MiB chunks
    Hash(chunk.Span);

await file.WriteAsync(offset, record, writeThrough: true);        // durable 4 KiB commit, 33 µs at p50

await file.ReadScatterAsync(offset, pageFrames);                  // 16 contiguous pages, 16 buffers, 1 request

await using RingWriter writer = file.CreateWriter();             // PipeWriter-shaped sequential writer
await using RingStream stream = RingStream.OpenRead(path);       // for code that takes a Stream
```

Called like this from ordinary thread-pool code, with the default pool, against the best code we could write
with the .NET file APIs (`RandomAccess` on a NoBuffering handle; same machine, .NET 10):

| | Best .NET | DiskRing |
|---|---:|---:|
| Random reads 4 KiB, 512 callers | 917K/s, 22.5 µs of CPU each | **1.09M/s**, 19.8 µs |
| One caller reading block after block | 13K/s, 61 µs of CPU, p50 70 µs | **15K/s**, 21 µs, p50 58 µs |
| 256 callers, 5 µs of CPU per block | 611K/s | **931K/s** |
| Sequential read | 11.6 GB/s (hand-written QD8 pipeline), 3.3 GB/s (`FileStream`) | **13.7 GB/s** (`ScanAsync` or `RingStream`) |
| Random writes 4 KiB | 374K/s | **471K/s** |
| Thread pool busy with CPU work | 36K reads/s, p50 227 µs | **456K/s**, p50 74 µs |
| Thread pool starved by blocking code | 45K reads/s (0 on .NET 11) | **626K/s** |
| 100,000 concurrent callers | 778K/s, 150 MB allocated | **1.05M/s**, 20 MB |

The complete comparison (every API, every shape, .NET 10 and .NET 11) is in
[docs/comparison.md](docs/comparison.md); how the library behaves inside an application is in
[docs/consuming.md](docs/consuming.md).

## Why

io_uring-style APIs submit and complete I/O in batches through rings shared with the kernel. In .NET the
benefit usually disappears in the completion path: each completion is handed to the thread pool, one hop per
I/O. Running continuations on the
thread that reaps completions removes the hop, but lets any slow or blocking continuation stall every other
operation of that ring.

DiskRing resolves that tension with three mechanisms that choose, at every operation, the cheapest path the
situation allows.

## How it works

- **A `RingPool` is the executor.** One dedicated thread per logical processor (up to 32), each owning one
  Windows I/O ring and an inbox for work posted from other threads. One turn of a ring: take the inbox, reap
  completions, submit everything built during the turn in one syscall, sleep when there is nothing to do.
  Every operation is a pooled `IValueTaskSource`: a steady stream of awaits allocates nothing (tested).
- **Adaptive resumption.** The continuation of thread-pool code runs inline on the ring thread while the ring
  has spent less than 100 µs in such continuations during its turn, and goes to the thread pool's
  high-priority queue otherwise. A continuation that holds a ring for more than 400 µs suspends inlining on
  that ring for 100 times its duration; a ring whose handed-over continuations are not started for 1 ms (a
  starved pool) keeps them. Short continuations cost no hop, CPU-heavy ones keep the whole thread pool, and
  blocking code cannot hold a ring for more than about 1 % of its time.
- **Direct I/O for solo flows.** A ring with nothing in flight that receives single operations one after the
  other (a commit loop, a chain of dependent lookups) runs them through a synchronous call on its own file
  object: the thread is woken inside the call, as it would be in a blocking write. The I/O ring is used when
  there is something to batch.
- **Code that asks for a ring keeps it.** `pool.Run(...)` and `pool.ForEachRing(...)` start code on a ring
  thread, under its `SynchronizationContext`: every await comes back to that ring, and nothing is ever handed
  to the thread pool. The lowest cost per operation, for code that never blocks.
- **Scans own their read-ahead.** `ScanAsync` and `RingStream` read 1 MiB chunks into their own window
  (about 8 MiB in flight) and the ring refills it while the consumer works; leases and `ReadManyAsync` use
  the ring's buffers.
- **One file object per ring.** Writes through one file object serialize in the kernel: each ring reopens
  the file for itself when the share mode allows it.

## Performance

Ryzen 9 7950X (16C/32T), Samsung 9100 PRO 4 TB (PCIe 5.0), Windows 11 build 26300 with HVCI, BitLocker and
an EDR that inspects every write. Cold cache, every block read verified, writes include a durable flush,
median of 3. Throughput, then CPU per operation in µs (benchmark process + DPC and interrupts).

| Scenario (.NET 10) | `FileStream` | Memory-mapped | Best .NET (`RandomAccess`, NoBuffering) | DiskRing from the thread pool, default pool | DiskRing on the rings, tuned pool |
|---|---:|---:|---:|---:|---:|
| Random read 4 KiB | 191K · 58 | 181K · 34 | 917K · 22.5 | 1.09M · 19.8 | **1.12M** · 19.4 |
| Sequential read 1 MiB | 6.28 GB/s · 109 | 2.33 GB/s · 329 | 11.58 GB/s · 121 | 13.72 GB/s · 96 | **13.80 GB/s** · 50 |
| Random write 4 KiB | 30K · 41 | 38K · 34 | 374K · 57 | 471K · 40 | **476K** · 39 |
| Sequential rewrite 1 MiB | 3.67 GB/s · 340 | 1.67 GB/s · 543 | 12.15 GB/s · 446 | **12.75 GB/s** · 253 | 11.65 GB/s · 238 |
| New file, 1 MiB writes | 3.19 GB/s · 334 | | **5.93 GB/s** · 275 | 5.58 GB/s · 228 | 5.73 GB/s · 207 |
| Durable 4 KiB commits, 1 writer | 1.2K · 136 | | **27K** · 24 | 24K · 23 | 25K · 22 |
| Durable 4 KiB commits, 16 writers | | | **235K** · 43 | 229K · 46 | 226K · 45 |

- **Reads and random writes: DiskRing wins**, by 1.2x to 1.3x against the best .NET code and by 2x to 15x
  against what most code uses (`FileStream`, buffered `RandomAccess`, memory-mapped files), for less CPU per
  operation. The default mode, called from the thread pool, is within 3 % of code hand-placed on the rings.
- **Sequential writes: at the device ceiling**, like the best .NET code, with about half the CPU.
- **Where it does not win:** creating a file (0.94-0.97x), durable commits (0.94x for one writer, 0.98x for
  sixteen: the best .NET code there is a synchronous write on a NoBuffering + WriteThrough handle), and
  blocking callers, for whom the synchronous .NET API stays the fastest (660K reads/s from 64 threads, vs 477K
  blocking on DiskRing and 455K blocking on `RandomAccess.ReadAsync`).
- "Best .NET" needs the undocumented `(FileOptions)0x20000000` (NoBuffering) and, for sequential reads, a
  hand-written pipeline of 8 overlapping requests.
- **.NET 10, .NET 11 and .NET 11 with runtime async give the same numbers** within noise on every scenario:
  the kernel path dominates. One difference matters to applications: next to a busy or starved thread pool,
  `RandomAccess.ReadAsync` loses more on .NET 11 (36K to 10K reads/s with a p50 of 3.2 ms, and 45K to 0, and
  twice the CPU per read for a single caller) while DiskRing does not depend on the pool (456-490K and
  620-626K on all three).

## Using it well

[docs/consuming.md](docs/consuming.md) is the guide. The essentials:

- **Never block a ring thread on purpose.** In the default mode a blocking continuation is contained (the
  ring stops inlining for 100 times its duration); in code started with `pool.Run`/`ForEachRing`, or with
  `ResumeCallersOnRing`, it stalls the ring, and waiting synchronously there for an operation of that same
  ring is a deadlock.
- **After an `await` you may be on a `DiskRing ring N` thread.** Async code that is correct on any thread is
  correct there. That continuation runs without a `SynchronizationContext`: awaiting a timer or a socket
  takes it wherever those continue, not back to the ring.
- **Dispose every `IoLease` exactly once**, and soon: a lease holds one of the ring's buffers.
  `IoBlock`s of an enumeration are borrowed until the next iteration.
- **Unbuffered files** (the default) need sector-aligned offsets, lengths and memory. Use leases, or
  `RingMemory.Allocate` for your own memory.
- **Open writable files with `FileShare.ReadWrite`** so that each ring gets its own file object.
- **Do not mix cached and uncached access to the same file**: once NTFS has a cache section for a file,
  uncached I/O on it can drop from 390K to 8K IOPS ([docs/experiments.md](docs/experiments.md), E-04).
- **Bound your own concurrency** if latency must be bounded: the library queues without limit (100,000
  waiting callers cost 20 MB and no throughput).
- `pool.GetStatistics()` tells how your code meets the rings: continuations run inline or handed to the
  thread pool, overruns (CPU-heavy or blocking code after an await), thread-pool stalls.

## API

| Type | Role |
|---|---|
| `RingPool` | The executor: `Shared`, `Run`, `ForEachRing`, `GetStatistics`, `DisposeAsync`. |
| `RingPoolOptions` | `Rings` (default: one per logical processor, up to 32), `Depth` (operations in flight per ring), `Buffers` x `BufferSize` (lease memory per ring, committed on first use), `SpinBeforeSleep`, `ResumeCallersOnRing` (always resume callers on the ring). |
| `RingFile` | `Open`, `ReadAsync` (lease or caller memory), `WriteAsync` (optional write-through), `ReadScatterAsync` / `WriteGatherAsync` (a contiguous range to or from separate 4 KiB pages in one request), `FlushAsync`, `ReadManyAsync`, `ScanAsync`, `CreateWriter`, `CreateReadStream` / `CreateWriteStream`, `Preallocate`, `TrySetValidLength`, `TryEnableBypassIo`. |
| `IoLease` / `IoBlock` | A read result in ring memory: owned (dispose it) / borrowed from an enumeration. |
| `RingWriter` | Sequential write-behind: `GetSpan`/`Advance`, `FlushAsync` (back-pressure), `WriteAsync`, `CompleteAsync`. `parallelism` spreads its writes over several rings. |
| `RingStream` | A `Stream` for code that takes one: `RingStream.OpenRead`/`OpenWrite`, or `RingFile.CreateReadStream` (seekable, read-ahead) / `CreateWriteStream` (write-behind). Async only; `CopyToAsync` hands the chunks to the destination without a copy. |
| `RingMemory` | 4 KiB-aligned native memory, already pinned. |
| `RingPoolStatistics` | Counters of a pool: operations, direct operations, inline and handed-over continuations, overruns, thread-pool stalls, submissions, sleeps. |

The public surface is tracked in [src/DiskRing/PublicAPI.Unshipped.txt](src/DiskRing/PublicAPI.Unshipped.txt).
Targets `net8.0`, `net10.0` and `net11.0`; requires 64-bit Windows 11 (22H2 or later for writes, 24H2 for
scatter/gather).

## Build, test, measure

```powershell
dotnet test tests/DiskRing.Tests -c Release                                  # 52 tests on net8.0, net10.0, net11.0
dotnet run -c Release -f net10.0-windows --project bench/DiskRing.Bench -- quick              # inner loop: CPU per op (~2 min)
dotnet run -c Release -f net10.0-windows --project bench/DiskRing.Bench -- quick --filter i.  # integration scenarios (~10 min)
dotnet run -c Release -f net10.0-windows --project bench/DiskRing.Bench -- bench              # campaign vs every .NET API (~10 min)
dotnet run -c Release -f net10.0-windows --project bench/DiskRing.Bench -- matrix --campaign a.json,b.json --quick x.json,y.json --out docs/comparison.md
dotnet build bench/DiskRing.Bench -c Release -f net11.0-windows -p:RuntimeAsync=true          # .NET 11 with runtime async, in bin/rtasync
```

Benchmarks default to `<bench dir>` (`--dir` to change it) and create about 110 GB of test files.
`quick` measures exact process cycles plus DPC/interrupt time, prints a noise gate (other processes burning
CPU), a line per case, and a watchdog dump if a case stalls. Results go to `bench/results/`; `matrix` merges
campaign and integration results of several runtimes into the comparison document.

`tools/trace.ps1` records a kernel trace of one benchmark case (elevated terminal) and `tools/EtlSummary`
breaks it down per context, module and function. The lab notebook, with every experiment and decision, is
[docs/experiments.md](docs/experiments.md).

## Status

Experimental (0.3.0-preview). Not done: a fallback backend for Windows 10 and Windows Server (the same
executor on classic overlapped I/O measured within a few percent), admission control, measurements on an
unencrypted volume (BypassIO is blocked by BitLocker on the test machine). License: MIT.
