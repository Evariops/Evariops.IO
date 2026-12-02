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

await foreach (IoBlock chunk in file.ScanAsync())                 // read-ahead that follows the consumer
    Hash(chunk.Span);

await file.WriteAsync(offset, record, writeThrough: true);        // durable 4 KiB commit, 40 µs at p50

await file.ReadScatterAsync(offset, pageFrames);                  // 16 contiguous pages, 16 buffers, 1 request

await using RingWriter writer = file.CreateWriter();             // PipeWriter-shaped sequential writer
await using RingStream stream = RingStream.OpenRead(path);       // for code that takes a Stream
```

Called like this from ordinary thread-pool code, with the default pool, against the best code we could write
with the .NET file APIs (`RandomAccess` on a NoBuffering handle; same machine, .NET 10):

| | Best .NET | DiskRing |
|---|---:|---:|
| Random reads 4 KiB, 512 callers | 931K/s, 22.7 µs of CPU each | **1.07M/s**, 20.4 µs |
| One caller reading block after block | 13K/s, 61 µs of CPU, p50 70 µs | **15K/s**, 20 µs, p50 57 µs |
| 256 callers, 5 µs of CPU per block | 603K/s | **953K/s** |
| Sequential read | 11.6 GB/s (hand-written QD8 pipeline), 3.3 GB/s (`FileStream`) | **13.7 GB/s** (`ScanAsync` or `RingStream`) |
| Random writes 4 KiB | 373K/s | **486K/s** |
| Thread pool busy with CPU work | 46K reads/s, p50 234 µs | **673K/s**, p50 86 µs |
| Thread pool starved by blocking code | 20K reads/s (0 on .NET 11) | **626K/s** |
| 100,000 concurrent callers | 716K/s, 150 MB allocated | **1.09M/s**, under 10 MB |

Every option is at its default in that column, and every default was chosen by sweeping it against these
scenarios. The complete comparison (every API, every shape, .NET 10 and .NET 11) is in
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
- **A caller that finds its ring asleep submits its own operation.** The kernel's submission work then runs
  on the caller's processor, as with a plain `ReadFile`, and the ring thread only wakes for the completion.
  Code whose continuations run on the thread pool costs what `RandomAccess.ReadAsync` costs (211K reads/s at
  16 callers, against 176K through the inbox).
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
- **Scans read ahead as far as their consumer needs.** `ScanAsync` and `RingStream` start with one 128 KiB
  chunk in flight; each time the consumer has to wait for the device it gets one more operation in flight
  (up to 4) and chunks twice as large (up to 4 MiB). A fast consumer reaches the device ceiling at 56 µs of
  CPU per MiB; a slow one (a server streaming files to its clients) keeps 256 KiB per scan.
- **One file object per ring.** Writes through one file object serialize in the kernel: each ring reopens
  the file for itself, which the default share mode of a file opened for writing allows.

## Performance

Ryzen 9 7950X (16C/32T), Samsung 9100 PRO 4 TB (PCIe 5.0), Windows 11 build 26300 with HVCI, BitLocker and
an EDR that inspects every write. Cold cache, every block read verified, writes include a durable flush,
median of 3. Throughput, then CPU per operation in µs (benchmark process + DPC and interrupts).

| Scenario (.NET 10) | `FileStream` | Memory-mapped | Best .NET (`RandomAccess`, NoBuffering) | DiskRing from the thread pool, default pool | DiskRing on the rings, tuned pool |
|---|---:|---:|---:|---:|---:|
| Random read 4 KiB | 192K · 59 | 188K · 32 | 931K · 22.7 | 1.07M · 20.4 | **1.13M** · 19.6 |
| Sequential read 1 MiB | 6.27 GB/s · 114 | 2.35 GB/s · 348 | 11.55 GB/s · 105 | **13.74 GB/s** · 56 | 13.68 GB/s · 51 |
| Random write 4 KiB | 30K · 39 | 38K · 34 | 373K · 56 | **486K** · 40 | 479K · 42 |
| Sequential rewrite 1 MiB | 3.68 GB/s · 353 | 1.70 GB/s · 550 | **12.58 GB/s** · 380 | 12.22 GB/s · 267 | 11.71 GB/s · 214 |
| New file, 1 MiB writes | 3.22 GB/s · 312 | | **5.82 GB/s** · 249 | 5.77 GB/s · 241 | 5.45 GB/s · 220 |
| Durable 4 KiB commits, 1 writer | 1.2K · 152 | | **27K** · 22 | 24K · 28 | 25K · 22 |
| Durable 4 KiB commits, 16 writers | | | **237K** · 43 | 216K · 42 | 218K · 43 |

- **Reads and random writes: DiskRing wins**, by 1.15x to 1.3x against the best .NET code and by 2x to 16x
  against what most code uses (`FileStream`, buffered `RandomAccess`, memory-mapped files), for less CPU per
  operation. The default mode, called from the thread pool, is within 5 % of code hand-placed on the rings.
- **Sequential writes: at the device ceiling**, like the best .NET code: 0.97x rewriting a file, for 30 % less
  CPU, and 0.99x creating one. The two trade places from one run to the next.
- **Where it does not win:** durable commits (0.90x for one writer, 0.92x for sixteen: the best .NET code
  there is a synchronous write on a NoBuffering + WriteThrough handle), and blocking callers, for whom the
  synchronous .NET API stays the fastest (662K reads/s from 64 threads, vs 461K blocking on DiskRing and 468K
  blocking on `RandomAccess.ReadAsync`).
- "Best .NET" needs the undocumented `(FileOptions)0x20000000` (NoBuffering) and, for sequential reads, a
  hand-written pipeline of 8 overlapping requests.
- **.NET 10, .NET 11 and .NET 11 with runtime async give the same numbers** within 5 % on every I/O-bound
  scenario: the kernel path dominates. One difference matters to applications: next to a busy or starved
  thread pool, `RandomAccess.ReadAsync` loses more on .NET 11 (46K to 11K reads/s with a p50 of 3.3 ms, 20K
  to 0, and twice the CPU per read for a single caller) while DiskRing does not depend on the pool (673-697K
  and 599-626K on all three).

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
- **Leave the share mode of writable files at its default** (`FileShare.ReadWrite`), so that each ring gets
  its own file object: with `FileShare.Read`, 256 writers drop from 484K to 237K writes/s.
- **Do not mix cached and uncached access to the same file**: once NTFS has a cache section for a file,
  uncached I/O on it can drop from 390K to 8K IOPS ([docs/experiments.md](docs/experiments.md), E-04).
- **Bound the backlog if latency must be bounded.** By default the library queues without limit: 100,000
  waiting callers cost under 10 MB and no throughput, but when requests arrive faster than the device serves
  them, latency is the backlog (1M requests/s on 4 rings: 232K/s served, p50 1 s). `QueueLimit` refuses
  operations beyond a backlog per ring with `RingOverloadedException` (p50 3.6 ms); a server that looks at
  `pool.Waiting` before it starts a request sheds for free (275K/s served, p50 2 ms, p99 5 ms).
- `pool.GetStatistics()` tells how your code meets the rings: continuations run inline or handed to the
  thread pool, overruns (CPU-heavy or blocking code after an await), thread-pool stalls, operations submitted
  by their caller, refused, in flight and waiting.

## API

| Type | Role |
|---|---|
| `RingPool` | The executor: `Shared`, `Run`, `ForEachRing`, `Waiting` (operations not yet submitted), `GetStatistics`, `DisposeAsync`. |
| `RingPoolOptions` | `Rings` (default: one per logical processor, up to 32), `Depth` (operations in flight per ring, 64), `Buffers` x `BufferSize` (lease memory per ring, 32 x 64 KiB committed on first use), `QueueLimit` (operations that may wait for one ring; 0, the default: no limit), `SpinBeforeSleep`, `ResumeCallersOnRing` (always resume callers on the ring). |
| `RingFile` | `Open`, `ReadAsync` (lease or caller memory), `WriteAsync` (optional write-through), `ReadScatterAsync` / `WriteGatherAsync` (a contiguous range to or from separate 4 KiB pages in one request), `FlushAsync`, `ReadManyAsync`, `ScanAsync`, `CreateWriter`, `CreateReadStream` / `CreateWriteStream`, `Preallocate`, `TrySetValidLength`, `TryEnableBypassIo`. |
| `IoLease` / `IoBlock` | A read result in ring memory: owned (dispose it) / borrowed from an enumeration. |
| `RingWriter` | Sequential write-behind: `GetSpan`/`Advance`, `FlushAsync` (back-pressure), `WriteAsync`, `CompleteAsync`. `parallelism` spreads its writes over several rings. |
| `RingStream` | A `Stream` for code that takes one: `RingStream.OpenRead`/`OpenWrite`, or `RingFile.CreateReadStream` (seekable, read-ahead) / `CreateWriteStream` (write-behind). Async only; `CopyToAsync` hands the chunks to the destination without a copy. |
| `RingMemory` | 4 KiB-aligned native memory, already pinned. |
| `RingPoolStatistics` | Counters of a pool: operations, direct operations, inline and handed-over continuations, overruns, thread-pool stalls, submissions (and those made by callers), sleeps, refused operations; gauges: in flight, waiting. |
| `RingOverloadedException` | An operation refused because its ring's backlog reached `QueueLimit`. |

The public surface is tracked in [src/DiskRing/PublicAPI.Unshipped.txt](src/DiskRing/PublicAPI.Unshipped.txt).
Targets `net8.0`, `net10.0` and `net11.0`; requires 64-bit Windows 11 (22H2 or later for writes, 24H2 for
scatter/gather).

## Build, test, measure

```powershell
dotnet test tests/DiskRing.Tests -c Release                                  # 57 tests on net8.0, net10.0, net11.0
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
executor on classic overlapped I/O measured within a few percent), packing flows on fewer rings when the
load is light (half the CPU per read, at the price of latency today), measurements on an unencrypted volume
(BypassIO is blocked by BitLocker on the test machine). License: MIT.
