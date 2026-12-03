# DiskRing

Async-only disk I/O for .NET on the kernel's I/O ring: the **Windows 11 I/O ring** (IoRing) and **io_uring**
on Linux. An `await` resumes on the ring thread that completed the I/O whenever that is safe: no thread hop, no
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

await using RingLog log = file.CreateLog(start, length);          // group commit for many concurrent writers
long at = await log.AppendAsync(record);                          // durable once this returns

await file.ReadScatterAsync(offset, pageFrames);                  // 16 contiguous pages, 16 buffers, 1 request

await using RingWriter writer = file.CreateWriter();             // PipeWriter-shaped sequential writer
await using RingStream stream = RingStream.OpenRead(path);       // for code that takes a Stream
```

## Performance at a glance

Called like this from ordinary thread-pool code, with the default pool, against the best code we could write
with the .NET file APIs (`RandomAccess` on a NoBuffering handle), .NET 10. Throughput, then CPU per operation.

| Scenario | Windows: best .NET | Windows: DiskRing | Linux: best .NET | Linux: DiskRing |
|---|---:|---:|---:|---:|
| One caller reading block after block | 13K/s · 61 µs | **15K/s** · 20 µs | 10K/s · 102 µs | **13K/s** · 16 µs |
| Hundreds of callers reading 4 KiB | 931K/s | **1.07M/s** | 251K/s | **1.21M/s** |
| Sequential read | 11.6 GB/s (3.3 with `FileStream`) | **13.7 GB/s** | 2.37 GB/s (`FileStream`) | **15.6 GB/s** |
| 256 writers, 4 KiB | 373K/s | **486K/s** | 267K/s | **1.17M/s** |
| Durable commits, 256 committers | 545K/s · 51 µs | **1.36M/s** · 10 µs (`RingLog`) | | |
| Readers next to a busy thread pool | 46K/s | **673K/s** | 281K/s | **663K/s** |
| Readers next to a starved thread pool | 20K/s (0 on .NET 11) | **626K/s** | 226K/s | **714K/s** |
| Sequential read next to a starved thread pool | 1 MiB/s (`FileStream`) | **11.6 GB/s** | | **15.9 GB/s** |
| 256 readers, a full garbage collection every 100 ms | 735K/s | **954K/s** | 269K/s | **898K/s** |
| 100,000 concurrent callers | 716K/s, 150 MB allocated | **1.09M/s**, under 10 MB | 316K/s | **1.12M/s** |

Windows: Samsung 9100 PRO with BitLocker and an EDR. Linux: WSL 2 with 16 virtual processors on the same machine, a
RAM-backed device with a 50 µs latency (the software path, not a drive); .NET has no asynchronous file I/O there.
Every option is at its default, and every default was chosen by sweeping it against these scenarios.

- **[docs/performance.md](docs/performance.md)**: the numbers by scenario, where DiskRing does not win, and how they were measured.
- [docs/comparison.md](docs/comparison.md) and [docs/comparison-linux.md](docs/comparison-linux.md): every API and shape, runtime by runtime.
- [docs/consuming.md](docs/consuming.md): how the library behaves inside an application.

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
  I/O ring (IoRing on Windows, io_uring on Linux) and an inbox for work posted from other threads. One turn of a ring: take the inbox, reap
  completions, submit everything built during the turn in one syscall, sleep when there is nothing to do.
  Every operation is a pooled `IValueTaskSource`: a steady stream of awaits allocates nothing (tested).
- **No lock anywhere.** A ring's state belongs to its thread; other threads reach it through lock-free
  structures: an inbox that costs one CAS per post, a bitmap for the buffers they give back, a tagged stack of
  pooled operations. `RingLog` writers reserve their place and copy their records in parallel (1.36M durable
  commits/s at 256 committers). No thread ever waits for another one, only for the kernel; a test fails if the
  assembly references a lock, a blocking wait or a concurrent collection, and the races found in the lock-free
  protocols are replayed by tests that hold one thread inside the window.
- **Adaptive resumption.** The continuation of thread-pool code runs inline on the ring thread while the ring
  has spent less than 100 µs in such continuations during its turn, and goes to the thread pool's
  high-priority queue otherwise. A continuation that holds a ring for more than 400 µs suspends inlining on
  that ring for 100 times its duration; a ring whose handed-over continuations are not started for 1 ms (a
  starved pool) keeps them. Short continuations cost no hop, CPU-heavy ones keep the whole thread pool, and
  blocking code cannot hold a ring for more than about 1 % of its time. A garbage collection is not held against
  the continuation it interrupted.
- **A starved thread pool stops nobody.** The consumer of a scan or a stream, a log appended from thread-pool
  code: some awaiters always resume through the pool. When it starts nothing for 100 ms, threads of the library
  take over what was bound for it, and what it never started, until it works again (a scan next to a pool whose
  every worker is blocked: 11.6 GB/s, against 32 MiB/s before and 1 MiB/s for `FileStream`).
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
  CPU per MiB; a slow one (a server streaming files to its clients) keeps 256 KiB per scan. A range of at most
  1 MiB (a small file) is read in one request.
- **One file object per ring.** Writes through one file object serialize in the kernel: each ring reopens
  the file for itself, which the default share mode of a file opened for writing allows. A file opened for
  reading does so only after 256 operations: a small file read once costs one open.

## Using it well

[docs/consuming.md](docs/consuming.md) is the guide. The essentials:

- **Never block on an operation.** DiskRing is asynchronous only: `.Result`, `.Wait()` and
  `.GetAwaiter().GetResult()` on one of its operations are not supported, and a `RingStream` is closed with
  `await using` (`Dispose` throws on an open stream). The package ships an analyzer that reports both at
  compile time, as errors (`DR0001`, `DR0002`). Code that cannot be asynchronous should use .NET's
  synchronous file API for that path.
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
  thread pool, overruns (CPU-heavy or blocking code after an await), thread-pool stalls, operations refused,
  in flight and waiting.

## API

| Type | Role |
|---|---|
| `RingPool` | The executor: `Shared`, `Run`, `ForEachRing`, `Waiting` (operations not yet submitted), `GetStatistics`, `DisposeAsync`. |
| `RingPoolOptions` | `Rings` (default: one per logical processor, up to 32), `Depth` (operations in flight per ring, 64), `Buffers` x `BufferSize` (lease memory per ring, 32 x 64 KiB committed on first use), `QueueLimit` (operations that may wait for one ring; 0, the default: no limit), `SpinBeforeSleep`, `ResumeCallersOnRing` (always resume callers on the ring). |
| `RingFile` | `Open`, `ReadAsync` (lease or caller memory), `WriteAsync` (optional write-through), `ReadScatterAsync` / `WriteGatherAsync` (a contiguous range to or from separate 4 KiB pages in one request), `FlushAsync`, `ReadManyAsync`, `ScanAsync`, `CreateWriter`, `CreateReadStream` / `CreateWriteStream`, `Preallocate`, `TrySetValidLength`, `TryEnableBypassIo`. |
| `IoLease` / `IoBlock` | A read result in ring memory: owned (dispose it) / borrowed from an enumeration. |
| `RingWriter` | Sequential write-behind: `GetSpan`/`Advance`, `FlushAsync` (back-pressure), `WriteAsync`, `CompleteAsync`. `parallelism` spreads its writes over several rings. |
| `RingLog` | A durable append-only log (`RingFile.CreateLog`): `AppendAsync` returns a record's offset once it is durable; concurrent records share write-through writes (group commit). |
| `RingStream` | A `Stream` for code that takes one: `RingStream.OpenRead`/`OpenWrite`, or `RingFile.CreateReadStream` (seekable, read-ahead) / `CreateWriteStream` (write-behind). Async only, closed with `await using`; `CopyToAsync` hands the chunks to the destination without a copy. |
| `RingMemory` | 4 KiB-aligned native memory, already pinned. |
| `RingPoolStatistics` | Counters of a pool: operations, direct operations, inline and handed-over continuations, overruns, thread-pool stalls, submissions (and those made by callers), sleeps, refused operations, kernel calls, wake-ups, wait timeouts; gauges: in flight, waiting, active rings. `RingPool.Backend` names the engine. |
| `RingOverloadedException` | An operation refused because its ring's backlog reached `QueueLimit`. |

The public surface is tracked in [src/DiskRing/PublicAPI.Unshipped.txt](src/DiskRing/PublicAPI.Unshipped.txt).
Targets `net8.0`, `net10.0` and `net11.0`; requires 64-bit Windows 11 (22H2 or later for writes, 24H2 for
scatter/gather) or 64-bit Linux: io_uring on 6.1 or later (6.18 recommended), and blocking calls on worker
threads where io_uring is not available to the process.

## Linux (io_uring)

The same library, the same API and the same executor run on Linux: the ring engine underneath is io_uring,
driven through raw system calls (no liburing, no native dependency). What differs:

- `RingFileOptions.Unbuffered` is `O_DIRECT` (alignment from `statx`), `WriteThrough` is `O_DSYNC`, a
  write-through write is `RWF_DSYNC`. `FileShare` is ignored (Linux has no share modes); every ring uses the
  file's descriptor (a descriptor per ring, as on Windows, measured no faster). `TryEnableBypassIo` returns false.
- Durable commits: a write-through write into a range made ready by `TrySetValidLength` (written, zeroed
  extents) is a single FUA write, with no flush and no kernel worker thread; a write followed by `FlushAsync`
  costs a round trip through one. `RingWriter` extends a growing file ahead of its writes (a write that
  extends a file cannot be issued without blocking) and sets the exact length when it completes. Flushes are
  not shared between writers on Linux: the file system already merges concurrent fsyncs.
- Kernels: 6.1 or later work, 6.18 is the reference of the measurements, and from 7.3 on writes cost 40 % less
  CPU (16 writers: 175K writes/s at 22 µs on 6.18, 218K at 13 µs on 7.4-rc5).
- A ring is created with `SINGLE_ISSUER | DEFER_TASKRUN | NO_SQARRAY`, its descriptor registered with its
  thread: completions are posted when the ring thread asks for them, in batches, and it submits in the same
  system call as it sleeps. Only ring threads submit: io_uring runs a request's completion work on the thread
  that submitted it and cancels a thread's requests when that thread exits, so callers on the thread pool go
  through the inbox (a multishot poll on an eventfd wakes the ring). Callers are routed to as many rings as
  the load needs, and a ring with several operations in flight on a fast device polls for them instead of
  sleeping.
- Without io_uring (RHEL's `kernel.io_uring_disabled`, the default seccomp profiles of Docker, containerd and
  Podman, an old kernel, a low `RLIMIT_MEMLOCK`), or with `DISKRING_IO_URING=0`, the same rings run their
  operations as blocking system calls on worker threads: everything works, with the throughput of .NET's own
  file I/O. `RingPool.Backend` says which engine runs and why; `RingPool.Capabilities.IsEmulated` is true then.
- Errors keep their Windows HRESULTs where the library gives them a meaning (end of file, cancellation);
  other `errno` values arrive as `0xA000xxxx` with the Linux message.

`tools/linux/` sets up a test machine from Windows: a fresh WSL 2 distribution (`provision.sh`), a RAM-backed
block device that behaves like an NVMe drive (`null_blk`: data in memory, completion from a timer after a
chosen latency, one hardware queue per CPU; `null-blk-module.sh` builds the module the WSL kernel lacks),
formatted XFS (`ramdisk.sh`), a copy of the working tree built on the Linux file system (`sync-build.sh`),
the native reference (`fio-reference.sh`), kernel counters for any command (`trace-counters.sh`: system
calls, waits, requests handed to kernel workers, wake-ups per operation), a perf profile of one benchmark case
with a flame graph (`profile.sh`) and an A/B of two builds in alternation (`ab.sh`). Numbers measured this way show the
software path (the library, .NET, the kernel's io_uring and block layers inside a VM), not a device.

## Build, test, measure

```powershell
dotnet test tests/DiskRing.Tests -c Release                                  # 129 tests on net8.0, net10.0, net11.0
dotnet run -c Release -f net10.0-windows --project bench/DiskRing.Bench -- quick              # inner loop: CPU per op (~2 min)
dotnet run -c Release -f net10.0-windows --project bench/DiskRing.Bench -- quick --filter i.  # integration scenarios (~10 min)
dotnet run -c Release -f net10.0-windows --project bench/DiskRing.Bench -- bench              # campaign vs every .NET API (~10 min)
dotnet run -c Release -f net10.0-windows --project bench/DiskRing.Bench -- matrix --campaign a.json,b.json --quick x.json,y.json --out docs/comparison.md
dotnet build bench/DiskRing.Bench -c Release -f net11.0-windows -p:RuntimeAsync=true          # .NET 11 with runtime async, in bin/rtasync
```

On Linux the same commands use `-f net10.0` (the 7 tests of the Windows PoC API are skipped; with
`DISKRING_IO_URING=0` the whole suite runs on the fallback engine), and `quick` takes smaller files for a RAM disk:

```sh
dotnet run -c Release -f net10.0 --project bench/DiskRing.Bench -- quick --filter i. --dir /mnt/diskring/bench --data-gib 10 --write-gib 6 --stream-gib 4
dotnet run -c Release -f net10.0 --project bench/DiskRing.Bench -- quick --filter u.   # Linux experiments: io_uring setups, adaptive rings and spin, commits, fallback...
dotnet run -c Release -f net10.0 --project bench/DiskRing.Bench -- quick --filter p12.commit,p12.append   # durable commits, RingLog, appends
```

Benchmarks default to `<bench dir>` (`--dir` to change it) and create about 110 GB of test files.
`quick` measures exact process cycles plus DPC/interrupt time, prints a noise gate (other processes burning
CPU), a line per case, and a watchdog dump if a case stalls. Results go to `bench/results/`; `matrix` merges
campaign and integration results of several runtimes into the comparison document. `--filter` takes a
comma-separated list of prefixes. `tools/ab.ps1 -Base <commit> -Filter <prefixes>` builds a commit and the working
tree side by side, runs them in alternation and says which differences exceed the noise.

`tools/trace.ps1` records a kernel trace of one benchmark case (elevated terminal) and `tools/EtlSummary`
breaks it down per context, module and function. The lab notebook, with every experiment and decision, is
[docs/experiments.md](docs/experiments.md).

## Status

Experimental (0.3.0-preview). Not done: a fallback backend for Windows 10 and Windows Server (the same
executor on classic overlapped I/O measured within a few percent), measurements on an unencrypted volume
(BypassIO is blocked by BitLocker on the test machine), Linux measurements on bare metal with a real NVMe
drive (so far a VM and a RAM-backed device). Packing flows on fewer rings at light load, adopted on Linux, was
measured on Windows and not adopted: there the light load is already served by direct calls. License: MIT.
