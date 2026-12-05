# Performance

What an application gets from Evariops.IO.Rings, compared with the fastest code we could write with the .NET file APIs.
Unless a line says otherwise, Evariops.IO.Rings is called from ordinary thread-pool code, with the default pool and every
option at its default. Throughput is per second; CPU is per operation and includes the machine's interrupt time.

> **The tables of this page predate the code rings** ([spec-ring-code.md](spec-ring-code.md)). They were measured
> when ordinary code resumed on the ring that completed its operation, which only code started with `pool.Run` does
> now. Code on a ring keeps these figures. Ordinary code keeps them with 1 to 16 callers (its single operations are
> direct calls on its own thread) and for scans, writers and commits, and pays a thread hop per operation under heavy
> concurrency. Measured on 5 December 2026 (Windows, a shared machine):
>
> | Scenario | Best .NET | Ordinary code | Code on a ring |
> |---|---:|---:|---:|
> | 1 caller reading 4 KiB blocks one after the other | 9.9K | 10.8K | 11.0K |
> | 16 callers | 158K | 176K | 175K |
> | 256 callers | 888K | 690K | 1.05M |
> | 256 callers, 5 µs of CPU per block | 614K | 502K | 938K |
> | 64 readers next to a thread pool busy with CPU work | 54K | 355K | 573K |
> | 64 readers next to a starved thread pool | 220 | about 500K | 528K |
> | 100,000 concurrent callers | 748K | 801K | |
>
> Linux (WSL 2, RAM-backed device): 1, 16 and 256 callers read 12.6K, 180K and 1.01M blocks per second as ordinary
> code, 12.7K, 178K and 1.16M on rings. The tables below will be measured again with the next campaign.
>
> The ceiling on Linux, on a device that answers at once (a `null_blk` that keeps no data, read raw), with the rings'
> buffers registered: code on rings reads 1.42M blocks per second on one ring, 5.5M on 4, 10.4M on 8 and 15.1M on 16,
> where fio, with registered files and buffers, reads 1.42M, 5.17M and 10.7M with 1, 4 and 8 jobs. Ordinary code reads
> about 4M at 256 callers (see [spec-ring-code.md](spec-ring-code.md#on-a-fast-device)).

- [At a glance](#at-a-glance)
- [Every .NET file API](#every-net-file-api) · [Reading](#reading) · [Writing](#writing) · [Durable commits](#durable-commits)
- [Under pressure](#under-pressure)
- [Linux](#linux)
- [Where Evariops.IO.Rings does not win](#where-evariopsiorings-does-not-win)
- [How it was measured](#how-it-was-measured)

## At a glance

**Windows**, an NVMe drive (PCIe 5.0), .NET 10:

| Scenario | Best .NET | Evariops.IO.Rings | |
|---|---:|---:|---:|
| One caller reading 4 KiB blocks one after the other | 13K · 61 µs · p50 70 µs | **15K** · 20 µs · p50 57 µs | ⅓ of the CPU |
| 512 callers reading 4 KiB | 931K · 22.7 µs | **1.07M** · 20.4 µs | 1.15x |
| 256 callers, 5 µs of CPU per block | 603K | **953K** | 1.58x |
| Sequential read | 11.6 GB/s (3.3 with `FileStream`) | **13.7 GB/s** · 56 µs/MiB | 1.19x |
| 256 writers, 4 KiB | 373K | **486K** | 1.30x |
| Durable 4 KiB commits, 256 committers (write-through writes) | 545K · 51 µs | 544K · **37 µs** | level, ¾ of the CPU |
| 64 readers next to a thread pool busy with CPU work | 46K · p50 234 µs | **673K** · p50 86 µs | 14.6x |
| 64 readers next to a thread pool starved by blocking code | 20K (0 on .NET 11) | **626K** | 31x |
| 100,000 concurrent callers | 716K, 150 MB allocated | **1.09M**, under 10 MB | 1.52x |

**Linux**, io_uring in WSL 2 on the same machine, on a RAM-backed device with a 50 µs latency (the software path,
not a drive). .NET has no asynchronous file I/O on Linux: `RandomAccess.ReadAsync` is a blocking `pread` on a
thread-pool thread.

| Scenario | Best .NET | Evariops.IO.Rings | |
|---|---:|---:|---:|
| One caller reading 4 KiB blocks one after the other | 10K · 102 µs | **13K** · 15.7 µs | ⅙ of the CPU |
| 256 callers reading 4 KiB | 251K · 24.4 µs | **1.21M** · 12.0 µs | 4.8x |
| Sequential read | 2.37 GB/s (`FileStream`) | **15.6 GB/s** | 6.6x |
| 256 writers, 4 KiB | 267K · 25.1 µs | **1.17M** · 5.0 µs | 4.4x |
| 64 readers next to a starved thread pool | 226K | **714K** | 3.2x |
| 100,000 concurrent callers | 316K | **1.12M** | 3.5x |

## Every .NET file API

Windows, .NET 10, throughput then CPU per operation in µs. "Best .NET" is `RandomAccess` on an unbuffered handle
(it needs the undocumented `(FileOptions)0x20000000`) and, for sequential reads, a hand-written pipeline of 8
overlapping requests.

| Scenario | `FileStream` | Memory-mapped | Best .NET | Evariops.IO.Rings |
|---|---:|---:|---:|---:|
| Random read 4 KiB | 192K · 59 | 188K · 32 | 931K · 22.7 | **1.07M** · 20.4 |
| Sequential read 1 MiB | 6.27 GB/s · 114 | 2.35 GB/s · 348 | 11.55 GB/s · 105 | **13.74 GB/s** · 56 |
| Random write 4 KiB | 30K · 39 | 38K · 34 | 373K · 56 | **486K** · 40 |
| Sequential rewrite 1 MiB | 3.68 GB/s · 353 | 1.70 GB/s · 550 | **12.58 GB/s** · 380 | 12.22 GB/s · 267 |
| New file, 1 MiB writes | 3.22 GB/s · 312 | | **5.82 GB/s** · 249 | 5.77 GB/s · 241 |

Against what most code uses, `FileStream` and memory-mapped files, Evariops.IO.Rings reads and writes 2 to 16 times faster
for less CPU. .NET 10, .NET 11 and .NET 11 with runtime async give the same results within 5 % on these
scenarios.

## Reading

Random 4 KiB reads, by number of callers:

| Callers | Windows: .NET | Windows: Evariops.IO.Rings | Linux: .NET | Linux: Evariops.IO.Rings |
|---:|---:|---:|---:|---:|
| 1 | 13K · 61 µs | **15K** · 20 µs | 10K · 102 µs | **13K** · 15.7 µs |
| 16 | | | 167K · 35.5 µs | **225K** · 12.5 µs |
| 256 to 512 | 931K | **1.07M** | 251K | **1.21M** |
| 100,000 | 716K | **1.09M** | 316K | **1.12M** |

A caller alone gets the latency of a synchronous read (the ring runs a lone flow as direct calls) for a third
(Windows) to a sixth (Linux) of the CPU of `RandomAccess.ReadAsync`.

Sequential reads of a whole file:

| | Windows | Linux |
|---|---:|---:|
| `FileStream.ReadAsync`, 1 MiB | 3.3 GB/s | 2.37 GB/s |
| Best .NET (8 overlapping 1 MiB reads) | 11.6 GB/s | |
| `RingStream.ReadAsync`, 1 MiB | 13.3 GB/s | 14.4 GB/s |
| `ScanAsync` | **13.7 GB/s** · 56 µs of CPU per MiB | **15.6 GB/s** · 84 µs per MiB |
| fio with io_uring (native C, for reference) | | 13.3 GB/s |

Many small files, each opened, read whole and closed (512 files of 64 KiB, files per second):

| Callers | Windows: .NET | Windows: Evariops.IO.Rings | Linux: .NET | Linux: Evariops.IO.Rings |
|---:|---:|---:|---:|---:|
| 1 | 2,620 · 424 µs | **2,747** · 280 µs | 2,683 | **3,144** |
| 16 | 28.1K · 366 µs | **29.9K** · 288 µs | 40.8K | **48.1K** |
| 64 | 63.9K · 367 µs | **67.1K** · 373 µs | 44.9K | **170K** |

## Writing

Windows, .NET 10:

| Scenario | `FileStream` | Best .NET | Evariops.IO.Rings |
|---|---:|---:|---:|
| Random write 4 KiB | 30K · 39 µs | 373K · 56 µs | **486K** · 40 µs |
| Sequential rewrite 1 MiB | 3.68 GB/s | **12.58 GB/s** · 380 µs/MiB | 12.22 GB/s · 267 µs/MiB |
| New file, 1 MiB writes | 3.22 GB/s | **5.82 GB/s** | 5.77 GB/s |

Sequential writes reach the device's ceiling with both; Evariops.IO.Rings gets there with 30 % less CPU. On Linux,
`RingWriter` creates new 512 MiB files at 10.6 to 11.1 GB/s by extending them ahead of its writes (6.7 GB/s when
every write extends the file).

## Durable commits

4 KiB records, each durable before its writer goes on. Windows, an NVMe drive with a volatile cache, so a
write-through write is a FUA write. The best .NET code is one synchronous write-through write per commit, on a
handle per thread.

| Committers | Best .NET | `WriteAsync(..., writeThrough: true)` |
|---:|---:|---:|
| 1 | 26.0K · 27 µs | **27.2K** · 26 µs |
| 16 | **236K** · 44 µs | 218K · **42 µs** |
| 64 | **533K** · 52 µs | 473K · **41 µs** |
| 256 | 545K · 51 µs | 544K · **37 µs** |

- Write, then `FlushAsync`: 9.7K commits/s from 16 committers and 37K from 64 on Windows, where concurrent flushes
  of a file are shared (7.0K and 11.7K without). A flush asks the drive to empty its volatile cache, about 0.7 ms
  on this drive: for commits, a write-through write is the request to make.
- On Linux, a write-through write into extents prepared by `TrySetValidLength` is a single FUA write: 1.5 to 1.8
  times the commits of a write followed by a flush.

## Under pressure

64 readers while the rest of the application misuses the thread pool:

| | Windows: .NET | Windows: Evariops.IO.Rings | Linux: .NET | Linux: Evariops.IO.Rings |
|---|---:|---:|---:|---:|
| Pool busy with 2 ms CPU work items | 46K · p50 234 µs | **673K** · p50 86 µs | 281K · p50 108 µs | **663K** · p50 83 µs |
| Pool starved by blocking calls | 20K (0 on .NET 11) | **626K** | 226K · p50 99 µs | **714K** · p50 75 µs |

Consumers that always resume through the thread pool, with every pool worker blocked:

| | Windows: .NET | Windows: Evariops.IO.Rings | Linux: Evariops.IO.Rings |
|---|---:|---:|---:|
| Sequential read, `FileStream` or `RingStream.ReadAsync` 1 MiB | 1 MiB/s | **10.3 GB/s** | 17.8 GB/s |
| Sequential read, `ScanAsync` | | **11.6 GB/s** | 15.9 GB/s |

Garbage collections, 256 readers:

| | Windows: .NET | Windows: Evariops.IO.Rings | Linux: .NET | Linux: Evariops.IO.Rings |
|---|---:|---:|---:|---:|
| A thread allocating 3 GB/s | 846K | **1.06M** | 258K | **991K** |
| A blocking full collection every 100 ms | 735K | **954K** | 269K | **898K** |

Requests arriving faster than they are served (1M per second on 4 rings that serve about 250K): without a limit
the backlog becomes the latency (p50 1 s); with `QueueLimit = 256` the excess is refused (p50 3.6 ms); a caller
that sheds on `pool.Waiting` serves 275K/s at a p50 of 2 ms and a p99 of 5 ms.

## Linux

- Evariops.IO.Rings on io_uring runs about 5 times the throughput of .NET at 256 callers, because .NET has no asynchronous
  file I/O there.
- fio (native C, io_uring) on the same files: 1.07M random reads/s, 943K writes/s, 13.3 GB/s sequential. Called
  from thread-pool code, Evariops.IO.Rings matches it on random reads and passes it on sequential reads.
- From kernel 7.3 on, writes cost 40 % less CPU: 16 writers, 175K writes/s at 22 µs on 6.18 against 218K at 13 µs on
  7.4.
- Without io_uring, on worker threads: 12.9K reads/s from one caller, 649K from 256, 13.3 GB/s for a scan.
- At 256 callers and beyond, the test bed saturates on its own RAM disk (most samples sit in a lock of `null_blk`).
  Results there vary by up to a quarter from run to run for .NET, within 5 % for Evariops.IO.Rings.

## Where Evariops.IO.Rings does not win

- **Durable commits.** One synchronous write-through write per commit is 8 to 11 % faster at 16 to 64 committers,
  and level at 1 and 256; Evariops.IO.Rings uses 5 to 27 % less CPU per commit.
- **Sequential writes**: level with the best .NET code (0.97x rewriting a file, 0.99x creating one), for 30 % less
  CPU.
- **Many small files on Windows**: opening and closing a file costs the same with both; Evariops.IO.Rings is level with .NET
  and uses 20 to 35 % less CPU up to 16 callers.
- **Synchronous code.** Blocking on an operation is not supported. .NET's synchronous file API serves a blocked
  thread best.
- **Not measured yet**: a real NVMe drive on bare-metal Linux, and an unencrypted Windows volume (BitLocker blocks
  BypassIO on the test machine).

## How it was measured

- **Machine**: AMD Ryzen 9 7950X (16 cores, 32 threads), 64 GB. Windows 11 build 26300 with HVCI, a Samsung 9100
  PRO 4 TB (PCIe 5.0) with BitLocker, and an endpoint security agent that inspects every write. Linux: WSL 2 with 16
  virtual processors and 32 GB on the same machine, kernel 6.18, a 24 GiB `null_blk` device with a 50 µs completion
  latency, formatted XFS.
- **Method**: cold cache; every block read is verified; mean of 2 to 5 repetitions of 1 to 3 s. A difference counts
  only beyond twice the combined standard deviation. CPU = the benchmark process (exact cycle count on Windows) plus
  the machine's interrupt and DPC time. Runs were made with the host's load watched; the Linux runs sampled the
  host's CPU outside the VM.
- **Dates**: December 2026. Windows reads, writes and thread-pool pressure on December 2; commits, starved
  consumers, collections and small files on December 3; Linux on December 3. Changes made since were checked by
  alternated A/B runs against the build before them.
- **Reproduce**: see [benchmarks.md](benchmarks.md).
