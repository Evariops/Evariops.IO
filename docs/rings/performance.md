# Performance

What an application gets from Evariops.IO.Rings on Linux, against every standard .NET way to do the same I/O, a tuned
.NET, and fio. The I/O alone, on a device in memory and on a real NVMe drive, then the I/O with work after each read,
which shows where code should run. The library runs on Windows too; its figures there are not published.

**The rule these figures are held to**: at the same shape of load, the library's CPU per operation and its latency
(p50, p99) are not above those of the best .NET code, and its throughput is not below. Where it is, the case is listed
in [Where Evariops.IO.Rings does not win](#where-evariopsiorings-does-not-win). No mechanism spends processors to wait:
a ring with nothing to do sleeps in the kernel, an idle pool costs under 0.1 % of a core, and a flow uses one processor
at most.

**How to read the cells**: throughput per second (K = thousands, M = millions; GB/s for sequential I/O), then the CPU
per operation (the process and the machine's interrupt time; per MiB for sequential I/O), then, where latency matters,
the p50 of an operation.

- [The three modes](#the-three-modes) · [How each column makes its call](#how-each-column-makes-its-call)
- [Linux](#linux): [the I/O alone](#linux-the-io-alone) · [a real NVMe drive, bare metal](#linux-a-real-nvme-drive-bare-metal) · [work after each read](#linux-work-after-each-read)
- [Where Evariops.IO.Rings does not win](#where-evariopsiorings-does-not-win)
- [How it was measured](#how-it-was-measured)

## The three modes

| Mode | How | Where code resumes after an await |
|---|---|---|
| Ordinary code, resumed on the ring (default) | nothing to do | on the ring's thread when it is short, on the thread pool otherwise |
| Ordinary code, resumed on the thread pool | `new RingPoolOptions { Resume = ResumeMode.ThreadPool }` | always on the thread pool, as .NET's own file I/O |
| Ring code | `pool.Run(async () => ...)` | always on the same ring |

Which mode for which load: many light flows, the default; a flow that keeps many operations in flight, or a device that
answers at once, ring code. Ring code is not best everywhere: at medium concurrency it costs more CPU per read (23 µs
against 5.4 for the default at 16 flows). The library is built for unbuffered I/O into aligned memory: data already in the system cache is off target.

**Where the CPU saved at one and sixteen flows comes from**: the library gathers the flows on few rings (adaptive
rings). The gain measures what .NET's asynchronous path costs, not the ring. Against .NET's synchronous call on a
thread per flow, the library is level at one flow, and from sixteen flows it uses a quarter to three quarters of that
CPU.

## How each column makes its call

A *flow* keeps Q operations in flight: it issues them, awaits the oldest, checks the block (its first 8 bytes are its
offset), and replaces it. "N flows" are N such flows at once; synchronous ways run one thread per flow. Offsets are
random and 4 KiB-aligned. Every write is made durable within the measured time.

| Column | Opening | Buffer | Call |
|---|---|---|---|
| `FileStream` | `new FileStream(path, FileMode.Open, access)`, one per flow (`useAsync: true` for the asynchronous one) | `new byte[4096]` | `Position = offset; ReadExactly(buffer)` or `await ReadAsync(buffer)` |
| `RandomAccess` | `File.OpenHandle(path)` shared (`FileOptions.Asynchronous` for the asynchronous handle) | `new byte[4096]` | `RandomAccess.Read(handle, buffer, offset)` or `await RandomAccess.ReadAsync(...)` |
| memory-mapped | `MemoryMappedFile.CreateFromFile(path, FileMode.Open)` and `CreateViewAccessor()` | `new byte[4096]` | `accessor.ReadArray(offset, buffer, 0, 4096)`; writes made durable by `accessor.Flush()` then `FileStream.Flush(true)` |
| .NET tuned | `File.OpenHandle(path, ..., FileOptions.Asynchronous \| (FileOptions)0x20000000 \| RandomAccess)`: no system cache (`O_DIRECT`, which .NET does not name) | 4 KiB aligned, outside the managed heap | `await RandomAccess.ReadAsync(handle, buffer, offset)`; sequential: 8 requests of 1 MiB in flight, written by hand; commits: a synchronous `RandomAccess.Write` on an unbuffered `WriteThrough` handle per thread |
| Evariops.IO.Rings | `RingFile.Open(path, pool: pool)`, the default options | `RingMemory.Allocate(4096)` | `await file.ReadAsync(offset, buffer)`; sequential: `ScanAsync`, `CreateWriter`; commits: `WriteAsync(..., writeThrough: true)` |

The standard ways use the system cache, as such code is written; the cache is emptied before each case. Each way
reads its own copy of the files.

## Linux

AMD Ryzen 9 7950X (16 cores, 32 threads), .NET 10, in WSL 2 with 16 virtual processors and 31 GiB, kernel 6.18. The device is a RAM-backed `null_blk` with
a 50 µs completion latency, formatted XFS (data files of 4 GiB): it measures the software path, not a drive. .NET has
no asynchronous file I/O on Linux: `RandomAccess.ReadAsync` is a blocking `pread` on a thread-pool thread, and the
tuned .NET opens its files `O_DIRECT`.

### Linux: the I/O alone

| Scenario | Best standard .NET ¹ | Best tuned .NET | `ResumeMode.Ring` (default) | `ResumeMode.ThreadPool` | `pool.Run` |
|---|---:|---:|---:|---:|---:|
| Random 4 KiB reads, 1 flow, 1 in flight † | 12.7K · 17 µs · p50 77 µs (`FileStream`) | 13.3K · 14 µs · p50 73 µs (sync.) | 13.1K · 15 µs · p50 73 µs | 6.9K · 193 µs | 13.2K · 15 µs |
| Random reads, 16 flows † | 181K · 26 µs (`RandomAccess`) | 184K · 21 µs (sync.) | **177K · 5.4 µs** | 156K · 34 µs | 181K · 23 µs |
| Random reads, 256 flows † | memory ¹ | 1.23M · 13 µs (sync.) | **1.31M · 10 µs** | 976K · 16 µs | 1.32M · 12 µs |
| Random reads, 1 flow, 32 in flight † | 195K · 39 µs | 161K · 31 µs (5 cores) | **273K · 2.7 µs (0.73 core)** | 171K · 18 µs | 281K · 2.5 µs |
| Random reads, 16 flows, 32 in flight each † | 821K · 11 µs | 182K · 22 µs | 563K · 2.6 µs | 790K · 14 µs | **1.32M · 12 µs** |
| Random reads, 100,000 flows | 920K · 5 µs | 273K · 23 µs | **1.05M · 14 µs** | 921K · 16 µs | 1.10M · 15 µs |
| Random 4 KiB writes, 1 flow † | memory ¹ | 13.3K · 14 µs (sync.) | 13.0K · 15 µs | 6.6K · 194 µs | 13.0K · 16 µs |
| Random writes, 16 flows † | memory ¹ | **183K · 22 µs** (sync.) | 160K · 5.2 µs | 115K · 57 µs | 178K · 24 µs |
| Random writes, 256 flows † | memory ¹ | 729K · 15 µs (sync.) | **1.30M · 5.5 µs** | 1.11M · 9.0 µs | 1.35M · 3.7 µs |
| Random writes, 1 flow, 32 in flight † | memory ¹ | 160K · 32 µs | **197K · 5.9 µs** | 79K · 43 µs | 230K · 2.5 µs |
| Sequential 1 MiB reads, 1 reader | 2.8 GB/s · 277 µs | 14.3 GB/s · 554 µs | **16.2 GB/s · 87 µs** | 15.4 GB/s · 99 µs | 16.7 GB/s · 72 µs |
| Sequential reads, 4 readers | 9.8 GB/s · 315 µs | 12.7 GB/s · 1228 µs | **17.8 GB/s · 257 µs** | 18.8 GB/s · 244 µs | 20.2 GB/s · 223 µs |
| Sequential rewrite | 5.0 GB/s · 213 µs | 11.6 GB/s · 570 µs | **11.6 GB/s · 216 µs** | 12.0 GB/s · 231 µs | 9.8 GB/s · 169 µs |
| New file, 1 MiB writes | 3.9 GB/s · 360 µs | 4.5 GB/s · 403 µs | **10.5 GB/s · 276 µs** | 11.6 GB/s · 268 µs | 9.0 GB/s · 186 µs |
| Durable 4 KiB commits, 1 committer | 11.4K · 22 µs | 12.9K · 14 µs | **12.9K · 15 µs** | 12.7K · 15 µs | 12.7K · 15 µs |
| Durable commits, 16 committers | 133K · 51 µs | **181K · 22 µs** | 161K · 4.6 µs | 159K · 32 µs | 179K · 24 µs |
| Durable commits, 64 committers | 143K · 47 µs | 572K · 15 µs | **566K · 5.3 µs** | 532K · 20 µs | 570K · 8.6 µs |
| Durable commits, 256 committers | 143K · 45 µs | 673K · 14 µs | **1.52M · 5.1 µs** | 1.02M · 9.9 µs | 1.72M · 4.9 µs |
| Small files of 64 KiB, 1 caller (files/s) | 7,859 · 126 µs | 9,526 · 109 µs | **11,054 · 34 µs** | 11,120 · 28 µs | 10,997 · 29 µs |
| Small files, 16 callers | 107K · 87 µs | 114K · 79 µs | **125K · 54 µs** | 118K · 67 µs | 127K · 52 µs |
| Small files, 64 callers | 131K · 74 µs | 131K · 69 µs | **281K · 50 µs** | 138K · 97 µs | 259K · 52 µs |

† Measured again on 10 December with the new references (commit `ee1bda2`).
¹ The standard ways go through the page cache: their writes go to memory and reach the device at the final flush,
in large requests; their reads at high throughput read blocks again within the run, from memory (p50 of 1 to 2 µs).
Those cells measure memory, not the device: 0.5M to 10.9M operations per second.

On the device without latency (the software's own ceiling; only the tuned .NET and the library read it):

| Scenario | Best tuned .NET | `ResumeMode.Ring` (default) | `ResumeMode.ThreadPool` | `pool.Run` |
|---|---:|---:|---:|---:|
| Random 4 KiB reads, 1 flow † | **724K · 1.4 µs** (sync.) | 675K · 1.5 µs | 83K · 30 µs | 682K · 1.5 µs |
| 16 flows † | **9.9M · 1.6 µs** (sync.) | 8.0M · 1.9 µs | 0.75M · 17 µs | 8.5M · 1.9 µs |
| 256 flows † | 10.1M · 1.6 µs (sync.) | **13.5M · 1.1 µs** | 3.7M · 4.0 µs | 16.9M · 0.9 µs |
| 1 flow, 32 in flight † | **2.32M · 6.9 µs (15.9 cores)** | 1.42M · 0.7 µs (1.0 core) | 0.56M · 4.8 µs | 1.46M · 0.7 µs |
| 16 flows, 32 in flight each † | 4.6M · 3.3 µs | 2.3M · 0.8 µs | 4.3M · 3.0 µs | **17.9M · 0.9 µs** |
| 100,000 flows | 6.2M · 2.5 µs | **8.0M · 1.7 µs** | 3.6M · 3.5 µs | 10.6M · 1.5 µs |

**Without privileges.** The tables above run as root. The same cases as an ordinary user (no capability), with the
locked-memory limit of common distributions (8 MiB) and with the test bed's (4 GiB), 10 December, commit `ee1bda2`
(the library's code is that of the tables), medians of 3 passes of 2 s, reads per second:

| Scenario | root | user, 8 MiB locked | user, 4 GiB locked |
|---|---:|---:|---:|
| 50 µs device: 16 and 256 flows, 16 deep flows of ring code, 256 writers | 180K, 1.28M, 1.33M, 1.30M | 176K, 1.32M, 1.25M, 1.30M | 183K, 1.36M, 1.32M, 1.34M |
| 64 callers next to a busy thread pool, default mode | **715K** | 598K (−16 %) | 628K (−12 %) |
| the same, `ResumeMode.ThreadPool` | **200K** | 133K (−34 %) | 132K (−34 %) |
| No latency: 256 flows, default mode | **14.4M** | 13.0M (−10 %) | 13.7M (−5 %) |
| No latency: 256 flows, ring code; 16 deep flows of ring code | 17.5M, 18.4M | 16.5M, 17.4M (−6 %) | 16.5M, 17.2M (−6 %) |

Within the noise wherever the rings are not short of processors. Next to a busy thread pool an unprivileged process
loses 12 to 34 %: its ring threads cannot be given a higher priority than the pool's (`CAP_SYS_NICE`). At 8 MiB some
rings of that case could not register their buffers, which the 4 GiB column rules out as the cause. On the device
without latency, 5 to 10 %. On Linux 6.12 and later, since `14900d8`, ring threads ask the scheduler for slices of
200 µs instead, which needs no privilege: on bare metal as an ordinary user, this case went from 754K to 1.03M reads/s
at 30 instead of 42 µs of CPU per read (.NET: 0.89M to 0.93M; `ResumeMode.ThreadPool` 71K to 241K).

**fio** on the same shapes, for reference (io_uring, `O_DIRECT`; "registered" adds `--registerfiles --fixedbufs`;
"batches" also submits 32 requests per system call and reaps 1 to 32 completions at a time, the best native case
where several requests are in flight; one job per flow):

| Scenario | fio | fio, registered | fio, batches | `ResumeMode.Ring` (default) | `pool.Run` |
|---|---:|---:|---:|---:|---:|
| 50 µs device, random reads, 1 flow | 12.8K · 20 µs | 12.9K · 20 µs | – | 12.7K · 16 µs | 12.9K · 15 µs |
| 16 flows | 177K · 26 µs | 179K · 25 µs | – | 177K · 4.8 µs | 180K · 23 µs |
| 256 flows | 1.23M · 13 µs | 1.28M · 13 µs | – | 1.27M · 11 µs | 1.30M · 12 µs |
| 1 flow, 32 in flight † | 195K · 5.4 µs | 212K · 5.0 µs | **312K · 2.8 µs** | 273K · 2.7 µs | 281K · 2.5 µs |
| 16 flows, 32 in flight each † | 1.55M · 10 µs | 1.49M · 11 µs | **1.67M · 9.6 µs** | 563K · 2.6 µs | 1.32M · 12 µs |
| Random writes, 16 flows | 163K · 22 µs | 163K · 22 µs | – | 161K · 5.1 µs | 176K · 25 µs |
| Random writes, 1 flow, 32 in flight † | 150K · 5.1 µs | 159K · 4.7 µs | **285K · 2.4 µs** | 197K · 5.9 µs | 230K · 2.5 µs |
| Sequential reads, 1 reader | 12.6 GB/s · 88 µs | 17.0 GB/s · 65 µs | – | 16.2 GB/s · 87 µs | 16.7 GB/s · 72 µs |
| Device without latency, random reads, 1 flow | 521K · 2.1 µs | 629K · 1.7 µs | – | 657K · 1.6 µs | 656K · 1.6 µs |
| 16 flows | 7.0M · 2.3 µs | 8.3M · 1.9 µs | – | 7.6M · 1.7 µs | 8.4M · 1.9 µs |
| 256 flows | 7.1M · 2.3 µs | 13.4M ² | – | 13.6M · 1.1 µs | 17.0M · 0.9 µs |
| 1 flow, 32 in flight † | 529K · 2.0 µs | 642K · 1.7 µs | **1.52M · 0.7 µs** | 1.42M · 0.7 µs | 1.46M · 0.7 µs |
| 16 flows, 32 in flight each † | 7.1M · 2.2 µs | 8.5M · 1.9 µs | **19.9M · 0.8 µs** | 2.3M · 0.8 µs | 17.9M · 0.9 µs |

² fio's CPU at 256 jobs counts the start of its 256 processes: not comparable. Batches are of no use with one request in
flight ("–"). Rows marked †: fio on 10 December (its own run), the library from the campaign of the new references.

**Data already in the page cache** (off target): the standard ways read memory (0.9M to 1.2M reads/s from one flow,
7M to 11.5M from 16 and 256); the default library reads the device (12.9K); with `buffered: true`, 1.03M from one flow
and 7.95M from 16 and 256, 0.7 to 0.84× `FileStream`.

### Linux: a real NVMe drive, bare metal

The tables above run in a VM on a device in memory. These run on bare metal: AMD Ryzen 9 7950X (16 cores, 32 logical
processors), 61 GiB, Samsung 9100 PRO 4 TB (PCIe 5), XFS without encryption, kernel 7.3.8, as an ordinary user with the
common locked-memory limit (8 MiB), the power profile "performance" and the default idle states. 13 December, library
and benchmark at `0d7fdfa`, the `m.` cases ([benchmarks.md](benchmarks.md)): 3 passes of 3 s, medians; fio 3.43 on
the same files and shapes.

| Scenario | Best tuned .NET | `ResumeMode.Ring` (default) | `ResumeMode.ThreadPool` | `pool.Run` | fio ³ |
|---|---:|---:|---:|---:|---:|
| Random 4 KiB reads, 1 flow, 1 in flight | 28.1K · 5.4 µs · p50 34 µs (sync.) | 28.0K · 6.0 µs · p50 34 µs | 25.1K · 67 µs · p50 38 µs | 28.0K · 6.0 µs · p50 34 µs | 28.2K · 10.9 µs · p50 33 µs |
| Random reads, 16 flows | **420K · 4.6 µs** (sync.) | 362K · 3.4 µs ⁴ | 373K · 20 µs | 417K · 4.8 µs | 420K · 5.3 µs |
| Random reads, 256 flows | 2.23M · 10.2 µs | **2.32M · 5.5 µs** | 2.12M · 13.8 µs | 2.33M · 5.5 µs | 2.24M · 9.2 µs |
| Random reads, 1 flow, 32 in flight | **578K · 17.5 µs (10 cores)** | 502K · 2.1 µs (1.1 core) | 568K · 9.4 µs | 519K · 2.1 µs | 653K · 2.4 µs (batches) |
| Random reads, 16 flows, 32 in flight each | 828K · 5.2 µs | 2.30M · 3.5 µs ⁵ | 2.24M · 10.7 µs | **2.31M · 3.9 µs** | 2.34M · 4.2 µs (batches) |
| Random 4 KiB writes, 1 flow | 99.3K · 4.9 µs · p50 9 µs (sync.) | 97.1K · 5.1 µs · p50 9 µs | 71.7K · 35 µs · p50 13 µs | 96.9K · 5.3 µs · p50 10 µs | 100K · 6.5 µs · p50 7 µs |
| Random writes, 16 flows | **1.13M · 5.0 µs** (sync.) | 949K · 4.2 µs ⁷ | 797K · 17.8 µs | 1.09M · 5.7 µs | 1.11M · 5.5 µs |
| Random writes, 256 flows | 1.43M · 14.8 µs | 2.66M · 4.0 µs | 1.42M · 17.8 µs ⁶ | **2.69M · 4.0 µs** | 1.53M · 16.7 µs |
| Random writes, 1 flow, 32 in flight | **1.02M · 15.5 µs (16 cores)** | 527K · 2.3 µs | 783K · 8.0 µs | 628K · 2.2 µs | 753K · 2.1 µs (batches) |

³ fio with `--registerfiles --fixedbufs`, one job per flow; with 32 in flight, also in batches of 32 (the best native
case: one job reaps 1 to 32 completions and submits what it issued in one call). At one flow its CPU counts the start
of its process.
⁴ The adaptive rings put the 16 flows on two rings (83 % of the operations), for a third less CPU than ring code: each
flow waits for the others' turn (p50 44 µs against 36). Two operations per ring instead of eight: 408K at 4.0 µs;
every ring: 420K at 4.6 µs. Each read gained cost 4 to 5 times a normal read: the default stays.
⁵ Until `5960434` the deep flows gathered on the two or three rings where they resumed and saturated them: 1.81M
(1.57M to 1.75M in an A/B). A ring that several flows saturate now moves them one by one to the idlest ring (see
[design.md](design.md)); each read gained costs 2.8 times a read.
⁶ 1.40M to 1.62M from one pass to the next (at `5960434`, 1.35M to 1.70M); 1.89M before ring threads asked for slices
of 200 µs (`14900d8`): 256 writers resumed on the thread pool keep 26 processors busy, and the short slices of the rings cost them 22 % (0.5 ms: 7 %; 1 ms: 4 %). The io-wq workers, which
inherit the slice, are not the cause: given the system's slice back, 2 %. Kept: in the same mode the same slices bring a
busy thread pool from 67K to 218K reads/s (0.5 ms: 123K; 1 ms: 72K), and the default mode loses nothing.
⁷ The adaptive rings keep 8 to 10 rings for the 16 writers (two flows per ring), for a sixth less CPU per write than a
synchronous thread per flow (p50 16 µs against 14). Until `0d7fdfa` the ring threads, which preempt one another for
microseconds on an idle machine, counted as a contended machine and kept all 32 rings: 1.09M at 5.7 µs, each write
gained costing 4 to 5 times a write (see [design.md](design.md)). Ring code keeps one ring per flow.

**The drive's own state moves the figures more than any way of doing I/O.** These figures read data written within
the hour, which the drive still holds in its write cache (SLC): 34 µs per read at queue depth 1. Once the drive has
moved it to its main memory, the same file reads at 56 µs, and 16 flows read 256K (default, 3.9 µs), 260K (ring code)
and 261K (synchronous thread per flow, 4.5 µs) blocks per second: the device sets the pace, and the default is level.
The drive moves the data in the background, after large writes rather than after a time; its state was probed
before each run ([benchmarks.md](benchmarks.md#pitfalls)). The drive's ceiling is 2.33M random reads per second, reached by every way from 256
flows and by the default mode, ring code and the thread pool from 16 deep flows.

**One deep flow on one core.** The library's ring is not limited by its processor there (1.1 cores at 502K): until
`0b62242` a code ring did not submit while the completions of a deep flow kept coming, and the device ran dry (ring code
wrote 519K to 545K, now 628K; see [design.md](design.md)). fio with batches still reads 26 % and writes 20 % more on one
core; the tuned .NET goes further with ten to sixteen threads. What separates the ring from fio, read at the drive
(/sys/block): the ring submits 7 to 9 reads per call against 4 to 5, and a read waits for the whole batch to be built
before the drive sees it (45.5 µs at the drive at a queue of 24.6, against 37.6 µs for fio at 25.3); fio made to reap 8
completions at a time reads 594K at 43 µs. The flow awaits its reads in order while fio reissues each one as it
completes: 4.5 of the 32 reads are done and wait for the flow (reissued in completion order: 5 % more). And the
scheduler moves the ring thread onto the processor that takes the drive's interrupts, since they wake it: pinned there,
461K; pinned to another core, 543K (fio: 432K and 744K). A short spin instead of the sleep gained 2 to 4 % for 13 to
23 % more CPU per read; smaller batches, 2.5 %.

**Placement.** The library does not pin its ring threads: on a machine that runs other programs, a thread pinned to a
processor waits behind whatever holds it, and the gain measured here is small and peculiar to the machine. The drive's
15 queues each send their interrupts to one processor of the cores that submit on them: for 29 of the 32 processors, the
same core; there is one NUMA node, and the drive declares no locality. One deep flow with the ring threads kept off the
15 processors that take the interrupts (an affinity mask): 528K reads/s against 515K, 2 %; kept to the three processors
whose queue interrupts another core, 543K; kept to one CCD and its L3, 507K against 510K. 16 flows: within the noise,
for up to 15 % more CPU per read (at `57c2234`, 3 passes of 4 s).

What the library does is keep two rings that carry connections off the same processor. When every processor is busy, the
scheduler counts threads: two rings on one and two threads of the pool on the other look even, and it leaves them there. With
SignalR on two processors, 16 connections, the two rings shared one 57 to 85 % of the time, and one waited for the other until
the kernel's next tick (4 ms at 250 Hz). A ring that has had another one, awake, behind it for 0.2 ms now sends it to a processor
where no ring has work: it narrows the processors of that thread, then gives them all back at once (`sched_setaffinity`, twice).
No thread stays pinned, a mask of the process (`taskset`) or its cgroup is respected, and with as many rings as processors or
more nothing is tried but once every 10 ms. The kernel only tells which processors a thread may use, not the mask it was given:
should the cgroup change later, these two threads may leave a mask that covered all its processors, and keep to what one partly
outside it shared with it. A ring looks every 4 turns that have work, every 16 where the number of its processor takes a system
call: 225 ns rather than 1 on x64, on arm64 with a C library that registers no rseq (glibc before 2.35, musl).

**Trials.** Under a CPU quota of two processors (a systemd scope), 256 flows in the default mode read 1.50M to 1.52M
blocks per second at `ce81abb`, against 0.33M to 0.34M for a synchronous thread per flow. Before it, 0.84M to 1.54M from
one run to the next: the pool sees two processors and makes two rings, and a debt of one ring at the start (a
continuation over its budget) sent its flows to the other ring for good, where they shared one processor (see
[design.md](design.md)). On a host overloaded by 64 busy loops, 256 flows read 1.53M in the default mode at `14900d8`
against 1.54M to 1.58M for a synchronous thread per flow, 16 flows 288K against 196K to 269K, and with 20 µs of work
0.82M against 0.85M to 1.20M for the best tuned .NET. Before it, 0.98M to 1.08M, 198K to 207K and 0.49M to 0.71M: a ring
woken by a completion waited behind the busy loops, which a thread per flow does too but with eight times as many
threads to share the processors. Ring threads now ask the scheduler for slices of 200 µs, which lets a waking ring
preempt a busy thread without any privilege (see [design.md](design.md)). A cold start costs the first second 1 to 6 %
of its reads and up to half its CPU per read.

### Linux: work after each read

Each flow reads a 4 KiB block, then computes W µs on it (or makes a blocking call of about 1.5 ms), and starts again.
Each cell: the mode's throughput divided by the tuned .NET's on the same shape (1.00× = level), then the p99 of a cycle
in µs. **Bold**: at least 10 % below the tuned .NET. With the tuned .NET, each read blocks a thread-pool thread: at 256 flows the thread
pool caps it (193K reads/s without work).

**P: 16 flows, about one per ring.**

| W | .NET tuned (reads/s) | `ResumeMode.Ring` | `ResumeMode.ThreadPool` | `pool.Run` | `pool.Run` + `Task.Run` |
|---|---:|---:|---:|---:|---:|
| 0 µs | 178K | 0.96× · 154 | **0.88×** · 219 | 1.00× · 126 | 1.00× · 122 |
| 5 µs | 167K | **0.88×** · 141 | 0.91× · 203 | 1.02× · 122 | **0.64×** · 219 |
| 20 µs | 139K | **0.89×** · 178 | 0.92× · 215 | 1.03× · 137 | **0.69×** · 244 |
| 50 µs | 112K | 1.01× · 162 | 0.91× · 256 | 1.00× · 166 | **0.73×** · 274 |
| 100 µs | 81K | 1.02× · 215 | 0.97× · 324 | 1.02× · 223 | **0.80×** · 356 |
| 250 µs | 44.9K | 0.92× · 926 | 1.02× · 565 | 1.02× · 381 | 0.92× · 680 |
| 500 µs | 26.2K | 0.90× · 1393 | 1.01× · 647 | 1.01× · 647 | 0.93× · 1196 |
| 1 ms | 14.2K | 0.92× · 2392 | 1.00× · 1196 | 1.01× · 1229 | 0.95× · 2195 |
| blocking 1 ms | 13.8K | 0.95× · 1589 | 1.00× · 1196 | 1.00× · 1196 | 0.96× · 1262 |

**Q: 256 flows.**

| W | .NET tuned (reads/s) | `ResumeMode.Ring` | `ResumeMode.ThreadPool` | `pool.Run` | `pool.Run` + `Task.Run` |
|---|---:|---:|---:|---:|---:|
| 0 µs | 193K | 6.55× · 455 | 5.09× · 1688 | 6.87× · 381 | 6.76× · 389 |
| 5 µs | 202K | 5.88× · 496 | 4.06× · 1851 | 6.13× · 283 | 4.96× · 1458 |
| 20 µs | 170K | 3.29× · 2130 | 2.42× · 3637 | 3.39× · 504 | 2.86× · 3768 |
| 50 µs | 132K | 1.91× · 5439 | 1.68× · 5046 | 2.05× · 1024 | 1.76× · 4391 |
| 100 µs | 101K | 1.33× · 7143 | 1.22× · 6095 | 1.43× · 1917 | 1.30× · 5702 |
| 250 µs | 52K | 1.10× · 10617 | 1.08× · 8520 | 1.14× · 4522 | 1.10× · 8520 |
| 500 µs | 28.2K | 1.05× · 12190 | 1.05× · 11928 | 1.04× · 24379 | 1.05× · 12714 |
| 1 ms | 14.7K | 1.03× · 21758 | 1.02× · 20709 | 1.02× · 78643 | 1.02× · 21234 |
| blocking 1 ms | 17.3K | 1.26× · 13500 | 1.28× · 1196 | **0.83×** · 93323 | 1.58× · 10617 |

**R: 64 flows on 4 rings.**

| W | .NET tuned (reads/s) | `ResumeMode.Ring` | `ResumeMode.ThreadPool` | `pool.Run` | `pool.Run` + `Task.Run` |
|---|---:|---:|---:|---:|---:|
| 0 µs | 295K | 1.90× · 158 | 1.64× · 324 | 2.11× · 137 | 2.10× · 137 |
| 5 µs | 303K | 1.13× · 274 | 1.88× · 207 | 1.17× · 240 | 1.49× · 283 |
| 20 µs | 284K | **0.74×** · 496 | 1.70× · 283 | **0.53×** · 520 | 1.60× · 307 |
| 50 µs | 221K | **0.81×** · 811 | 1.08× · 713 | **0.32×** · 1130 | 1.16× · 2327 |
| 100 µs | 139K | **0.84×** · 1524 | 0.93× · 1491 | **0.27×** · 2048 | 0.97× · 6488 |
| 250 µs | 58.8K | 0.93× · 4784 | 0.96× · 8520 | **0.26×** · 4522 | 0.98× · 8782 |
| 500 µs | 30.1K | 0.98× · 9830 | 0.95× · 9830 | **0.26×** · 8782 | 0.99× · 9568 |
| 1 ms | 15.2K | 0.99× · 11403 | 0.98× · 11665 | **0.25×** · 32244 | 0.99× · 11665 |
| blocking 1 ms | 27.9K | 1.14× · 2458 | 1.22× · 4391 | **0.13×** · 34079 | 1.33× · 2195 |

What it says on Linux: ring code is the best choice with about one flow per ring at every size of work, and with
several flows per ring up to 250 µs; beyond, its p99 grows (24 ms against 12 ms at 500 µs). With one flow per ring,
the default is about 10 % below the tuned .NET at 5 to 20 µs and from 250 µs (a long continuation goes to the thread
pool and the next read comes back through a ring). With few rings, the default gives way between 20 and 100 µs, where
`ResumeMode.ThreadPool` is better. A blocking call never belongs on a ring.

## Where Evariops.IO.Rings does not win

- **One deep flow on a device that answers at once** (Linux, no latency): 1.42M reads/s on one core against 2.32M for
  the tuned .NET on 15.9 cores, and 1.52M for fio with batches of 32 on one core (parity within 7 %). A flow uses one
  processor at most, by design.
- **A synchronous thread per flow on a device that answers at once** (Linux, no latency): 724K reads/s from one flow
  and 9.9M from sixteen, against 675K and 8.0M for the default mode and 682K and 8.5M for ring code (0.81 to 0.94×),
  at about the same CPU per read. From 256 flows the library leads (13.5M and 16.9M against 10.1M).
- **Random writes from sixteen flows on Linux, the default mode**: 160K against 183K for a synchronous thread per
  flow (−13 %), for a quarter of its CPU; ring code does 178K.
- **Few rings for many flows that compute** (64 flows on 4 rings): from 20 to 100 µs of work, the default does 0.74 to
  0.84× the tuned .NET. `ResumeMode.ThreadPool` or `Task.Run`.
- **Durable commits**, at 16 committers: 161K against 181K for one synchronous write-through write per commit on a
  handle per thread (−11 %), for a fifth of the CPU; `pool.Run` does 179K.
- **A few flows computing for several hundred µs after each read**: 0.90 to 0.92× the tuned .NET. Use
  `pool.Run` (level) or `ResumeMode.ThreadPool`.
- **`ResumeMode.ThreadPool` with a deep flow**: every completion goes to the thread pool, which wakes a ring
  for the next operation: 79K writes/s from one flow at 32 in flight against 160K for the tuned .NET (reads: 171K
  against 161K), and 0.56M reads against 2.32M on a device without latency.
- **`ResumeMode.ThreadPool` at one to sixteen flows** (since 10 December every operation of that mode goes through the
  I/O ring, so that an asynchronous call never blocks its caller): each operation pays two thread wake-ups; one flow
  reads 6.9K blocks/s at 193 µs of CPU per read (13.3K at 15 µs before), on a device without latency 83K and 0.75M from
  one and sixteen flows against 724K and 9.9M for a synchronous thread per flow, and a group-commit journal does 0.6 to
  0.7× the tuned .NET. The default mode keeps its direct calls, made by the ring.
- **Measured with the first application's shapes (cases `w.`):** a journal whose completions take a lock on the ring
  runs at 0.37 to 0.63× the tuned .NET in the default mode. Each such case is one for the protections of the default
  mode, under study.
- **A host overloaded by other processes** (Linux, 32 busy loops on 16 processors, 256 flows computing 20 µs after each
  read): 0.32M to 0.65M reads/s in the default mode and 0.61M to 0.68M as ring code, against 0.73M to 0.83M for the
  tuned .NET with a thread-pool minimum at the number of flows, for 30 % less CPU per read. With as many threads as
  flows, .NET takes a larger share of the processors from the scheduler than the rings do; without that minimum its
  thread pool starves first (0.21M to 0.25M at the start of a run). On bare metal (64 busy loops on 32 processors),
  since ring threads ask for short slices (`14900d8`): 0.82M in the default mode against 0.85M to 1.20M.
- **Data already in the cache**: the library bypasses the system cache by default; `buffered: true` brings it level
  with `FileStream`; the memory-mapped file stays out of reach.
- **Synchronous code**: blocking on an operation is not supported. .NET's synchronous file API serves a blocked thread
  best.
- **On bare-metal Linux (Samsung 9100 PRO)**: one deep flow of ring code reads 519K and writes 628K blocks per second
  on one core, against 653K and 753K for fio with batches on one core and 578K and 1.02M for the tuned .NET on 10 and 16
  cores. Sixteen flows of ordinary code read 362K against 420K for a synchronous thread per flow (−14 %), for 3.4
  against 4.6 µs per read, on data the drive still caches (level on data at rest), and write 949K against 1.13M (−16 %),
  for 4.2 against 5.0 µs per write: the adaptive rings gather the flows, and every ring would cost more than three
  times a normal operation per operation gained. 256 writers resumed on the thread pool (`ResumeMode.ThreadPool`)
  write 1.40M to 1.62M blocks per second, 1.89M before ring threads asked for 200 µs slices: they keep 26 processors
  busy, and the slices that serve a busy machine cost them about 20 % (the default mode: 2.66M, unchanged).

## How it was measured

- **Code**: the library at commit `c427a19`, the benchmark at `f14d48f` (two corrections of its own measurement). The
  campaign also found a defect of the watch of held rings, which skipped its turn after any collection; the fix
  changes no figure of these tables. Rows marked † were measured again on 10 December, library and benchmark at
  `ee1bda2`, with the new references; the other rows are not measured again yet.
- **Method**: `quick` cases of the `m.` family ([benchmarks.md](benchmarks.md)), 3 passes of 3 s (2 s for the work
  table), medians; the cache emptied before each case; every block read verified; every write made durable within
  the measured time. CPU: the benchmark process (every thread, io_uring's workers included) plus the machine's
  interrupt time, measured from a thread at the highest priority.
- **Native tool**: fio 3.36, with the same shapes; its CPU is its process's, measured from outside.
- **How the references are built**: in the rows marked †, "best tuned .NET" is the best of four ways, by
  throughput: the asynchronous `RandomAccess` on one unbuffered handle shared by the flows (`tuned`); the same with a
  handle per flow (`tuned.own`); the same with the thread pool's minimum raised to the number of flows for the case
  (`tuned.min`: each read holds a pool thread); the synchronous
  `RandomAccess` on an unbuffered handle per flow, one thread per flow (`tuned.sync`). The cell names the synchronous
  one when it wins ("sync."). In the other rows the reference is `tuned` alone, which lowers it at 256 flows. fio with
  batches is in the fio table. In the work table the CPU per operation includes what a sleep and a wake-up cost in the
  VM (about 20 µs); two runs from files in a different state (cached, preallocated) differed by up to 40 %.
- **Bare-metal Linux**: the campaign of the references and the three trials, with the state of the device read before
  each run, and fio in three variants (plain, with registered files and buffers, and with those plus submissions in
  batches of 32), as an ordinary user; idle states at their defaults.
- **Reproduce**: the `m.` cases of the benchmark, `quick --filter m. --reps 3 --seconds 3`
  ([benchmarks.md](benchmarks.md)), and fio on the same shapes for the native rows.
