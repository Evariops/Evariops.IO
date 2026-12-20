# Performance

What an application gets from Evariops.IO.Rings, against every standard .NET way to do the same I/O, a tuned .NET,
and the native tool of each system. Two tables per system: the I/O alone, then the I/O with work after each read,
which shows where code should run. Windows and Linux are measured on different devices and are not to be read side by
side.

**The rule these figures are held to**: at the same shape of load, the library's CPU per operation and its latency
(p50, p99) are not above those of the best .NET code, and its throughput is not below. Where it is, the case is listed
in [Where Evariops.IO.Rings does not win](#where-evariopsiorings-does-not-win). No mechanism spends processors to wait:
a ring with nothing to do sleeps in the kernel, an idle pool costs under 0.1 % of a core, and a flow uses one processor
at most.

**How to read the cells**: throughput per second (K = thousands, M = millions; GB/s for sequential I/O), then the CPU
per operation (the process and the machine's interrupt time; per MiB for sequential I/O), then, where latency matters,
the p50 of an operation.

- [The three modes](#the-three-modes) · [How each column makes its call](#how-each-column-makes-its-call)
- [Windows](#windows): [the I/O alone](#windows-the-io-alone) · [work after each read](#windows-work-after-each-read)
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
answers at once, ring code. Ring code is not best everywhere: on Linux at medium concurrency it costs more CPU per read
(23 µs against 5.4 for the default at 16 flows), and on Windows its p99 is higher where cores are shared (see the
losses). The library is built for unbuffered I/O into aligned memory: data already in the system cache is off target.

**Where the CPU saved at one and sixteen flows comes from**: the library makes a synchronous call for a flow alone on
its ring (Windows), or gathers the flows on few rings (Linux, adaptive rings). The gain measures what .NET's asynchronous
path costs, not the ring: on the ring's own path, at 256 flows on Windows, the library saves 8 % of the CPU per read.
Against .NET's synchronous call on a thread per flow, the library is level at one flow on both systems and at sixteen
on Windows; on Linux from sixteen flows it uses a quarter to three quarters of that CPU.

## How each column makes its call

A *flow* keeps Q operations in flight: it issues them, awaits the oldest, checks the block (its first 8 bytes are its
offset), and replaces it. "N flows" are N such flows at once; synchronous ways run one thread per flow. Offsets are
random and 4 KiB-aligned. Every write is made durable within the measured time.

| Column | Opening | Buffer | Call |
|---|---|---|---|
| `FileStream` | `new FileStream(path, FileMode.Open, access)`, one per flow (`useAsync: true` for the asynchronous one) | `new byte[4096]` | `Position = offset; ReadExactly(buffer)` or `await ReadAsync(buffer)` |
| `RandomAccess` | `File.OpenHandle(path)` shared (`FileOptions.Asynchronous` for the asynchronous handle) | `new byte[4096]` | `RandomAccess.Read(handle, buffer, offset)` or `await RandomAccess.ReadAsync(...)` |
| memory-mapped | `MemoryMappedFile.CreateFromFile(path, FileMode.Open)` and `CreateViewAccessor()` | `new byte[4096]` | `accessor.ReadArray(offset, buffer, 0, 4096)`; writes made durable by `accessor.Flush()` then `FileStream.Flush(true)` |
| .NET tuned | `File.OpenHandle(path, ..., FileOptions.Asynchronous \| (FileOptions)0x20000000 \| RandomAccess)`: no system cache (`FILE_FLAG_NO_BUFFERING`, not named by .NET; `O_DIRECT` on Linux) | 4 KiB aligned, outside the managed heap | `await RandomAccess.ReadAsync(handle, buffer, offset)`; sequential: 8 requests of 1 MiB in flight, written by hand; commits: a synchronous `RandomAccess.Write` on an unbuffered `WriteThrough` handle per thread |
| Evariops.IO.Rings | `RingFile.Open(path, pool: pool)`, the default options | `RingMemory.Allocate(4096)` | `await file.ReadAsync(offset, buffer)`; sequential: `ScanAsync`, `CreateWriter`; commits: `WriteAsync(..., writeThrough: true)` |

The standard ways use the system cache, as such code is written; the cache is emptied before each case. Each way
reads its own copy of the files (on NTFS, uncached I/O on a file that has a cache section serializes).

## Windows

AMD Ryzen 9 7950X (16 cores, 32 threads), 64 GB, Windows 11 Pro build 26300, a Samsung 9100 PRO 4 TB (NVMe PCIe 5.0)
with BitLocker and an endpoint security agent (they take 7 to 16 µs of kernel CPU per operation, for every method),
.NET 10. Files of 32 GiB.

### Windows: the I/O alone

| Scenario | Best standard .NET | Best tuned .NET | `ResumeMode.Ring` (default) | `ResumeMode.ThreadPool` | `pool.Run` |
|---|---:|---:|---:|---:|---:|
| Random 4 KiB reads, 1 flow, 1 in flight † | 10.2K · 33 µs · p50 92 µs (`RandomAccess`) | 11.9K · 21 µs · p50 79 µs (sync.) | 11.7K · 22 µs · p50 81 µs | 9.9K · 63 µs | 11.8K · 22 µs |
| Random reads, 16 flows † | 144K · 32 µs (`FileStream`) | 185K · 14 µs (sync.) | 181K · 15 µs | 152K · 37 µs | 182K · 15 µs |
| Random reads, 256 flows † | 216K · 140 µs (`FileStream`) | 982K · 25 µs (sync.) | **1.03M · 22 µs** | 698K · 35 µs | 886K · 24 µs |
| Random reads, 1 flow, 32 in flight † | 28K · 35 µs | 130K · 23 µs (3.0 cores) | **138K · 8 µs (1.1 cores)** | 228K · 31 µs (7 cores) | 138K · 8 µs |
| Random reads, 16 flows, 32 in flight each † | 36K · 122 µs | 798K · 26 µs | 312K · 9 µs ² | 788K · 31 µs | **870K · 20 µs** |
| Random reads, 100,000 flows | 118K · 8 µs | 708K · 26 µs, 141 B/op | **873K · 26 µs, 36 B/op** | 879K · 26 µs | 1.06M · 21 µs, 0 B/op |
| Random 4 KiB writes, 1 flow † | 39K · 36 µs ³ | 27.7K · 23 µs · p50 32 µs (sync.) | 27.7K · 21 µs · p50 32 µs | 17.4K · 59 µs | 25.9K · 25 µs |
| Random writes, 16 flows † | 38K · 70 µs ³ | 242K · 43 µs (sync.) | 227K · 44 µs | 161K · 57 µs | 226K · 42 µs |
| Random writes, 256 flows † | 73K · 19 µs ³ | 520K · 51 µs (sync.) | **502K · 38 µs** | 380K · 55 µs | 509K · 39 µs |
| Random writes, 1 flow, 32 in flight † | 37K · 50 µs | 117K · 32 µs | **123K · 14 µs** | 242K · 50 µs | 123K · 15 µs |
| Sequential 1 MiB reads, 1 reader | 6.3 GB/s · 103 µs | 13.3 GB/s · 112 µs | **13.3 GB/s · 65 µs** | 13.3 GB/s · 76 µs | 13.3 GB/s · 52 µs |
| Sequential reads, 4 readers | 10.0 GB/s · 239 µs | 11.4 GB/s · 118 µs | **12.1 GB/s · 73 µs** | 12.1 GB/s · 75 µs | 12.0 GB/s · 71 µs |
| Sequential rewrite | 3.5 GB/s · 327 µs | 7.3 GB/s · 244 µs | **9.9 GB/s · 237 µs** | 10.0 GB/s · 239 µs | 8.2 GB/s · 226 µs |
| New file, 1 MiB writes | 2.9 GB/s · 370 µs | 3.9 GB/s · 285 µs | **6.0 GB/s · 251 µs** | 6.0 GB/s · 220 µs | 5.2 GB/s · 248 µs |
| Durable 4 KiB commits, 1 committer | 14.5K · 65 µs | **25.6K · 26 µs · p50 32 µs** | 23.4K · 27 µs · p50 44 µs | 23.9K · 28 µs | 23.9K · 26 µs |
| Durable commits, 16 committers | 114K · 53 µs | **232K · 45 µs** | 230K · 44 µs | 229K · 47 µs | 231K · 44 µs |
| Durable commits, 64 committers | 113K · 53 µs | **520K · 51 µs** | 463K · 43 µs | 377K · 55 µs ¹ | 451K · 44 µs |
| Durable commits, 256 committers | 113K · 52 µs | 516K · 51 µs | **503K · 40 µs** | 370K · 55 µs ¹ | 505K · 39 µs |
| Small files of 64 KiB, 1 caller (files/s) | 3,861 · 242 µs | 4,066 · 238 µs | **4,930 · 188 µs** | 4,692 · 236 µs | 5,038 · 184 µs |
| Small files, 16 callers | 26.8K · 264 µs | 35.8K · 327 µs | **44.9K · 253 µs** | 39.7K · 342 µs | 43.3K · 299 µs |
| Small files, 64 callers | 30.9K · 290 µs | 62.1K · 317 µs | **78.6K · 279 µs** | 72.5K · 296 µs | 78.4K · 288 µs |

† Measured again on 10 December with the new references (commit `9df54e2`); the standard column is from the first
campaign. "Best tuned .NET" is the best of four ways to tune .NET (see [How it was measured](#how-it-was-measured));
"sync." names the synchronous one, a thread per flow.
¹ Measured when `ResumeMode.ThreadPool` made a solo operation's synchronous call on the caller's own thread: with
hundreds of callers these calls blocked the thread pool's workers and fed on each other (one pass in three at 128K
reads/s; 256 flows computing 1 ms after each read, passes from 12.6K to 29.8K and a p99 of 143 ms). Those calls were
removed on 10 December ([design.md](design.md#measured-and-dropped)); the rows marked † measure the column without them.
² Bimodal (passes from 259K to 435K): deep flows of ordinary code gather on the rings where they resumed. Use
`pool.Run`.
³ The standard ways write into the system cache and pay the drive at the final flush; the kernel threads that write
the cache's pages (with the encryption) are not counted in their CPU.

`RandomAccess` on a shared synchronous handle serializes on Windows: 10K reads/s whatever the number of flows.

**DiskSpd** on the same file and shapes, for reference (one thread per flow, Q overlapped requests per thread, no
software cache; its CPU is its process's alone, without the interrupts, so the library's process share is given next
to it):

| Scenario | DiskSpd | `ResumeMode.Ring` (default): throughput · process CPU | `pool.Run` |
|---|---:|---:|---:|
| Random 4 KiB reads, 1 flow | 10.4K · 11.8 µs · p50 92 µs | 11.4K · 13.8 µs · p50 82 µs | 11.4K · 13.6 µs |
| 16 flows | 171K · 8.8 µs | 177K · 10.3 µs | 176K · 10.9 µs |
| 256 flows | 964K · 17.3 µs | 1.04M · 13.8 µs | 1.02M · 13.9 µs |
| 1 flow, 32 in flight | 115K · 6.7 µs | 137K · 4.6 µs | 137K · 4.6 µs |
| 16 flows, 32 in flight each | 889K · 11.5 µs | 352K · 5.3 µs | 869K · 12.1 µs |
| Sequential 1 MiB reads, 1 reader | 13.2 GB/s · 26 µs | 13.3 GB/s · 35 µs | 13.3 GB/s · 23 µs |
| Sequential reads, 4 readers | 13.3 GB/s · 32 µs | 12.1 GB/s · 36 µs | 12.0 GB/s · 26 µs |

**Data already in the system cache** (off target): a 1 GiB file read whole just before. The default library and the
tuned .NET bypass the cache and read the drive (11K reads/s from one flow); `FileStream` reads memory (338K), the
memory-mapped file 0.92M to 10.6M. With `RingFile.Open(..., buffered: true)` the library goes through the cache and
joins `FileStream` (322K, 281K, 276K from 1, 16 and 256 flows).

### Windows: work after each read

Each flow reads a 4 KiB block, then computes W µs on it (or makes a blocking call of about 1.5 ms), and starts again.
Each cell: the mode's throughput divided by the tuned .NET's on the same shape (1.00× = level), then the p99 of a cycle
in µs. **Bold**: at least 10 % below the tuned .NET.

**P: 16 flows, about one per ring.**

| W | .NET tuned (reads/s) | `ResumeMode.Ring` | `ResumeMode.ThreadPool` | `pool.Run` | `pool.Run` + `Task.Run` |
|---|---:|---:|---:|---:|---:|
| 0 µs | 167K | 1.06× · 139 | 1.05× · 142 | 1.06× · 139 | 1.07× · 139 |
| 5 µs | 160K | 1.04× · 142 | 1.02× · 146 | 1.06× · 142 | **0.84×** · 171 |
| 20 µs | 133K | 1.05× · 162 | 1.05× · 162 | 1.08× · 158 | **0.89×** · 184 |
| 50 µs | 105K | 1.03× · 194 | 1.03× · 194 | 1.05× · 190 | 0.93× · 214 |
| 100 µs | 77K | 1.03× · 253 | 1.03× · 253 | 1.04× · 253 | 0.97× · 266 |
| 250 µs | 43K | 1.04× · 416 | 1.04× · 416 | 1.03× · 429 | 0.99× · 442 |
| 500 µs | 25.6K | 0.99× · 1062 | 1.03× · 672 | 1.02× · 685 | 0.99× · 710 |
| 1 ms | 14.1K | 1.01× · 1190 | 1.02× · 1190 | 1.01× · 1190 | 0.99× · 1242 |
| blocking 1.5 ms | 10.5K | 0.99× · 2022 | 1.00× · 1600 | 1.01× · 1574 | 1.01× · 1574 |

**Q: 256 flows, about 8 per ring.**

| W | .NET tuned (reads/s) | `ResumeMode.Ring` | `ResumeMode.ThreadPool` ¹ | `pool.Run` | `pool.Run` + `Task.Run` |
|---|---:|---:|---:|---:|---:|
| 0 µs | 850K | 1.22× · 960 | **0.82×** · 7885 | 1.18× · 3251 | 1.15× · 3533 |
| 5 µs | 649K | 1.44× · 1242 | 1.04× · 2432 | 1.40× · 2432 | 1.17× · 2022 |
| 20 µs | 545K | 1.16× · 2483 | **0.85×** · 858 | 1.15× · 3328 | 0.98× · 1190 |
| 50 µs | 360K | 1.08× · 2534 | **0.86×** · 1344 | 0.96× · 6093 | 0.95× · 1664 |
| 100 µs | 227K | 1.00× · 4250 | **0.77×** · 13005 | 0.91× · 9523 | 0.95× · 1600 |
| 250 µs | 105K | 1.03× · 10138 | **0.76×** · 43827 | 0.93× · 13005 | 0.99× · 2995 |
| 500 µs | 56.5K | 1.00× · 5376 | **0.85×** · 89293 | 0.95× · 26010 | 0.99× · 6195 |
| 1 ms | 29.0K | 0.99× · 11366 | **0.54×** · 149094 | 0.97× · 48742 | 0.99× · 11162 |
| blocking 1.5 ms | 24.9K | 1.13× · 11981 | 1.52× · 1715 | 0.93× · 82739 | 1.59× · 10138 |

**R: 64 flows on a pool limited to 4 rings (16 per ring).**

| W | .NET tuned (reads/s) | `ResumeMode.Ring` | `ResumeMode.ThreadPool` | `pool.Run` | `pool.Run` + `Task.Run` |
|---|---:|---:|---:|---:|---:|
| 0 µs | 531K | **0.73×** · 374 | **0.55×** · 608 | **0.79×** · 278 | **0.79×** · 285 |
| 5 µs | 459K | **0.56×** · 531 | **0.62×** · 659 | **0.58×** · 355 | **0.63×** · 400 |
| 20 µs | 429K | **0.48×** · 570 | **0.61×** · 621 | **0.31×** · 659 | **0.62×** · 400 |
| 50 µs | 308K | **0.57×** · 634 | **0.80×** · 582 | **0.22×** · 1370 | **0.80×** · 406 |
| 100 µs | 211K | **0.75×** · 659 | 1.08× · 621 | **0.17×** · 2586 | 1.10× · 621 |
| 250 µs | 103K | **0.85×** · 1062 | 1.01× · 986 | **0.15×** · 6298 | 1.03× · 986 |
| 500 µs | 55.1K | 1.03× · 1549 | 1.02× · 1523 | **0.14×** · 12390 | 1.02× · 1600 |
| 1 ms | 28.7K | 1.00× · 3533 | 1.02× · 3533 | **0.14×** · 29901 | 1.00× · 2995 |
| blocking 1.5 ms | 22.5K | 1.09× · 3098 | 1.38× · 3251 | **0.12×** · 44646 | 1.46× · 3046 |

What it says on Windows:

- **About one flow per ring** (P): every mode is level with the tuned .NET or above, whatever the work, for 20 to
  35 % less CPU up to 100 µs. Handing the work to the thread pool from ring code (`await Task.Run`) only costs there:
  25 to 30 µs of CPU per read and up to 16 % of throughput.
- **Several flows per ring** (Q): the default stays level with the tuned .NET or above at every size of work, its
  p99 at or below the tuned .NET's. Ring code holds its throughput up to 20 µs of work, but from 50 µs its p99 grows
  (6 ms against 2.5 ms; 49 ms at 1 ms of work): there, hand the work over with `Task.Run`.
- **Few rings for many flows** (R, 4 rings): between 5 and 250 µs of work, ordinary code resumed on the ring is
  held by the 4 ring threads (0.48 to 0.85× the tuned .NET); `ResumeMode.ThreadPool` does 0.61 to 1.08×. Ring code
  that computes there is capped at 4 cores. An application that limits its rings and computes after its awaits
  should use `ResumeMode.ThreadPool` or hand the work over.
- **A blocking call** never belongs on a ring: as ring code, 0.93× with a p99 of 83 ms on Q, 0.12× on R.

## Linux

The same machine, WSL 2 with 16 virtual processors and 31 GiB, kernel 6.18. The device is a RAM-backed `null_blk` with
a 50 µs completion latency, formatted XFS (data files of 4 GiB): it measures the software path, not a drive. .NET has
no asynchronous file I/O on Linux: `RandomAccess.ReadAsync` is a blocking `pread` on a thread-pool thread, and the
tuned .NET opens its files `O_DIRECT`.

### Linux: the I/O alone

| Scenario | Best standard .NET ⁴ | Best tuned .NET | `ResumeMode.Ring` (default) | `ResumeMode.ThreadPool` | `pool.Run` |
|---|---:|---:|---:|---:|---:|
| Random 4 KiB reads, 1 flow, 1 in flight † | 12.7K · 17 µs · p50 77 µs (`FileStream`) | 13.3K · 14 µs · p50 73 µs (sync.) | 13.1K · 15 µs · p50 73 µs | 6.9K · 193 µs | 13.2K · 15 µs |
| Random reads, 16 flows † | 181K · 26 µs (`RandomAccess`) | 184K · 21 µs (sync.) | **177K · 5.4 µs** | 156K · 34 µs | 181K · 23 µs |
| Random reads, 256 flows † | memory ⁴ | 1.23M · 13 µs (sync.) | **1.31M · 10 µs** | 976K · 16 µs | 1.32M · 12 µs |
| Random reads, 1 flow, 32 in flight † | 195K · 39 µs | 161K · 31 µs (5 cores) | **273K · 2.7 µs (0.73 core)** | 171K · 18 µs | 281K · 2.5 µs |
| Random reads, 16 flows, 32 in flight each † | 821K · 11 µs | 182K · 22 µs | 563K · 2.6 µs | 790K · 14 µs | **1.32M · 12 µs** |
| Random reads, 100,000 flows | 920K · 5 µs | 273K · 23 µs | **1.05M · 14 µs** | 921K · 16 µs | 1.10M · 15 µs |
| Random 4 KiB writes, 1 flow † | memory ⁴ | 13.3K · 14 µs (sync.) | 13.0K · 15 µs | 6.6K · 194 µs | 13.0K · 16 µs |
| Random writes, 16 flows † | memory ⁴ | **183K · 22 µs** (sync.) | 160K · 5.2 µs | 115K · 57 µs | 178K · 24 µs |
| Random writes, 256 flows † | memory ⁴ | 729K · 15 µs (sync.) | **1.30M · 5.5 µs** | 1.11M · 9.0 µs | 1.35M · 3.7 µs |
| Random writes, 1 flow, 32 in flight † | memory ⁴ | 160K · 32 µs | **197K · 5.9 µs** | 79K · 43 µs | 230K · 2.5 µs |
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

† Measured again on 10 December with the new references (commit `9df54e2`), as on Windows.
⁴ The standard ways go through the page cache: their writes go to memory and reach the device at the final flush,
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
locked-memory limit of common distributions (8 MiB) and with the test bed's (4 GiB), 10 December, commit `0cd2ed8`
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
without latency, 5 to 10 %. On Linux 6.12 and later, since `3548493`, ring threads ask the scheduler for slices of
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
| 256 flows | 7.1M · 2.3 µs | 13.4M ⁵ | – | 13.6M · 1.1 µs | 17.0M · 0.9 µs |
| 1 flow, 32 in flight † | 529K · 2.0 µs | 642K · 1.7 µs | **1.52M · 0.7 µs** | 1.42M · 0.7 µs | 1.46M · 0.7 µs |
| 16 flows, 32 in flight each † | 7.1M · 2.2 µs | 8.5M · 1.9 µs | **19.9M · 0.8 µs** | 2.3M · 0.8 µs | 17.9M · 0.9 µs |

⁵ fio's CPU at 256 jobs counts the start of its 256 processes: not comparable. Batches are of no use with one request in
flight ("–"). Rows marked †: fio on 10 December (its own run), the library from the campaign of the new references.

**Data already in the page cache** (off target): the standard ways read memory (0.9M to 1.2M reads/s from one flow,
7M to 11.5M from 16 and 256); the default library reads the device (12.9K); with `buffered: true`, 1.03M from one flow
and 7.95M from 16 and 256, 0.7 to 0.84× `FileStream`.

### Linux: a real NVMe drive, bare metal

The tables above run in a VM on a device in memory. These run on bare metal: AMD Ryzen 9 7950X (16 cores, 32 logical
processors), 61 GiB, Samsung 9100 PRO 4 TB (PCIe 5), XFS without encryption, kernel 7.3.8, as an ordinary user with the
common locked-memory limit (8 MiB), the power profile "performance" and the default idle states. 13 December, library
and benchmark at `5e692cc`, the measurement kit ([benchmarks.md](benchmarks.md)): 3 passes of 3 s, medians; fio 3.43 on
the same files and shapes.

| Scenario | Best tuned .NET | `ResumeMode.Ring` (default) | `ResumeMode.ThreadPool` | `pool.Run` | fio ⁶ |
|---|---:|---:|---:|---:|---:|
| Random 4 KiB reads, 1 flow, 1 in flight | 28.1K · 5.4 µs · p50 34 µs (sync.) | 28.0K · 6.0 µs · p50 34 µs | 25.1K · 67 µs · p50 38 µs | 28.0K · 6.0 µs · p50 34 µs | 28.2K · 10.9 µs · p50 33 µs |
| Random reads, 16 flows | **420K · 4.6 µs** (sync.) | 362K · 3.4 µs ⁷ | 373K · 20 µs | 417K · 4.8 µs | 420K · 5.3 µs |
| Random reads, 256 flows | 2.23M · 10.2 µs | **2.32M · 5.5 µs** | 2.12M · 13.8 µs | 2.33M · 5.5 µs | 2.24M · 9.2 µs |
| Random reads, 1 flow, 32 in flight | **578K · 17.5 µs (10 cores)** | 502K · 2.1 µs (1.1 core) | 568K · 9.4 µs | 519K · 2.1 µs | 653K · 2.4 µs (batches) |
| Random reads, 16 flows, 32 in flight each | 828K · 5.2 µs | 2.30M · 3.5 µs ⁸ | 2.24M · 10.7 µs | **2.31M · 3.9 µs** | 2.34M · 4.2 µs (batches) |
| Random 4 KiB writes, 1 flow | 99.3K · 4.9 µs · p50 9 µs (sync.) | 97.1K · 5.1 µs · p50 9 µs | 71.7K · 35 µs · p50 13 µs | 96.9K · 5.3 µs · p50 10 µs | 100K · 6.5 µs · p50 7 µs |
| Random writes, 16 flows | **1.13M · 5.0 µs** (sync.) | 949K · 4.2 µs ¹⁰ | 797K · 17.8 µs | 1.09M · 5.7 µs | 1.11M · 5.5 µs |
| Random writes, 256 flows | 1.43M · 14.8 µs | 2.66M · 4.0 µs | 1.42M · 17.8 µs ⁹ | **2.69M · 4.0 µs** | 1.53M · 16.7 µs |
| Random writes, 1 flow, 32 in flight | **1.02M · 15.5 µs (16 cores)** | 527K · 2.3 µs | 783K · 8.0 µs | 628K · 2.2 µs | 753K · 2.1 µs (batches) |

⁶ fio with `--registerfiles --fixedbufs`, one job per flow; with 32 in flight, also in batches of 32 (the best native
case: one job reaps 1 to 32 completions and submits what it issued in one call). At one flow its CPU counts the start
of its process.
⁷ The adaptive rings put the 16 flows on two rings (83 % of the operations), for a third less CPU than ring code: each
flow waits for the others' turn (p50 44 µs against 36). Two operations per ring instead of eight: 408K at 4.0 µs;
every ring: 420K at 4.6 µs. Each read gained cost 4 to 5 times a normal read: the default stays.
⁸ Until `e1edd79` the deep flows gathered on the two or three rings where they resumed and saturated them: 1.81M
(1.57M to 1.75M in an A/B). A ring that several flows saturate now moves them one by one to the idlest ring (see
[design.md](design.md)); each read gained costs 2.8 times a read.
⁹ 1.40M to 1.62M from one pass to the next (at `e1edd79`, 1.35M to 1.70M); 1.89M before ring threads asked for slices
of 200 µs (`3548493`): 256 writers resumed on the thread pool keep 26 processors busy, and the short slices of the rings cost them 22 % (0.5 ms: 7 %; 1 ms: 4 %). The io-wq workers, which
inherit the slice, are not the cause: given the system's slice back, 2 %. Kept: in the same mode the same slices bring a
busy thread pool from 67K to 218K reads/s (0.5 ms: 123K; 1 ms: 72K), and the default mode loses nothing.
¹⁰ The adaptive rings keep 8 to 10 rings for the 16 writers (two flows per ring), for a sixth less CPU per write than a
synchronous thread per flow (p50 16 µs against 14). Until `5e692cc` the ring threads, which preempt one another for
microseconds on an idle machine, counted as a contended machine and kept all 32 rings: 1.09M at 5.7 µs, each write
gained costing 4 to 5 times a write (see [design.md](design.md)). Ring code keeps one ring per flow.

**The drive's own state moves the figures more than any way of doing I/O.** These figures read data written within
the hour, which the drive still holds in its write cache (SLC): 34 µs per read at queue depth 1. Once the drive has
moved it to its main memory, the same file reads at 56 µs, and 16 flows read 256K (default, 3.9 µs), 260K (ring code)
and 261K (synchronous thread per flow, 4.5 µs) blocks per second: the device sets the pace, and the default is level.
The drive moves the data in the background, after large writes rather than after a time; the kit probes the state
before each run (`device.txt`). The drive's ceiling is 2.33M random reads per second, reached by every way from 256
flows and by the default mode, ring code and the thread pool from 16 deep flows.

**One deep flow on one core.** The library's ring is not limited by its processor there (1.1 cores at 502K): until
`d0b6541` a code ring did not submit while the completions of a deep flow kept coming, and the device ran dry (ring code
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
for up to 15 % more CPU per read (at `c68c895`, 3 passes of 4 s).

**Trials.** Under a CPU quota of two processors (a systemd scope), 256 flows in the default mode read 1.50M to 1.52M
blocks per second at `866258d`, against 0.33M to 0.34M for a synchronous thread per flow. Before it, 0.84M to 1.54M from
one run to the next: the pool sees two processors and makes two rings, and a debt of one ring at the start (a
continuation over its budget) sent its flows to the other ring for good, where they shared one processor (see
[design.md](design.md)). On a host overloaded by 64 busy loops, 256 flows read 1.53M in the default mode at `3548493`
against 1.54M to 1.58M for a synchronous thread per flow, 16 flows 288K against 196K to 269K, and with 20 µs of work
0.82M against 0.85M to 1.20M for the best tuned .NET. Before it, 0.98M to 1.08M, 198K to 207K and 0.49M to 0.71M: a ring
woken by a completion waited behind the busy loops, which a thread per flow does too but with eight times as many
threads to share the processors. Ring threads now ask the scheduler for slices of 200 µs, which lets a waking ring
preempt a busy thread without any privilege (see [design.md](design.md)). A cold start costs the first second 1 to 6 %
of its reads and up to half its CPU per read.

### Linux: work after each read

The same shapes as on Windows. With the tuned .NET, each read blocks a thread-pool thread: at 256 flows the thread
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

- **Latency tails on Windows, the default mode against the tuned .NET** (p99, µs): 100,000 flows 609,000 against
  298,000; 256 writers 4,659 against 960 for a synchronous thread per writer, which writes 520K blocks/s against
  502K (the library uses a quarter less CPU per write); 256 committers 4,659 against 1,037; 64 committers 317 against
  214. At
  100,000 flows the flows are not served evenly either: when the async method they share is handed to the thread pool
  after a long hold, the pool falls behind and part of the flows waits seconds (from none to 64,000 flows of 100,000
  without a read in 3 s, over eight runs); ring code serves every flow about as often (p99 1.4 to 1.6 times the mean
  cycle). On Linux the default mode is even (1.5 to 1.8 times).
- **Ring code is not the best mode everywhere**: on Windows at 256 flows its p99 is 2.5 to 2.8 times the tuned .NET's
  with no work at all (3,098 µs against 1,267; the default mode 858). The cause is not established yet.
- **Several deep flows of ordinary code on Windows** (16 flows keeping 32 reads in flight each): 312K reads/s (bimodal)
  against 798K for the tuned .NET, and 870K as ring code (`pool.Run`): the flows gather on the rings where they
  resumed. On Linux a ring that several flows saturate moves them one by one to the idlest ring since `e1edd79`: on
  bare metal the default reads 2.30M against 2.31M for ring code (1.81M before). The Linux test beds measured it before
  that change: 563K against 182K for the tuned .NET at 50 µs (fio with batches: 1.67M), 2.3M against 4.6M without
  latency; as ring code, 1.32M and 17.9M.
- **One deep flow on a device that answers at once** (Linux, no latency): 1.42M reads/s on one core against 2.32M for
  the tuned .NET on 15.9 cores, and 1.52M for fio with batches of 32 on one core (parity within 7 %). A flow uses one
  processor at most, by design.
- **A synchronous thread per flow on a device that answers at once** (Linux, no latency): 724K reads/s from one flow
  and 9.9M from sixteen, against 675K and 8.0M for the default mode and 682K and 8.5M for ring code (0.81 to 0.94×),
  at about the same CPU per read. From 256 flows the library leads (13.5M and 16.9M against 10.1M).
- **Random writes from sixteen flows on Linux, the default mode**: 160K against 183K for a synchronous thread per
  flow (−13 %), for a quarter of its CPU; ring code does 178K.
- **Few rings for many flows that compute** (64 flows on 4 rings): from 5 to 250 µs of work, the default does 0.48 to
  0.85× the tuned .NET on Windows, 0.74 to 0.84× on Linux from 20 to 100 µs. `ResumeMode.ThreadPool` or `Task.Run`.
- **Durable commits on Windows**: one synchronous write-through write per commit on a handle per thread is 1 to 11 %
  faster, and its latency from one committer is lower (p50 32 against 44 µs); the library uses 14 to 23 % less CPU
  per commit from 64 committers. On Linux, at 16 committers: 161K against 181K (−11 %), for a fifth of the CPU;
  `pool.Run` does 179K.
- **On Linux, a few flows computing for several hundred µs after each read**: 0.90 to 0.92× the tuned .NET. Use
  `pool.Run` (level) or `ResumeMode.ThreadPool`.
- **`ResumeMode.ThreadPool` with a deep flow on Linux**: every completion goes to the thread pool, which wakes a ring
  for the next operation: 79K writes/s from one flow at 32 in flight against 160K for the tuned .NET (reads: 171K
  against 161K), and 0.56M reads against 2.32M on a device without latency.
- **`ResumeMode.ThreadPool` at one to sixteen flows** (since 10 December every operation of that mode goes through the
  I/O ring, so that an asynchronous call never blocks its caller): one durable commit at a time, 17.6K commits/s
  against 28.7K for a synchronous write-through write per thread; 16 readers, 153K reads/s against 172K, for 1.3 times
  the CPU. On Linux, where each operation of that mode now pays two thread wake-ups, one flow reads 6.9K blocks/s at
  193 µs of CPU per read (13.3K at 15 µs before), on a device without latency 83K and 0.75M from one and sixteen flows
  against 724K and 9.9M for a synchronous thread per flow, and a group-commit journal does 0.6 to 0.7× the tuned .NET.
  The default mode keeps its direct calls, made by the ring.
- **Measured with the first application's shapes (10 December, Windows, cases `w.`):** with 2,048 files kept open and
  the default 32 rings, 0.91 to 0.95× the tuned .NET's reads, for 1.2 to 1.3 times its CPU per read and a long tail
  (waits of 0.1 to 0.2 s; about 80,000 handles opened by the rings); with 16 rings and some work after each read, level
  or better. Callers that share one async method with background work that holds rings lose up to 29 % (the method is
  handed over for all). On Linux, a journal whose completions take a lock on the ring runs at 0.37 to 0.63× the tuned
  .NET in the default mode. In a process confined to two processors, the default mode's p99 with work after each read
  is 8 times the tuned .NET's. Each is a case for the protections of the default mode, under study.
- **A host overloaded by other processes** (Linux, 32 busy loops on 16 processors, 256 flows computing 20 µs after each
  read): 0.32M to 0.65M reads/s in the default mode and 0.61M to 0.68M as ring code, against 0.73M to 0.83M for the
  tuned .NET with a thread-pool minimum at the number of flows, for 30 % less CPU per read. With as many threads as
  flows, .NET takes a larger share of the processors from the scheduler than the rings do; without that minimum its
  thread pool starves first (0.21M to 0.25M at the start of a run). On bare metal (64 busy loops on 32 processors),
  since ring threads ask for short slices (`3548493`): 0.82M in the default mode against 0.85M to 1.20M. On Windows (32
  busy processes on 32 logical processors) the default mode falls further: 256 flows read 0.23M to 0.52M against 0.88M
  to 0.91M for a synchronous thread per flow, and with 20 µs of work 35K to 186K against 102K to 140K for the tuned
  .NET; ring code holds (1.02M to 1.05M, and 0.66M to 0.68M with work). There the continuations of the flows' common
  method are preempted for up to 180 ms, the method is handed to the thread pool, and the pool competes with the busy
  processes; Windows gives the library no signal of a preemption to tell it from a long continuation.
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
- **Not measured**: an unencrypted Windows volume.

## How it was measured

- **Code**: the library at commit `d8b9bfc`, the benchmark at `1d32d2e` (two corrections of its own measurement). The
  campaign also found a defect of the watch of held rings, which skipped its turn after any collection; the fix
  changes no figure of these tables. Rows marked † were measured again on 10 December, library and benchmark at
  `9df54e2`, with the new references; the other rows are not measured again yet.
- **Method**: `quick` cases of the `m.` family ([benchmarks.md](benchmarks.md)), 3 passes of 3 s (2 s for the work
  table), medians; the cache emptied before each case; every block read verified; every write made durable within
  the measured time. CPU: the benchmark process (an exact cycle count on Windows, every thread including io_uring's
  workers on Linux) plus the machine's interrupt time, measured from a thread at the highest priority.
- **Native tools**: DiskSpd 2.x (from CrystalDiskMark 9.0.1) on Windows, fio 3.36 on Linux, with the same shapes; their
  CPU is their process's, measured from outside.
- **How the references are built**: in the rows marked †, "best tuned .NET" is the best of four ways, by
  throughput: the asynchronous `RandomAccess` on one unbuffered handle shared by the flows (`tuned`); the same with a
  handle per flow (`tuned.own`: NTFS serializes writes per file object); the same with the thread pool's minimum
  raised to the number of flows for the case (`tuned.min`: on Linux each read holds a pool thread); the synchronous
  `RandomAccess` on an unbuffered handle per flow, one thread per flow (`tuned.sync`). The cell names the synchronous
  one when it wins ("sync."). In the other rows the reference is `tuned` alone, which lowers it at 256 writers on
  Windows and at 256 flows on Linux. fio with batches is in the fio table. The work-table cells at 1.00× were measured
  on a machine saturated by the case itself (29 to 31 cores busy of 32); on Linux the CPU per operation includes what
  a sleep and a wake-up cost in the VM (about 20 µs); two runs from files in a different state (cached, preallocated)
  differed by up to 40 %.
- **Bare-metal Linux**: `tools/linux/kit.sh <bench dir>` (campaign of the references and the three
  trials, with the state of the device before each run) and `SHAPES=m VARIANTS="fio fio.reg fio.batch"
  DIR=<bench dir> tools/linux/fio-shapes.sh`, as an ordinary user; idle states at their defaults.
- **Reproduce**: `tools\options.ps1 -Variants "w=" -Cases m. -Passes 3 -Seconds 3` (Windows) or
  `CASES=m. VARIANTS='w=' tools/linux/options.sh` (Linux), then `tools\tables.ps1` on the result folders;
  `tools\diskspd.ps1 -Shapes m` and `SHAPES=m tools/linux/fio-shapes.sh` for the native rows.
