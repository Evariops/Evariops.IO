# DiskRing performance

What an application gets from DiskRing, against the best code we could write with the .NET file APIs, on
Windows (an NVMe drive) and on Linux (io_uring in WSL 2, on a RAM-backed device). Every number below is the
library called from ordinary thread-pool code, with the default pool and every option at its default, unless a
line says otherwise.

- [At a glance](#at-a-glance)
- [Every .NET file API, on Windows](#every-net-file-api-on-windows) · [Reading](#reading) · [Writing](#writing) · [Durable commits](#durable-commits)
- [Next to a busy or starved thread pool](#next-to-a-busy-or-starved-thread-pool) · [Many callers, overload](#many-callers-overload)
- [Linux specifics](#linux-specifics) · [Where DiskRing does not win](#where-diskring-does-not-win)
- [How it was measured](#how-it-was-measured)

## At a glance

Throughput, then CPU per operation (process + interrupts), .NET 10.

**Windows**, Samsung 9100 PRO (PCIe 5.0), BitLocker and an EDR on:

| Scenario | Best .NET | DiskRing | DiskRing / .NET |
|---|---:|---:|---:|
| One caller reading 4 KiB block after block | 13K/s · 61 µs · p50 70 µs | **15K/s** · 20 µs · p50 57 µs | 1.15x, ⅓ of the CPU |
| 512 callers reading 4 KiB | 931K/s · 22.7 µs | **1.07M/s** · 20.4 µs | 1.15x |
| 256 callers, 5 µs of CPU per block | 603K/s | **953K/s** | 1.58x |
| Sequential read | 11.6 GB/s (hand-written QD8), 3.3 GB/s (`FileStream`) | **13.7 GB/s** · 56 µs/MiB | 1.19x (4.2x `FileStream`) |
| 256 writers, 4 KiB | 373K/s | **486K/s** | 1.30x |
| Durable 4 KiB commits, 256 committers (`RingLog`) | 511K/s · 50 µs | **886K/s** · 9 µs | 1.73x, ⅕ of the CPU |
| 64 readers next to a thread pool busy with CPU work | 46K/s · p50 234 µs | **673K/s** · p50 86 µs | 14.6x |
| 64 readers, thread pool starved by blocking code | 20K/s (0 on .NET 11) | **626K/s** | 31x |
| 100,000 concurrent callers | 716K/s, 150 MB allocated | **1.09M/s**, under 10 MB | 1.52x |

**Linux**, WSL 2 (16 virtual processors), `null_blk` RAM disk with a 50 µs latency, XFS. .NET has no
asynchronous file I/O on Linux: `RandomAccess.ReadAsync` is a blocking `pread` on a thread-pool thread.

| Scenario | Best .NET | DiskRing | DiskRing / .NET |
|---|---:|---:|---:|
| One caller reading 4 KiB block after block | 11K/s · 97.5 µs | **13K/s** · 18.3 µs | 1.2x, ⅕ of the CPU |
| 16 callers reading 4 KiB | 169K/s · 33.8 µs | **214K/s** · 11.8 µs | 1.27x, ⅓ of the CPU |
| 256 callers reading 4 KiB | 251K/s · 23.8 µs | **0.99M to 1.3M/s** · 12 to 15 µs | 4 to 5x |
| Sequential read | 2.94 GB/s (`FileStream`) | **14.8 GB/s** (`ScanAsync`) | 5x (fio: 13.3 GB/s) |
| 256 writers, 4 KiB | 314K/s · 24.4 µs | **1.01M/s** · 6.1 µs | 3.2x |
| 64 readers next to a thread pool busy with CPU work | 289K/s | **668K/s** | 2.3x |
| 64 readers, thread pool starved by blocking code | 161K/s | **528K/s** | 3.3x |
| 100,000 concurrent callers | 315K/s | **1.07M/s** | 3.4x |

## Every .NET file API, on Windows

The campaign against every family of .NET file API (Windows, .NET 10; throughput, then CPU per operation in µs;
`FileStream` with its own buffering, memory-mapped files through a view accessor):

| Scenario | `FileStream` | Memory-mapped | Best .NET (`RandomAccess`, NoBuffering) | DiskRing from the thread pool, default pool | DiskRing on the rings, tuned pool |
|---|---:|---:|---:|---:|---:|
| Random read 4 KiB | 192K · 59 | 188K · 32 | 931K · 22.7 | 1.07M · 20.4 | **1.13M** · 19.6 |
| Sequential read 1 MiB | 6.27 GB/s · 114 | 2.35 GB/s · 348 | 11.55 GB/s · 105 | **13.74 GB/s** · 56 | 13.68 GB/s · 51 |
| Random write 4 KiB | 30K · 39 | 38K · 34 | 373K · 56 | **486K** · 40 | 479K · 42 |
| Sequential rewrite 1 MiB | 3.68 GB/s · 353 | 1.70 GB/s · 550 | **12.58 GB/s** · 380 | 12.22 GB/s · 267 | 11.71 GB/s · 214 |
| New file, 1 MiB writes | 3.22 GB/s · 312 | | **5.82 GB/s** · 249 | 5.77 GB/s · 241 | 5.45 GB/s · 220 |

- Against what most code uses (`FileStream`, memory-mapped files), DiskRing reads and writes 2 to 16 times faster
  for less CPU. "Best .NET" needs the undocumented `(FileOptions)0x20000000` (NoBuffering) and, for sequential
  reads, a hand-written pipeline of 8 overlapping requests.
- The default mode, called from the thread pool, is within 5 % of code hand-placed on the rings.
- .NET 10, .NET 11 and .NET 11 with runtime async give the same numbers within 5 % on every I/O-bound scenario.
  Next to a busy or starved thread pool, `RandomAccess.ReadAsync` loses more on .NET 11 (46K → 11K reads/s, 20K → 0),
  while DiskRing does not depend on the pool (673 to 697K and 599 to 626K on all three).

## Reading

### Random 4 KiB reads, by number of callers

| Callers | Windows: .NET | Windows: DiskRing | Linux: .NET | Linux: DiskRing |
|---:|---:|---:|---:|---:|
| 1 | 13K · 61 µs | **15K** · 20 µs | 11K · 97.5 µs | **13K** · 18.3 µs |
| 16 | | | 169K · 33.8 µs | **214K** · 11.8 µs |
| 256 | | **1.07M** (512 callers) | 251K · 23.8 µs | **0.99M to 1.3M** · 12 to 15 µs |
| 100,000 | 716K | **1.09M** | 315K | **1.07M** |

- A caller alone gets the latency of a synchronous read (the ring runs a dependent flow through a direct call)
  at a third (Windows) to a fifth (Linux) of the CPU of `RandomAccess.ReadAsync`.
- On Linux, light and moderate load are served by as many rings as the load needs, which poll for completions
  instead of sleeping when the device is fast: 16 callers 1.27x at 0.62x the CPU of the former design.
- At 256 callers and beyond, the Linux bed saturates on its own RAM disk (63 % of the machine's samples are in a
  lock of `null_blk`): the 1.0 to 1.3M range is the test device, not the library.

### CPU work after each read

256 callers, each doing some CPU work on every block (Windows, .NET 10): with 5 µs, **953K/s** against 603K/s;
with 50 µs and 500 µs the processors are the limit for both. A continuation runs inline on the ring thread
while the ring has time for it (100 µs per turn) and goes to the thread pool otherwise: short continuations
cost no thread hop, long ones keep the whole thread pool.

### Sequential reads

| | Windows | Linux |
|---|---:|---:|
| `FileStream.ReadAsync`, 1 MiB | 3.3 GB/s | 2.94 GB/s |
| Best .NET (8 overlapping 1 MiB reads, hand-written) | 11.6 GB/s | |
| `RingStream.ReadAsync`, 1 MiB | 10.9 GB/s | 14.9 GB/s |
| `ScanAsync` | **13.7 GB/s** · 56 µs of CPU per MiB | **14.8 GB/s** (15.8 with 1 MiB chunks) |
| fio, io_uring, 1 MiB at QD 8 (native) | | 13.3 GB/s |

The read-ahead of a scan follows its consumer: one 128 KiB chunk in flight at first, one more and twice as large
(up to 4 x 4 MiB) each time the consumer has to wait for the device.

## Writing

Windows, .NET 10, throughput then CPU per operation:

| Scenario | `FileStream` | Best .NET (`RandomAccess`, NoBuffering) | DiskRing |
|---|---:|---:|---:|
| Random write 4 KiB | 30K · 39 µs | 373K · 56 µs | **486K** · 40 µs |
| Sequential rewrite 1 MiB | 3.68 GB/s | **12.58 GB/s** · 380 µs/MiB | 12.22 GB/s · 267 µs/MiB |
| New file, 1 MiB writes | 3.22 GB/s | **5.82 GB/s** | 5.77 GB/s |

Sequential writes are at the device's ceiling for both; DiskRing gets there with 30 % less CPU. On Linux,
`RingWriter` extends a growing file ahead of its writes: new 512 MiB files at 10.6 to 11.1 GB/s against 6.7 to
6.8 GB/s when every write extended the file.

## Durable commits

4 KiB records, each durable before its writer goes on. Windows, NVMe with a volatile cache (a write-through write
is a FUA write); the best .NET code is one synchronous write-through write per commit, on a handle per thread.

| Committers | Best .NET | DiskRing, `WriteAsync(..., writeThrough: true)` | DiskRing, `RingLog` |
|---:|---:|---:|---:|
| 1 | **24.1K** · 29 µs | 21.5K · 32 µs | |
| 16 | **225K** · 46 µs | 218K · 48 µs | 213K · 48 µs |
| 64 | **502K** · 51 µs | 447K · 46 µs | 482K · **22 µs** |
| 256 | 511K · 50 µs | 525K · 37 µs | **886K · 9 µs** |

- `RingLog` (`file.CreateLog(start, length)`) is a durable append-only log whose concurrent appends share
  write-through writes (group commit, up to 16 writes in flight). It saves half to four fifths of the CPU per commit
  and beats one write per commit beyond about a hundred committers.
- Write, then `FlushAsync`, from many writers: on Windows the flushes of a file issued while one runs share the next
  one (64 committers: 279K commits/s instead of 79K).
- On Linux, a write-through write into written extents (`TrySetValidLength`) is one FUA write: 12.8K commits/s from
  one committer, 1.6 times write + flush. A log written with `WriteAsync` at increasing offsets: 12.0K records/s
  into written extents against 4.0K when each write grows the file.

## Next to a busy or starved thread pool

64 callers reading 4 KiB blocks while the rest of the application misuses the thread pool:

| | Windows: .NET | Windows: DiskRing | Linux: .NET | Linux: DiskRing |
|---|---:|---:|---:|---:|
| Pool busy with 2 ms CPU work items | 46K · p50 234 µs | **673K** · p50 86 µs | 289K | **668K** |
| Pool starved by blocking calls | 20K (0 on .NET 11) | **626K** | 161K | **528K** |

The rings run above normal priority and their continuations do not wait for a thread-pool worker; a ring whose
handed-over continuations are not started for 1 ms keeps them.

## Many callers, overload

- **100,000 concurrent callers**: 1.09M reads/s on Windows, allocating under 10 MB (.NET: 716K and 150 MB), and
  1.07M on Linux (.NET 315K): an operation waiting for its ring is a small pooled object, not a blocked thread.
- **Requests arriving faster than they are served** (1M/s on 4 rings, open loop): without a limit the backlog is the
  latency (p50 1 s on Windows); `QueueLimit = 256` per ring refuses the excess (p50 3.6 ms), and a server that looks at
  `pool.Waiting` before starting a request sheds for free (275K/s served, p50 2 ms, p99 5 ms).

## Linux specifics

- .NET has no asynchronous file I/O on Linux: every `ReadAsync`/`WriteAsync` is a blocking system call on a
  thread-pool thread. DiskRing runs the same code through io_uring: 4 to 5 times the throughput at 256 callers.
- fio (native, io_uring) on the same files: 1.07M random reads/s, 943K writes, 13.3 GB/s sequential. Called from
  thread-pool code, DiskRing matches it on reads and passes it on sequential reads.
- **Kernel**: from 7.3 on, writes cost 40 % less CPU and 16 writers gain 20 to 24 % (6.18: 175K writes/s at 22 µs,
  7.4-rc5: 218K at 13 µs, alternated on the same bed). Reads showed no established difference.
- Without io_uring (RHEL's sysctl, container seccomp profiles, `DISKRING_IO_URING=0`) the same rings run
  blocking calls on worker threads: 1 caller 12.9K/s, 256 callers 649K/s, a scan 13.3 GB/s.

## Where DiskRing does not win

- **One or a few durable committers**: one synchronous write-through write per commit from the committing thread
  (.NET) is as fast or slightly faster (Windows: 24.1K against 21.5K commits/s for one committer). `RingLog` wins
  only with many committers, or when CPU matters.
- **Sequential writes**: at the device's ceiling like the best .NET code (0.97x rewriting a file, for 30 % less CPU;
  0.99x creating one).
- **Code that blocks on an operation** (`.Result`, `.Wait()`): not supported; the analyzer shipped with the package
  reports it at compile time. Synchronous code is best served by .NET's synchronous file API.
- **Linux in a VM at very high load**: the numbers above come from a RAM disk in WSL 2 and show the software path;
  a real NVMe drive on bare metal has not been measured yet.

## How it was measured

- **Machine**: AMD Ryzen 9 7950X (16 cores, 32 threads), Windows 11 build 26300 (HVCI on), Samsung 9100 PRO 4 TB
  with BitLocker and an EDR that inspects every write. Linux: WSL 2 with 16 virtual processors and 32 GB on the same
  machine, kernel 6.18.58 (stock WSL), a 24 GiB `null_blk` device with a 50 µs completion latency, XFS.
- **Method**: cold cache, every block read verified, mean of the repetitions (2 to 5, 1 to 3 s each); a difference
  counts only beyond twice the combined standard deviation. CPU per operation = the benchmark process (exact cycle
  count on Windows, CPU time on Linux) + the machine's interrupt and DPC time.
- **Best .NET**: `RandomAccess` on a NoBuffering handle (`(FileOptions)0x20000000`, O_DIRECT on Linux), and for
  sequential reads a hand-written pipeline of 8 overlapping requests.
- **Dates**: Windows reads, writes and pool pressure, 2026-12-02 (phase 9; re-checked by A/B on 2026-12-03, no
  change beyond the noise); Windows durable commits and `RingLog`, 2026-12-03; Linux .NET baselines, 2026-12-02;
  Linux DiskRing, after the performance audit of 2026-12-03 (phase 11), alternated with the build before it.
- **Detail**: every API and shape on three runtimes in [comparison.md](comparison.md) (Windows) and
  [comparison-linux.md](comparison-linux.md); every experiment and decision in [experiments.md](experiments.md).
- **Reproduce**: `bench/DiskRing.Bench` (`quick --filter i.` for these scenarios, `quick --filter p12.commit` for
  commits, `bench` for the API campaign); `tools/ab.ps1` and `tools/linux/ab.sh` compare two builds in alternation.
