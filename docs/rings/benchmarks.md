# Benchmarks and measurement tools

How to measure Evariops.IO.Rings on your own machine, and the tools used to decide every change and every default.

- [The benchmark](#the-benchmark) · [Case families](#case-families) · [Reading the output](#reading-the-output)
- [Comparing two builds](#comparing-two-builds)
- [Kernel traces on Windows](#kernel-traces-on-windows)
- [A Linux test bed in WSL](#a-linux-test-bed-in-wsl)
- [Pitfalls](#pitfalls)

## The benchmark

`bench/Evariops.IO.Rings.Bench` measures Evariops.IO.Rings against the .NET file APIs. It needs a folder on the drive to measure, and
room for its test files: 56 GiB for `quick`, about 100 GiB with `bench`. `--small` divides the `quick` files by 8
for a first look (the device's caches then weigh more in the results).

```powershell
# A first look: the cost family, on small files
dotnet run -c Release -f net10.0-windows --project bench/Evariops.IO.Rings.Bench -- quick --dir <bench dir> --small

# The integration scenarios: callers on the thread pool, pressure on the pool, overload (about 10 minutes)
dotnet run -c Release -f net10.0-windows --project bench/Evariops.IO.Rings.Bench -- quick --dir <bench dir> --filter i.

# Several families, fewer repetitions
dotnet run -c Release -f net10.0-windows --project bench/Evariops.IO.Rings.Bench -- quick --dir <bench dir> --filter commit.,gc. --reps 3 --seconds 1

# Every case id with its description
dotnet run -c Release -f net10.0-windows --project bench/Evariops.IO.Rings.Bench -- cases
```

On Linux, use `-f net10.0`. `--dir` can also come from the `EVARIOPS_IO_RINGS_BENCH_DIR` environment variable.

| Command | What it does |
|---|---|
| `quick` | Runs the cases whose id starts with one of the `--filter` prefixes (comma-separated), `--reps` times each, alternating, `--seconds` per run. Writes a JSON report (`--out`, default under `bench/results/`). Without a filter: the cost family. |
| `bench` | The campaign against every .NET file API (`FileStream`, `RandomAccess`, memory-mapped files), cached and uncached, on Windows. |
| `matrix` | Builds comparison tables from campaign and `quick` reports of several runtimes. |
| `compare a.json b.json` | The significant differences between two `quick` reports. |
| `ab dirA dirB` | Pools the reports of two A/B sides (used by the A/B scripts). |
| `diag` | Shows the NTFS cached/uncached trap on a fresh file. |

Raw reports stay out of the repository (`bench/results/` is ignored).

## Case families

| Family | What it measures |
|---|---|
| `f0.`, `s1.`, `s2.`, `s8.` | The cost family (default): CPU per operation of each way to call the ring. F0 writes to the null device, S1 reads random 4 KiB blocks at queue depth 128, S2 scans, S8 reads blocks that depend on each other. `.net` cases are the .NET baseline. |
| `i.` | Integration scenarios: callers on the thread pool from 1 to 100,000, CPU work after each read, a busy or starved thread pool, writers, sequential readers, overload with and without `QueueLimit`. Each scenario runs with .NET and with Evariops.IO.Rings's ways of being called. |
| `def.` | The default sweeps: every default value against the scenarios it could affect (depth, buffers, priority, early submission, share mode, scan read-ahead, writer parallelism, inline budget, direct calls, ring count, flush mode). |
| `commit.`, `append.` | Durable 4 KiB commits from 1 to 256 committers (.NET, write-through writes, write + flush), and logs appended with `WriteAsync`. |
| `starved.` | Consumers that resume through a starved thread pool: scans, streams, commits. |
| `gc.` | Readers under frequent and blocking garbage collections. |
| `files.` | Many small files opened, read whole and closed. |
| `adaptive.` | Adaptive rings on and off, and how many flows an active ring takes. |
| `linux.` | Thread priority, the worker-thread engine, cancellation, durable commits, writers that extend files ahead. |
| `rings.`, `iocp.`, `pages.`, `stream.` | Ring count at a fixed total depth; the I/O ring against overlapped I/O with a completion port; scatter reads; `Stream` adapters. |
| `cons.` | Consumers good, bad and mixed (docs/rings/spec-ring-code.md): 64 good consumers on 4 rings next to bad ones that hold their thread 50 ms after each read (compute, sleep, wait, synchronous reads, a synchronous wait for their own pool), from ordinary code and from code on a ring. The measure is what the good consumers get: reads per second and their longest read. |
| `cdm.` | The tests of CrystalDiskMark written with the library: SEQ1M Q8T1, RND4K Q32T1 and Q1T1, mix 70/30, and 16 flows at queue depth 32. |
| `m.` | The detailed tables of [performance.md](performance.md): the same workload with every standard .NET way to do it without tuning, a tuned .NET, and the three modes of the library. Random reads and writes (`m.rr.`, `m.rw.`, `q<depth>.f<flows>`), sequential reads and writes (`m.sr.`, `m.sw.`), a new file (`m.sc.`), durable commits (`m.cm.`), small files each read once (`m.sf.`), random reads of data already in the system cache (`m.warm.`, a file of 1 GiB read whole before each case: off target for the library, which bypasses the cache by default), and work after each read (`m.work.w<µs>.<shape>`, `m.work.b1.` for a blocking call of about 1 ms). The suffix names the way. |
| `chase.` | Chains of dependent reads (each read issued once the previous one is done), from 1, 16 and 256 chains: awaited in ordinary code (`.ring`), in ring code (`.run`), or issued by a function the ring calls at each completion (`.fn`, an internal prototype without API, measured and dropped: design.md). |
| `w.` | The shapes of the first application built on the library, rebuilt here: a group-commit journal with writes through in flight and the durable prefix acknowledged, each write issued outside or under the journal's lock (`w.journal.`, `w.journal.locked.`); single reads at random in many open files, with or without work after each, on a number of rings (`w.files.n<files>.c<callers>.w<µs>.r<rings>`); callers behind one I/O method next to a background flow that holds rings now and then (`w.port.`); a merge's inputs (`w.merge.`); caller memory as many small blocks or one arena (`w.mem.`). `EVARIOPS_IO_RINGS_BENCH_OVERRUNS=1` prints after each case the methods that overran. |

The suffixes of the `m.` cases:

| Suffix | Way |
|---|---|
| `fs`, `fs.async` | `FileStream`, synchronous (a thread per flow) or `useAsync: true` |
| `ra`, `ra.async.sync`, `ra.async` | `RandomAccess.Read/Write` on `File.OpenHandle(path)` (a thread per flow), `RandomAccess.*Async` on that synchronous handle, and on a handle opened `FileOptions.Asynchronous` |
| `mmf` | a memory-mapped file and its view accessor (a thread per flow) |
| `whole` | `File.ReadAllBytesAsync` |
| `tuned` | .NET tuned: an asynchronous handle without the system cache (`(FileOptions)0x20000000`, O_DIRECT on Linux), the access hint, aligned native memory, several operations in flight |
| `tuned.sync` | the same handle opened synchronous, one per flow, and a thread per flow: `RandomAccess.Read/Write` |
| `tuned.own` | `tuned` with a handle per flow instead of one shared by the flows |
| `tuned.min` | `tuned` with the thread pool's minimum raised to the number of flows for the case, then restored |
| `ring` | the library, `ResumeMode.Ring` (the default) |
| `threadpool` | the library, `ResumeMode.ThreadPool` |
| `run`, `run.offload` | the library, ring code (`pool.Run`); `.offload` hands the work after each read to the thread pool (`await Task.Run(...)`) |
| `ring.buffered` | the library, the default mode, the file opened through the system cache (`RingFile.Open(..., buffered: true)`) |

`idle --dir <dir> --seconds 60` measures what an idle pool costs: a default pool reads one block, then does nothing
for the given time; the command prints the process's CPU time and the rings' sleeps and kernel calls per second.

The older families keep their suffixes, so that past results still match: in `i.` cases, `.ring` is the default mode,
`.tp` is `ResumeMode.ThreadPool`, `.on` is ring code and `.resume` the internal measurement mode that resumes
everything inline; in `cdm.` and `cons.` cases, `.ring` is ring code.

`tools\diskspd.ps1` (DiskSpd, Windows) and `tools/linux/fio-shapes.sh` (fio, Linux) run the native tools on the shapes
of the `cdm.` and `m.` cases, with their CPU, and write reports that `tools\summarize.ps1` reads with the benchmark's.
fio runs in up to three variants (`VARIANTS="fio fio.reg fio.batch"`): plain, with registered files and buffers, and
with those plus submissions in batches of 32.

`tools\tables.ps1 <folders>` prints the tables of performance.md from the reports of the `m.` cases and of the native
tools, the best tuned way named; `-Losses` lists instead every cell where a mode of the library is behind the best
tuned .NET beyond the noise floor (10 % for throughput and CPU, 20 % for p50 and p99; CPU and latencies compared only
with ways that serve as many operations), the draft of "Where it does not win".

## Reading the output

Before the cases, `quick` measures the machine's idle load for two seconds and names the processes that use CPU:
a busy machine makes every number unreliable. Then each case prints its throughput and its CPU per operation, split
into the benchmark process and the machine's interrupt and DPC time (Windows: an exact cycle count). Integration
cases also print the pool's counters per operation: kernel calls, sleeps, wake-ups, direct calls, active rings. A
watchdog dumps the state of the rings if a case stalls.

## Comparing two builds

A change is kept when it measures better, so the tools compare two builds in alternation on the same cases: A then
B, then B then A, so that a drift of the machine does not land on one side only.

```powershell
tools\ab.ps1 -Dir <bench dir> -Base main -Filter i.load.c16,i.load.c256 -Passes 5
```

`-Base` and `-Head` are commits (built in temporary worktrees) or `WORKTREE` (the working tree, the default for
`-Head`). The report, in `reports\ab\<name>\ab.md`, gives each case's throughput and CPU per operation on both
sides, and a verdict: a difference counts when it exceeds twice the combined standard deviation. `tools/linux/ab.sh`
does the same on Linux.

`tools\options.ps1` (Windows) and `tools/linux/options.sh` (Linux) measure one build under several sets of internal
options, in passes that alternate them, one JSON report per run; `tools\summarize.ps1 <folder>` turns those reports
into a table of medians (throughput, CPU per operation, cores, p50 and p99). `tools/linux/beds.sh` recreates the two
Linux test beds after a restart of the VM.

On another machine, one command per system records the machine (processor, memory, volume and device, kernel or
build, locked-memory limit, BitLocker), builds, runs the targeted campaign of the references and the trials of an
overloaded host and a cold start (and on Linux a CPU quota of two processors, where systemd can set one), and keeps
each result folder with its commit under `reports\runs-kit\<name>`: `tools\kit.ps1 -Dir <bench dir>` or
`tools/linux/kit.sh /data/rings-bench`, run as the user the application will run as. Before each run the Linux kit
reads the data file for a second at queue depth 1 and keeps the result in `device.txt`: a drive with a write cache
reads data written in the last minutes faster than data at rest, and moves it in the background (a Samsung 9100 PRO:
34 µs against 56 µs per read, 421K against 260K reads/s from 16 flows), so a campaign that starts on new data files
can end on data at rest. The kit says when a run was measured more than 15 % away from the first. `AS_USER=name MEMLOCK=8192 tools/linux/options.sh` runs the cases as an
ordinary user with that locked-memory limit (KiB), what a service without privileges gets.

Two environment variables let one build measure variants of an internal option in alternation:
`EVARIOPS_IO_RINGS_BENCH_CONTINUATIONS=ThreadPool|Adaptive|Inline` sets where ordinary code resumes for every case that
does not name it (`Adaptive` measures the engine as it was before the code rings), and
`EVARIOPS_IO_RINGS_BENCH_OPTIONS="Name=value;Name=value"` sets internal options of `RingPoolOptions` (for instance
`AdaptiveRings=true;LazySlab=false`, or `RegisteredBuffers=false`).

The ceiling of the library on Linux, without the data file: `EVARIOPS_IO_RINGS_BENCH_RAW_DEVICE=/dev/floor:24` sends the
random reads to a block device of 24 GiB, unverified, and the `s1.rings.N` cases read it from N code rings at queue
depth 128 each, the shape of fio's jobs. The device is a `null_blk` that keeps no data (`memory_backed=0`,
`irqmode=1`): the memory-backed one of `ramdisk.sh` serializes its requests under one lock and caps any program, fio
included, at about 1.6M reads/s.

`EVARIOPS_IO_RINGS_BENCH_COLD=1` measures the first case as the process starts, without the unmeasured warm-up run.

## Endurance

`soak --dir D [--seconds 180] [--seed N]` runs flows in the three modes on four shared files for the given time: reads
into the caller's memory and leased, write-through writes, grouped reads, scans, ring code, cancellations, files opened
and closed, a pool created and disposed every few seconds, reads on a device that never answers. Every 4 KiB block
carries its offset and generation, and every read is checked (unless a writer was changing that block meanwhile). The
library's race windows are open, with a random yield at each. It fails, printing the seed to replay, on a wrong read,
an operation in flight for more than 10 s (the rings' state is printed), operations still out at rest, a slab not
freed, or a working set that grew by half. `EVARIOPS_IO_RINGS_SOAK_SKIP=cancel,opens,pools,hung,races` leaves flows out
to find a culprit (it found the cancellation of one ring's operation aborting another ring's, in ten seconds).

## Kernel traces on Windows

`tools\trace.ps1 -Case <case id> -Dir <bench dir>` records an ETW trace of one case from an elevated terminal: CPU
samples, DPC and interrupt times, disk I/O. The light default barely slows the run; `-Full` adds call stacks and
file events, at a third of the throughput. `tools/EtlSummary` then breaks the trace down per disk I/O: CPU by
context (benchmark threads, DPCs, interrupts, system threads) and by module, `--symbols ntoskrnl.exe,storport.sys`
down to functions, and `--split <module>` for the share of one driver in other processes.

## A Linux test bed in WSL

`tools/linux` sets up a Linux test machine in WSL 2, with a RAM-backed device that behaves like an NVMe drive. Its
numbers show the software path (the library, .NET, io_uring and the block layer), not a device.

| Script | Purpose |
|---|---|
| `provision.sh` | Installs the tools and the .NET SDK on a fresh Ubuntu. |
| `null-blk-module.sh` | Builds the `null_blk` module the WSL kernel lacks, from the running kernel's own source. |
| `ramdisk.sh` | Creates a `null_blk` device with a chosen size and completion latency, formats it XFS, mounts it on `/mnt/evariops-io`. |
| `sync-build.sh` | Copies the Windows working tree into the Linux file system and builds it there. |
| `fio-reference.sh` | fio with io_uring on the benchmark's files: what a native program gets. |
| `trace-counters.sh` | Kernel counters while a command runs: io_uring calls, waits, requests handed to kernel workers, wake-ups. |
| `profile.sh` | A `perf` profile of one benchmark case, with managed frames, summarized by module and symbol. |
| `ab.sh` | The A/B comparison, on Linux. |

The scripts default to `/mnt/evariops-io/bench` for the benchmark's files.

## Pitfalls

- **Run alone.** Another process using CPU skews everything. On Windows, stop WSL first: the VM shares the
  processors.
- **Compare like with like.** The first case of a process would pay the JIT's first compilations: every ring waits
  for them at once, counts an overrun and stops running continuations inline for a while (Linux, 256 callers with
  leases: 487K to 665K reads/s instead of 757K to 883K). `quick` runs its first case once, unmeasured, before the
  measured repetitions. Compare two builds with the same filter, in alternation.
- **Know the noise floor.** Two builds of the same code compared with `ab` differ by up to 4 % (file opens on
  Windows) or 3 to 5 % (256 callers on the Linux test bed): a smaller difference between two builds means nothing.
  On a shared machine, check `BusyProcesses` in each result file and drop the passes another workload disturbed.
- **Read p99 and throughput, not only p50.** In a closed loop on a saturated machine, a change that lowers the p50
  without raising the throughput only moves latency from some callers to others.
- **Do not share files between cached and uncached APIs.** On NTFS, uncached I/O on a file that has a cache section
  serializes. The benchmark keeps separate copies.
- **Write a RAM disk's free space once** before a write benchmark: `null_blk` allocates a page on the first write of
  each block.
