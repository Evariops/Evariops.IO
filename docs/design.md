# How Evariops.IO.Rings works

This page explains the design: what runs where, why each mechanism exists, and the measurements behind each
choice, including the ideas that were measured and dropped. Read [guide.md](guide.md) first if you want to use
the library rather than change it.

- [The problem](#the-problem)
- [The pieces](#the-pieces)
- [Where continuations run](#where-continuations-run)
- [No lock](#no-lock)
- [Single flows: direct calls](#single-flows-direct-calls)
- [Scans, writers and logs](#scans-writers-and-logs)
- [Windows](#windows) · [Linux](#linux)
- [Defaults](#defaults) · [Measured and dropped](#measured-and-dropped)
- [How the code is checked](#how-the-code-is-checked)

## The problem

An I/O ring lets a program queue many operations in memory it shares with the kernel and submit them with one
system call; completions come back through a second queue. The submission side is cheap. The expensive part, in
.NET, is what happens after a completion: it is handed to the thread pool, and the code that awaited it resumes on
a worker. That is a thread hop per operation, plus a queue, plus a wake-up.

Resuming the awaiter directly on the thread that reaps completions removes the hop. It also means that any slow or
blocking continuation now delays every other operation of that ring. Evariops.IO.Rings is built around that tension: run
continuations on the ring whenever that is cheap and safe, and never let user code take the ring hostage.

Most of the gain comes from that execution model, not from the I/O ring itself. A benchmark-only engine with the
same model on classic overlapped I/O and a private completion port gets within a few percent of the I/O ring on
Windows (1.075M against 1.063M random reads per second from 32 threads).

## The pieces

- **`RingPool`**: the executor. One dedicated thread per ring, one I/O ring per thread. By default one ring per
  logical processor, up to 32.
- **A ring's turn**: take the work posted by other threads, reap completions and resume their awaiters, submit
  everything built during the turn in one system call, then sleep if there is nothing left to do.
- **Operations** are pooled `IValueTaskSource` objects. A steady stream of awaits allocates nothing; tests check it.
- **The inbox**: other threads post work to a ring through a lock-free stack, one atomic operation per post, and
  wake the ring if it sleeps. A ring takes the whole stack at once.
- **Lease buffers**: each ring owns a slab of buffers (32 x 64 KiB by default). `ReadAsync(offset, length)` reads
  into one of them and hands it out as an `IoLease`. Pages are committed on first use, so an idle ring costs a
  sleeping thread and little memory.
- **`RingFile`** opens files itself, always for asynchronous I/O, and never binds them to the thread pool's
  completion port.
- **The public surface** holds what an application cannot do without: ten types. Options whose default was
  measured (resuming every caller on the rings, writer buffers and rings, scan chunk sizes, flush modes),
  diagnostics and group commit are internal: the tests and the benchmark reach them, applications get the measured
  defaults. Counters are published as .NET metrics (meter `Evariops.IO.Rings`) rather than through a type of the library.

## Where continuations run

Code that runs on a ring (started with `pool.Run`) always resumes on it: with 256 callers, about 10 % more reads
than the default mode, for code that never blocks. Everything else goes through **adaptive resumption**:

- A ring runs continuations inline for at most **100 µs per turn**. The rest of the turn's continuations go to the
  thread pool's high-priority queue. Short continuations cost no hop; CPU-heavy consumers keep the whole thread
  pool. (Budgets from 10 to 400 µs measured alike; 100 µs is the middle of the range.)
- A continuation that holds the ring for more than **400 µs** is an overrun: the ring stops inlining for **100 times**
  its duration. A blocking continuation can therefore take about 1 % of a ring's time, whatever it does.
- A ring counts every continuation it hands to the thread pool and every start. When what it handed over is not
  started for **1 ms**, the pool is stalled, and the ring keeps running continuations itself.
- Some awaiters always resume through the pool: the consumer of a scan or a stream, a group-commit record appended
  from thread-pool code. When the pool starts nothing for **100 ms**, library threads (`Evariops.IO continuations`, one per
  logical processor at most) take over what was bound for it, and leave once a probe shows the pool answers again.
  At 10 ms these threads started for nothing under ordinary full load: pool workers can wait 10 to 30 ms for a
  processor when the rings take them all.
- A garbage collection that stops a ring in the middle of a continuation is neither an overrun nor a pool stall.
  Charged as an overrun, it suspended inlining on every ring (256 readers: 650K instead of 921K reads/s).

Every handover to the thread pool goes through one place in the code, which is what lets the rings count handovers
and starts. A new kind of awaitable that queued to the pool directly would stop with a starved pool again.

Measured effect (Windows, 64 readers): next to a pool busy with CPU work, 673K reads/s against 46K for
`RandomAccess.ReadAsync`; next to a starved pool, 626K against 20K. A scan consumed by thread-pool code next to a
starved pool went from 32 MiB/s to 11.6 GB/s once the library threads existed.

## No lock

The library takes no lock anywhere: no thread ever waits for another one, only for the kernel. A ring's state
belongs to its thread; other threads reach it through lock-free structures:

| What | How |
|---|---|
| Work posted to a ring | A stack: one compare-and-swap per post, taken whole and reversed by the ring |
| Buffers returned from other threads | A bitmap |
| Pooled operations | A stack linked by index, its head tagged against ABA |
| Completing an awaitable | One atomic exchange publishes the result and claims the continuation |
| Blocks for a consumer off the ring | A single-producer ring buffer |
| Group-commit writers | Each reserves its place by compare-and-swap, then copies its record in parallel with the others; full batches wait in a lock-free queue |
| Shared flushes, pool regulation | One compare-and-swap word, per-ring snapshots |

Before this, callers could submit directly into a sleeping ring while holding its turn. That was a lock, and it
went: in the mode where every continuation goes to the thread pool, light load lost 12 to 17 %, but next to a busy
pool that mode went from 32K to 495K reads/s. The default mode did not move. Group commit at 256 committers gained 70 %.

A test reads the assembly's metadata and fails on any lock, monitor, blocking wait, concurrent collection, timer or
thread-blocking primitive. It cannot see protocol races, so each race found in the lock-free code is replayed by a
test that holds one thread inside the race window, and that test fails on the code before the fix. Two rules came
out of those races: decide a wake-up only after owning the flag that allows it, and never decide that something is
drained from counters read one after the other.

## Single flows: direct calls

A ring with nothing in flight that receives one operation, then the next once the first result was read (a commit
loop, a chain of dependent lookups), runs them as synchronous calls on its own file handle. The thread is woken by
the kernel inside the call, as a thread blocked in `WriteFile` would be, instead of going through the ring and a
wake-up. Durable 4 KiB commits from one writer went from 22.7K/s at a p50 of 43 µs to 25.0K/s at 33 µs, against
26.6K/s for the synchronous .NET API. A call longer than 1 ms sends the ring back to the I/O ring for a second, and
operations issued together always use the ring.

## Scans, writers and logs

- **Scans** keep their own memory, not the lease buffers, so a pool sized for small random reads still scans at full
  speed. The read-ahead follows the consumer: one 128 KiB request at first, then one more request in flight and
  requests twice as large each time the consumer waits (up to 4 x 4 MiB). A fast consumer reaches the device's
  ceiling at 56 µs of CPU per MiB; a slow one keeps 256 KiB in flight. A range of at most 1 MiB is read in one
  request: a small file read whole took five requests in sequence before (1 MiB files, 1 caller: 2.1K to 2.6K files
  per second). Scan windows are cached one per ring, 40 MiB in all.
- **`RingWriter`** writes behind in 1 MiB buffers spread over 2 rings. On Windows, BitLocker encrypts on the
  submitting thread, which makes a single ring the bottleneck of a fast device (1, 2 and 4 rings: 9.6, 11.0 and
  11.7 GB/s).
- **Group commit** (`RingLog`, internal for now): records appended concurrently share write-through writes, up to 16
  in flight, in batches of at most 64 KiB padded to the sector size. 256 committers: 1.36M commits/s at 10 µs of CPU
  each, against 545K for the best .NET code. It stays internal until its public shape (record framing, recovery,
  rotation) is settled with a real consumer.
- **Shared flushes** (Windows): a flush issued while another flush of the same file runs waits for the next one,
  which serves every flush that waited. NTFS serializes concurrent flushes: committers doing write + flush went
  from 7.0K to 9.7K commits/s with 16 of them, from 11.7K to 37K with 64. On Linux, XFS already merges concurrent fsyncs, and sharing halved the throughput, so
  it is off there.

## Windows

- **I/O ring version**: Evariops.IO.Rings needs version 4 (Windows 11 24H2, Windows Server 2025), so that reads, writes,
  flushes and scatter/gather are always available. Every earlier Windows 11 release is out of servicing.
- **Handles**: a handle opened without `FILE_FLAG_OVERLAPPED` serializes the ring (13K reads/s at any depth,
  against 117K). `RingFile` always opens overlapped handles with `CreateFileW`.
- **One file object per ring**: writes through one file object serialize in the kernel (8 rings: 235K against
  338K writes/s). Each ring reopens the file for itself when the share mode allows it, which is why files opened
  for writing default to `FileShare.ReadWrite`. A file opened for reading does it only after 256 operations: a
  small file read once costs one open.
- **Completion event**: the ring's completion event is manual-reset and stays signaled while the ring works, so
  completions skip the kernel's event lock; the ring resets it before sleeping and looks at the queue once more.
  A busy ring spends 9 % less CPU per read.
- **The kernel is the floor**: a 4 KiB read costs about 5 µs of CPU in the issuing thread and about 10 µs more in
  interrupts and system work (storage stack, file system filters, encryption). Throughput scales with rings, not
  with queue depth: one ring tops out around 140K reads/s.
- **NTFS trap**: once a file has been read through the cache, unbuffered I/O on it must stay coherent with the cache
  section and serializes (390K to 8K reads/s); the cache section can outlive the handles that created it.
- **BypassIO**, which lets reads skip the file-system stack, is refused on a BitLocker volume (the benchmark reports
  the driver that blocks it).

## Linux

- **Raw system calls**: io_uring is driven directly, with the rings mapped into the process: no liburing, no
  native dependency. The rings are the only place of the library that dereferences pointers on the I/O path.
- **Setup**: `SINGLE_ISSUER | DEFER_TASKRUN`, plus `NO_SQARRAY` when the kernel has it. Completions are posted only
  when the ring thread asks for them, in batches, on its own processor. The cooperative and interrupt-driven modes
  measured the same in a VM.
- **Only ring threads submit.** io_uring runs a request's completion work on the thread that submitted it and
  cancels a thread's requests when that thread exits, so callers on the thread pool always go through the inbox.
- **Waking a ring**: other threads write to an eventfd watched by a multishot poll that stays in the ring. The ring
  submits what it built in the same system call as it sleeps, and its descriptor is registered with its thread.
  Waits end after a second at most, so a lost wake-up costs a second, not a hung ring (Linux 7.2 and 7.3 lost
  wake-ups with `DEFER_TASKRUN` before their fixes).
- **Adaptive rings**: outside callers are routed to as many rings as the load needs (8 operations per active ring,
  more when the rings are saturated or the threads preempted, adjusted every 20 ms), so that each active ring has
  something to batch. A ring with several operations in flight on a fast device polls about as long as its next
  completion usually takes, while rings and processors are to spare. 16 callers: the same throughput as with every
  ring, at a fifth of the CPU. On Windows light load is already served by direct calls, and this brought nothing,
  so it is on for Linux only.
- **One descriptor per file**, shared by the rings: a descriptor per ring measured no faster.
- **Priority**: .NET does not apply `Thread.Priority` on Linux, so ring threads set their own nice value (-5 for
  above normal; silently refused without `CAP_SYS_NICE`).
- **Writes that extend a file** cannot be issued without blocking: the kernel hands them to a worker thread.
  `RingWriter` extends a growing file ahead of its writes and sets the exact length at the end (new 512 MiB files:
  10.6 to 11.1 GB/s against 6.7). `TrySetValidLength` writes zeroed extents so that later write-through writes are
  single FUA writes.
- **Errors** keep their Windows HRESULTs where the library gives them a meaning (end of file, cancellation); other
  `errno` values arrive as `0xA000xxxx` with the Linux message.
- **Without io_uring** (a sysctl, a seccomp profile, an old kernel, a low `RLIMIT_MEMLOCK`, or
  `EVARIOPS_IO_RINGS_DISABLEIOURING=1`) the same rings run their operations as blocking calls on shared worker threads. Everything
  works, at the speed of .NET's own file I/O.

## Defaults

Each default was swept against the scenarios it could affect, one at a time, with everything else at its default.
The `def.*` benchmark cases redo the sweeps.

| Default | Value | Why |
|---|---|---|
| Rings | One per logical processor, up to 32 | Thread-pool callers: 1.10M reads/s with 32 rings against 881K with 16, at the same CPU per read. |
| Depth | 64 | Nothing gained beyond 32 on a fast NVMe (a ring is bound by its thread); deeper queues lengthen the tail under overload (4096 callers, p99: 29 ms at 32, 123 ms at 256). |
| Buffers | 32 per ring | 16 to 128 measured the same; at 8, callers wait for buffers. |
| Early submission | Half the depth | 32 and 128 measured the same; 4 costs 4 %. |
| Ring thread priority | Above normal | Next to a busy thread pool, 716K against 601K reads/s; p99 with CPU-heavy consumers halved; no difference on an idle machine. |
| Routing of outside callers | Round robin | Binding a caller's thread to a ring loads rings unequally (157K against 53K completions on two rings): round robin had 1.7 to 3.7 times the throughput. |
| Share mode of a written file | `ReadWrite` | Lets each ring have its own file object: 484K against 237K writes/s from 256 writers. |
| Scan read-ahead | Adaptive, 128 KiB to 4 x 4 MiB | Fast consumers get large requests, slow ones keep memory low. |
| `RingWriter` rings | 2 | See above: one ring is the bottleneck on Windows. |
| `FlushAsync` | FlushFileBuffers on Windows, fdatasync on Linux | Write + flush commits on XFS: fdatasync made 4 to 8 % more than fsync, for 8 to 10 % less CPU and half the p99. On NTFS the minimal-metadata flush made 7 % more with 64 committers and the same with 1 or 16, and FlushFileBuffers works on every file system. A data-only flush (`FILE_FLUSH_DATA`) does not empty the drive's cache: ten times the commits, and not durable. |
| `QueueLimit` | None | The right bound is the latency the application accepts. |
| Group commit (internal) | 16 writes in flight, batches of 64 KiB | 4 or 64 writes in flight measured worse. |

## Measured and dropped

| Idea | Result |
|---|---|
| Registering lease buffers with the kernel | No measurable gain, and every page pinned up front. |
| `IORING_CREATE_SKIP_BUILDER_PARAM_CHECKS`, `FILE_SKIP_SET_EVENT_ON_HANDLE` | No measurable gain. |
| Sleeping in the ring until a batch of completions is ready | No gain on Windows; on Linux (`min_wait`) no gain either. |
| Pinning each ring thread to a core | 4.5 % slower with 16 rings. |
| Routing callers per thread or per processor | Half the throughput of round robin. |
| A descriptor per ring on Linux | No faster than one shared descriptor. |
| Waking a Linux ring with a `MSG_RING` completion instead of an eventfd | Measured equal. |
| Callers submitting into a sleeping ring | Faster at light load, but it is a lock: removed. |
| Adaptive rings and spin on Windows | Nothing gained: direct calls already serve light load. |
| Spinning before sleeping, whatever the ring has in flight | Dependent reads went from p50/p99 63/97 µs to 54/73 µs, at three times the CPU per read of the default (which runs them as direct calls). Removed, with its benchmark cases. |
| Switches for each Linux mechanism (submitting in the call that sleeps, the one-second wait, the multishot wake-up, the registered ring descriptor) | Each one measured against its absence, then fixed: the switches made sixteen configurations of which one runs. Removed. |
| Submitting in the middle of a batch of completions | Lower p50, higher p99: it only redistributes latency between callers. |

## How the code is checked

- **Allocation**: tests run a steady stream of reads, scans and appends and fail if they allocate.
- **No lock**: the metadata test above, plus stress tests of each lock-free structure.
- **Races**: race-window hooks let a test hold one thread inside a protocol window and replay a race found earlier.
- **Both engines**: the suite runs on Windows and Linux, and on Linux once more with `EVARIOPS_IO_RINGS_DISABLEIOURING=1`.
- **Unsafe code** is confined to the interop layer, the mapped io_uring rings and one small helper type that turns
  addresses into spans; addresses travel as `nint` elsewhere.
- **Performance changes** are measured with an A/B of two builds run in alternation on the same cases
  (`tools/ab.ps1`, `tools/linux/ab.sh`): a difference counts only beyond twice the combined standard deviation, and
  p99 is read along with p50, since a lower median without more throughput usually means latency moved elsewhere.
