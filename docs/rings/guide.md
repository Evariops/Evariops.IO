# Using Evariops.IO.Rings in an application

This guide covers what you need to write correct, fast code with Evariops.IO.Rings: opening files, reading, writing, where
your code runs after an `await`, how the library behaves under load, and what to watch in production. The numbers
quoted come from the benchmark's integration scenarios on Linux (.NET 10, every option at its default);
[performance.md](performance.md) says what to expect, and [performance-details.md](performance-details.md) has every table. The library runs on Windows too; its figures there are not
published.

- [Files and pools](#files-and-pools)
- [Reading](#reading) · [Writing](#writing)
- [Where your code runs](#where-your-code-runs)
- [Under pressure](#under-pressure)
- [Synchronous callers](#synchronous-callers)
- [In a container](#in-a-container)
- [Options](#options) · [Monitoring](#monitoring)
- [Checklist](#checklist)

## Files and pools

A `RingPool` is a set of rings, each with its own thread. `RingPool.Shared` is created on first use with the
default options, and most applications need nothing else. Create your own pool to isolate a workload or to change
an option, and dispose it with `await pool.DisposeAsync()`.

```csharp
using RingFile log = RingFile.Open("events.log", FileMode.OpenOrCreate, FileAccess.ReadWrite);     // RingPool.Shared
await using var pool = new RingPool(new RingPoolOptions { Rings = 8 });
using RingFile index = RingFile.Open("index.bin", pool: pool);
```

`RingFile.Open` opens files **unbuffered** by default: the OS file cache is bypassed, which is what makes the I/O
cheap and predictable. Offsets, lengths and memory must then be multiples of `file.Alignment` (the sector size,
usually 4 KiB). Leases and `RingMemory` are aligned for you. Pass `buffered: true` to use the file cache,
for files that are small or read again and again. On Linux, an unbuffered file you own is opened with `O_NOATIME`, as
fio opens its files: reads through it do not update its access time (and do not check whether to, about 5 % of a
fast read).

Do not mix buffered and unbuffered access to the same file. On Windows, once a file has been read through the
cache, unbuffered reads of it can become dozens of times slower, and the slowdown can outlast the cached handles.

A file opened for writing is shared `ReadWrite` by default. That lets each ring write through its own file
object once the file is used a lot: writes through a single one serialize in the kernel. Pass `FileShare.Read` only if other processes must be kept out.

### Disposal and cancellation

- A file belongs to the pool it was opened on. `RingPool.Shared` can be disposed like any pool: the next use of it makes
  another one, but the files opened before throw `ObjectDisposedException`. Open them again.
- `await pool.DisposeAsync()` lets the operations in flight end, for a second at most. After that, those still in
  the kernel are cancelled and those still waiting in a ring fail, both with `ObjectDisposedException`: a device
  that does not answer cannot hold the disposal. An operation issued on a disposed pool or file throws
  `ObjectDisposedException`. Another call to `DisposeAsync` ends with the first.
- `file.Dispose()` closes the file's handles once its operations have ended. Operations issued after it throw.
  Do not leave it to the garbage collector: it closes the handles of a forgotten file, but on Linux the rings that read or
  wrote it a lot still hold it, and once deleted it keeps its disk space until its pool is disposed.
- A cancelled token ends an operation still waiting in its ring at once, and cancels one in the kernel if its
  transfer has not started; one that has started completes with its result. The same holds on every platform and
  engine.
- Dispose each `IoLease` once. A second `Dispose`, of the lease or of a copy, throws `InvalidOperationException` and
  leaves the buffer to whoever has it now. A lease still out when its pool is disposed stays readable until it is disposed.

### Memory that the library lends

A lease and a block of a scan go from one reader to the next, and those may serve two clients. No byte of one gets to the other, whatever the code does:

- **Used too late, it throws.** The `Span` and the `Memory` of a lease that was disposed, and those of an `IoBlock` once the enumeration moved on, throw
  `ObjectDisposedException`. So does a `Memory` that was kept meanwhile.
- **An operation holds what it was given.** A write that nobody awaited goes on with its bytes though the lease was disposed: the buffer is lent to nobody else
  before that write ends. This holds for whatever pins the memory, as the operations of the library do.
- **A socket of .NET does not pin it**: it reads the memory again once its peer has room. Given back meanwhile, that read throws, on a thread of .NET's, and the
  process ends. Await what you give a lease to, before you dispose it.

`Memory` costs an object for each call, and `Span` nothing.

### What `Open` throws

What .NET's own `File.OpenHandle` does, for the same reasons and on every system: `FileNotFoundException`, `DirectoryNotFoundException`, `UnauthorizedAccessException` (a folder's path too),
`PathTooLongException`, and `IOException` for the rest. On Linux, a file system that has no unbuffered transfers is one of these: the message says to open the file with `buffered: true`.

## Reading

| You need | Call | Notes |
|---|---|---|
| One block, then decide what to read next | `using IoLease page = await file.ReadAsync(offset, length)` | The bytes land in a buffer owned by the ring: no copy, no allocation. Dispose the lease once the bytes are consumed. |
| A block in your own memory (a cache, a page frame) | `await file.ReadAsync(offset, memory)` | Use `RingMemory.Allocate` for aligned memory. On Linux a ring registers each `RingMemory` it reads into with the kernel, once the block is used again (up to 1,024 blocks per ring; a block used once is not registered): its pages are no longer pinned for every read (+24 % on a fast device). Allocate few large blocks and reuse them, rather than one per read. |
| Many independent blocks | `await foreach (IoBlock b in file.ReadManyAsync(offsets, length))` | Blocks arrive as they complete, not in order: `b.Index` says which offset. |
| A whole file or a large range, in order | `await foreach (IoBlock chunk in file.ScanAsync())` | The read-ahead follows the consumer (below). |
| A contiguous range into separate pages | `await file.ReadScatterAsync(offset, pages)` | One request for contiguous 4 KiB pages held in separate buffers: 16 pages cost about 6 times less CPU per page than 16 reads. |
| A `Stream` for an API that takes one | `file.CreateReadStream()` | `CopyToAsync` hands the chunks over without copying. Close it with `await using`. With `leaveOpen: false` the stream closes the file: for a stream handed to code that disposes it (an HTTP response). |

- **The end of the file is 0 bytes**, as with every read API of .NET: a read that crosses the end is short, one that
  starts at or past it returns 0 (an empty lease, which holds no buffer; a block of length 0 in `ReadManyAsync`). A
  loop that reads until 0 ends. On an unbuffered file keep the offsets aligned: advance by the length asked for, and
  stop at the first short or empty read. A read is short there and nowhere else: when the system gives a part of what
  was asked for (2 GiB or more, a page that the disk cannot read), the rest is read too, or the read fails.
- **Leases are borrowed memory.** A ring has `Buffers` of them (32 by default). Holding leases across long work or
  other awaits makes the next reads of that ring wait for a buffer.
- **An `IoBlock` is valid until the next iteration**, and throws after it. Copy what must outlive it.
- **A scan, a stream and a writer serve one caller at a time.** A second call while one waits throws an `InvalidOperationException`, and the
  first goes on. A file takes as many calls at once as you like.
- **Fewer, larger operations are cheaper.** The kernel path of an operation costs about the same CPU whatever its
  size, so read 64 KiB once rather than 4 KiB sixteen times when you need the range anyway.
- **Scans adapt to their consumer.** A scan starts with one 128 KiB request in flight. Each time the consumer has
  to wait for the device, it gets one more request in flight (up to 4) and requests twice as large (up to 4 MiB).
  A consumer that keeps up is served in large requests; a slow one (a download over a slow link) keeps about
  256 KiB in flight, so hundreds of them cost megabytes, not gigabytes. A range of at most 1 MiB is read in one
  request.
- **Many small files** need nothing special: a file costs one open, whatever its access, and each ring opens its
  own handle only for a file it uses a lot (256 operations within 10 ms). Keep a `RingFile` open if you use the file again: the open and
  the close are most of the cost of a small file.

## Writing

| You need | Call | Notes |
|---|---|---|
| A record that must be durable | `await file.WriteAsync(offset, record, writeThrough: true)` | One request, durable when it completes. A single committer gets the latency of a synchronous write; 256 committers, 544K commits/s, level with the best .NET code for three quarters of its CPU. |
| Writes, then a flush | `WriteAsync`, then `FlushAsync()` | The flush persists the data and the metadata needed to read it back (FlushFileBuffers; fdatasync on Linux). On Windows, flushes of a file issued while another one runs share the next one (64 committers: 37K commits/s instead of 11.7K). |
| A large sequential output | `file.CreateWriter()` (`GetSpan`, `Advance`, `FlushAsync`, `CompleteAsync`) or `file.CreateWriteStream()` | Write-behind in 1 MiB buffers, spread over 2 rings. |
| Dirty pages of a buffer pool | `await file.WriteGatherAsync(offset, pages)` | One request for contiguous pages held in separate buffers. |

- For commits, prefer `writeThrough: true` to a write followed by a flush. A flush asks the drive to empty its
  volatile cache: write-through writes make many times more commits per second than writes followed by a flush.
- **A write is whole or fails.** When the system writes a part of it, the library writes the rest; if it cannot (a full
  disk), `WriteAsync` throws with the reason, and the part already written stays in the file.
- `RingWriter.CompleteAsync(flushToDisk: true)` makes the output durable; without it, the data reaches the device
  but not necessarily its stable storage. A writer that failed to write stays failed: each later call throws the same
  error. `GetSpan(sizeHint)` gives at least `sizeHint` bytes or throws.
- **A flush that fails is final.** Writes that had completed may be lost, and the system says so only once: tried again, the flush
  succeeds and the data is not there. Every later flush and write-through write of that `RingFile` fails with the same error. Open the
  file again, and write again what you wrote since the last flush that succeeded. A write-through write of a file opened with
  `buffered: true` that fails for want of space or for an error of the device counts as such a flush.
- One case is left: of two flushes, or a flush and a write-through write, that run at the same time, the system tells only one of the
  loss. The other may succeed. Do not take a commit for durable before those issued before it are.

### Durable writes on Linux

- Prepare a log once with `file.TrySetValidLength(size)`: the range becomes written, zeroed extents. A write-through
  write below that length is then a single FUA write, with no flush and no kernel worker thread: 1.5 to 1.8 times
  the commits of a write followed by `FlushAsync`, and 2.7 times those into preallocated (unwritten) extents. Nothing else may make
  the file longer during the call: what another write appends meanwhile is written over with zeros.
- `RingWriter` extends a growing file ahead of its writes and sets the exact length in `CompleteAsync`: a write
  that extends a file cannot be issued without blocking. After a crash before `CompleteAsync`, the file may end
  with zeros. Complete the writer before you close its file: closed first, the file keeps those zeros, and
  `CompleteAsync` throws `ObjectDisposedException`.
- On Windows, `TrySetValidLength` needs an elevated process (`SeManageVolumePrivilege`), and the range then shows
  whatever the disk held before until it is written. It returns false when the privilege is not available.

### Durable writes on macOS (compatibility mode)

`fsync` leaves the data in the drive's volatile cache on macOS. `FlushAsync` and write-through writes therefore issue
`F_FULLFSYNC`, which empties that cache, as .NET's `RandomAccess.FlushToDisk` does. There is no write that is durable by
itself: a write-through write is a write and that flush, and costs as much. `TrySetValidLength` writes zeros, as on Linux.

## A storage engine on the library

What the first application built on the library (an object store's metadata layer) taught, each point measured in the
library's bench (the `w.` cases, `docs/rings/benchmarks.md`).

- **Many files kept open (Windows).** Each ring opens its own handle of a file only when the file is used a lot
  (256 operations within 10 ms: a file read or written by hundreds of flows); a file used less shares its own handle
  between the rings. `evariops.io.rings.files.handles` counts them. With that many files the default rings can
  still leave a long tail: fewer rings (`Rings`) help.
- **Fewer rings when your code computes.** The default is a ring per logical processor, measured with nothing but
  I/O beside the rings. When the application's own work after each I/O is a few µs or more, half as many rings (or
  fewer) serve as much or more, with a shorter tail: measure with your load. Under a CPU quota (a container), leave
  `Rings` to its default, which follows the quota: more rings than the quota stops them for tens of milliseconds.
- **Scratch memory.** Read into your own memory (`ReadAsync(offset, memory)`), from a pool of yours. Make the pool one
  `RingMemory` and hand out slices of it: on Linux a ring registers at most 1,024 blocks, and each block it uses more than once costs
  a system call to register and another when it is freed. If you never lease ring buffers, set `Buffers = 0`: no slab of
  2 MiB per ring (on Linux a ring pins its slab only when it lends its first buffer: without leases, none is pinned). Leases suit a few short-lived reads: their bound is per ring, and a read beyond it waits.
- **One read in flight per piece of memory.** Two reads into the same memory at once (two readers filling one slot
  of a cache) may leave bytes of neither on a virtual machine whose disk copies data through bounce buffers: seen on
  WSL's virtual disk with io_uring, four reads of one block into one buffer, a tenth of the blocks wrong. On a disk of
  its own (the RAM disk of the measurements) the same reads were right. Give each read its own memory, or let one
  reader fill a slot while the others wait for it.
- **A large arena on Linux** (a block cache) is registered by every ring that reads into it, and counted once per ring
  against the locked-memory limit: 1 GiB on 16 rings is 16 GiB. Without `CAP_IPC_LOCK` only the first rings get it;
  the others pin its pages for each read. `evariops.io.rings.memory.registrations_refused` and the event
  `MemoryRegistrationRefused` say so.
- **Writes through** (`writeThrough: true`) make their data durable in one request. What a file's growth needs (its
  length, new extents) is not: write into a range made ready beforehand (`TrySetValidLength`), or make the length
  durable once the file is complete (`FlushAsync` on Linux; on NTFS the directory's own log orders lengths and renames).
- **Written extents on Windows.** `TrySetValidLength` needs `SeManageVolumePrivilege` and returns false without it;
  no other call gives written extents. Write the range once with zeros, then keep the files and write over them.
- **Locks and the default mode.** A continuation resumed on a ring that waits for a lock (one your thread-pool code
  also takes) holds that ring meanwhile: on Linux a journal written this way ran at a third of .NET's rate. Keep the
  code after an await short and lock-free, or hand it over (`Task.Run`).
- **One I/O method for everything.** After code holds a ring for 25 ms or more, the library hands the continuations of
  the async method that awaited its operation to the thread pool, everywhere, for a hundred times the hold. If your
  background work (a merge, a checkpoint) and your requests await the library through one method of yours, the
  requests pay for the background: give the background its own method, or move its computing off the ring.
- **Issuing under a lock.** An asynchronous call of the library returns before its I/O is over, in both modes, as
  .NET's own: starting an operation while you hold a lock is fine. (Until 10 December, `ResumeMode.ThreadPool` made a
  single operation on an idle ring synchronously on your thread, and a journal that issued its writes under its lock
  collapsed to a few percent of its rate.)

## Where your code runs

Your code meets the library in one of three modes. Two are for *ordinary code* (code that runs on the thread pool, in
ASP.NET, in a library) and are chosen per pool by `RingPoolOptions.Resume`; the third, *ring code*, is chosen per
block of code with `pool.Run` ([spec-ring-code.md](spec-ring-code.md)):

| | Resume on the ring (the default) | Resume on the thread pool | Ring code |
|---|---|---|---|
| How | nothing to do | `new RingPoolOptions { Resume = ResumeMode.ThreadPool }` | `await pool.Run(async () => ...)` |
| After an `await`, the code runs | on the ring that completed the operation, while it is short; on the thread pool when it is long, blocks, or was captured by a context | on the thread pool, always | on its own ring, always |
| Cost of a completion | no thread hop for short code | a thread hop | no thread hop |
| What the code may do after an `await` | anything; code that blocks or computes for long holds that ring once, then is moved to the thread pool | anything | never block nor compute for long |
| When it blocks | that ring's other callers wait once; then its async method goes to the thread pool, on every ring; reported with its name | nobody waits | it holds its ring for as long as it blocks; reported with its name, never moved |
| A synchronous wait for an operation of the same pool | can deadlock that ring: detected, routed around, reported; the flows already on it stay blocked | harmless | deadlocks its ring: never write it (`EVA1003` catches what it sees) |
| Reported by | `OrdinaryCodeHeld`, `ordinary_code.*` | `ordinary_code.handed_over`, `thread_pool.stalls` | `RingCodeHeld`, `ring_code.*` |
| For | all code, by default | code after its awaits that the application does not control, or a latency that must not depend on the neighbours | hot paths that only await I/O |
| By the shape of the load | many light flows | any load, at a thread hop per completion | a flow that keeps many operations in flight, a device that answers at once, a very large number of flows on Windows; not medium concurrency on Linux (23 µs of CPU per read against 4.8 at 16 flows) |

`RingPool.Shared` resumes ordinary code on the ring. To choose the thread pool, create a pool with that option and
pass it to `RingFile.Open(..., pool: pool)`. `pool.Run` exists in both kinds of pool, and its code behaves the same in
both: an application can resume its ordinary code on the thread pool and still run its hot paths as ring code.

### Ordinary code, resumed on the ring (the default)

*Service rings* carry the operations of ordinary code. When an operation completes, its ring resumes the code that
awaited it right there, on its own thread, within a budget:

- **A turn of the ring runs such continuations for 100 µs at most.** Beyond that, the rest of the turn goes to the
  thread pool's high-priority queue, where .NET runs the continuations of its own I/O. Your code's next operation,
  issued from the ring's thread, goes straight into that ring: a flow of short continuations never crosses threads.
- **A continuation that holds the ring for more than 400 µs** (it blocks, or computes) makes that ring hand everything
  over for a hundred times as long: about 1 % of the ring's time, whatever the code does.
- **One that holds it for more than 25 ms** has its async method handed to the thread pool by every ring of the pool
  for a hundred times as long; the other code keeps resuming inline. Without that, the same blocking method came back
  to the next ring and held it, several times a second with the default number of rings. The method is the one that
  awaited the library's operation: if all your I/O goes through one method of yours, all of it is handed over (see
  [A storage engine on the library](#a-storage-engine-on-the-library)).
- **Under heavy load the default behaves like `ResumeMode.ThreadPool`.** With many callers per ring, each turn spends
  its budget early and hands most of the rest over. Resuming inline pays at low and medium load; under heavy load it costs little and gains little.
- **On a busy ring** (more than 16 operations in flight), a continuation that merely exceeds the budget (150 to
  400 µs of work) makes its ring hand over for a hundred times its excess: the others waited behind it.
- **The `Post` of a `SynchronizationContext` or `TaskScheduler`** your code captured is made from the thread pool: a
  ring never runs an application's context.
- **A single operation on an idle ring** is made by the ring as a synchronous call: a flow that reads one block at a
  time (a lookup, a chain of dependent reads) gets the latency of the device.
- **Ring threads run above normal priority** (nice −5 on Linux when the process may lower it): they sleep most of the
  time and must run promptly when the application saturates the processors. A short continuation resumed on a ring
  runs at that priority too. On Linux they also ask the scheduler for slices of 200 µs, which needs no
  privilege: woken by a completion, a ring preempts a busy thread (64 callers next to a busy thread pool, as an
  ordinary user: 754K → 1.03M reads/s).
- **Ordinary code is the thread pool's guest**: what it changes on the thread (its name, priority, background state,
  culture, `AsyncLocal` values) is put back before the next caller's code runs there.
- When the thread pool stops starting what a ring hands to it (blocking code elsewhere starves it), threads of the
  library named `Evariops.IO continuations` run your continuations until it recovers.

What it means for your code: write it as for the thread pool, and keep blocking calls and heavy work away from the
code right after an await, or move them with `Task.Run`. What you get: on Linux, a device that answers at once
reads 6.5M to 7.8M blocks per second from 16 callers this way (3.8M to 4.7M when every continuation goes to the
thread pool), and more than 10M from 256. Next to 4 callers out of 68 that block 50 ms after each read, the 64
others read 820K to 870K blocks per second and see 6 to 9 reads a second wait more than 10 ms (thread pool for
everyone: 650K to 690K, none).

The limits, which the library reports rather than hides (events below):

- **Code that blocks holds its ring once** before it is moved: the other callers of that ring wait that long, once
  per backoff (every 5 s for a 50 ms block).
- **Code that waits synchronously for an operation of the same pool** (`.Wait()` or `.Result` on a task that awaits
  one, which the analyzer cannot always see) can wait for its own ring, which then never completes it: a deadlock of
  that ring. The library detects the held ring within 25 ms (a second or two when no other ring is working), stops
  sending new operations there, and says why (event `OrdinaryCodeHeld`, with a hint when the code issued operations
  on the ring it holds). The flows already on that ring stay blocked, and `DisposeAsync` waits for it.
- **On few rings crowded with flows**, continuations that compute after each read take turns on the ring's thread:
  64 flows on 4 rings computing 20 to 100 µs read 0.74 to 0.84 times what a tuned .NET reads. With the default number of
  rings this does not show. If you limit `Rings` and compute after your awaits, choose `ResumeMode.ThreadPool` or move
  that work with `Task.Run`.
- **Several deep flows** (each keeping many operations in flight) gather on Windows on the rings where they resumed,
  and share their processors: start such flows with `pool.Run` there. On Linux a ring that several flows crowd
  sends some of them to rings that have room: on a bare-metal NVMe drive, 16 flows at queue depth 32 read 2.30M blocks per
  second as ordinary code and 2.31M as ring code.
- **On Linux, a few flows that compute for several hundred µs after each read** (16 flows, 500 µs) read 7 to 10 %
  less than .NET, for 7 % more CPU per read: such a continuation overruns its ring's budget and goes to the thread
  pool, and the flow's next read comes back through a ring (two thread wake-ups per read), whereas .NET on Linux reads
  synchronously on the pool thread. Start such flows with `pool.Run` (equal to .NET) or choose
  `ResumeMode.ThreadPool`. Windows is not concerned: .NET pays a thread hop per read there too.
- **Runtime async** (.NET 11, opt-in: `<Features>runtime-async=on</Features>`). The library recognizes the async
  method that held a ring by the box the compiler makes for it; under runtime async there is no such box, and the
  runtime does not describe its continuations. What changes: a method that blocks is no longer handed over by every
  ring, its ring backs off instead, and every ring it reaches hands everyone's continuations to the thread pool for 100
  times the hold, its good neighbours' included; and the events and reports cannot name the method. A method that
  returns a `RingTask` or a `RingFlow` keeps the library's builder ([Ring code](#ring-code)). Keep compiler async for
  code that runs on the rings until a runtime names its continuations.

The requests of ASP.NET Core served by [Evariops.IO.Rings.Kestrel](kestrel.md#where-a-request-runs) are not in this case: the
ring goes on serving from inside their synchronous waits, for an operation of the same pool too, or for code that they start with
`pool.Run`. [One case is left](kestrel.md#where-a-request-runs): code that others had started before.

### Ordinary code, resumed on the thread pool

When the code after your awaits is not yours to control, `Resume = ResumeMode.ThreadPool` resumes it on the thread
pool every time, as .NET's own file I/O does: no caller can delay another and no ring can be deadlocked, for a thread
hop per completion ([Options](#options)). Every operation goes through the I/O ring in this mode, and an asynchronous
call never blocks its caller for the I/O. Until 10 December a flow that read one block at a time made a synchronous call
on its own thread when the ring was idle: cheaper for one flow, but a caller that held a lock held it for the whole
I/O, and with hundreds of callers these calls could block the thread pool's workers. At one flow, this mode now does
less than a tuned .NET's synchronous calls ([performance.md](performance.md), Where it does not win). One consequence to know: a flow that keeps several
operations in flight issues them from thread-pool threads, so they spread over the rings and over that many
processors; on Linux each completion then wakes a ring for the next operation, and such a flow reads less than a tuned .NET
(136K against 193K).

### Ring code

`pool.Run(async () => ...)` starts the delegate on a *code ring*: a ring that hosts code started this way and carries
only its operations. Every await of that code resumes on the same ring's thread, its operations go straight into the
ring, and nothing is handed to the thread pool. The continuations of one code ring never run in parallel with each
other, and the code keeps its thread across awaits. Code rings are created when `pool.Run` first needs them, up to as
many as the pool has service rings: a pool that never runs code has none.

The duty: that code must not block, nor compute for long between two awaits. When it does, it holds its ring: the
other code of that ring and its operations wait for it, for as long as it lasts. Ordinary callers and other code rings
are not concerned. The library does not move or interrupt the code, but it says so:

- a piece of ring code that holds its ring for more than 400 µs is counted (`evariops.io.rings.ring_code.holds`,
  `evariops.io.rings.ring_code.held_time`);
- one that holds it for more than 25 ms is reported once, with the async method or delegate it belongs to, as the event
  `RingCodeHeld` of the event source `Evariops-IO-Rings` (`dotnet-trace`, `dotnet-monitor`, an `EventListener`):
  while it lasts, by the other rings, or when it ends;
- `pool.Run` places new code on a code ring that is not held, nor blocked by a request, at that moment;
- a synchronous call that changes a file (`File.Delete`, `File.WriteAllText`, `RingFile.Open` to create one, `SetLength`) is worse
  than slow there: a file system that is frozen for a snapshot holds it until the thaw, and on Linux 6.18 the freeze waits for
  the writes of that ring, which can no longer see to them. Neither ends. What the library does of itself goes through the ring;
- the analyzer reports blocking calls written in a lambda or local function given to `pool.Run` (`EVA1003`, below).

A timer that ring code arms and nearly always drops (start one more read when the others are late, say) is a
`RingAlarm`: `RingAlarm.TrySet(after, action, state)` sets it on the ring the calling code lives on, where its action runs at
its time unless `Cancel` (or `Dispose`) came first, from any thread. Ordinary code gets null, wherever it was resumed: arm a
timer of .NET there. It costs the alarm and its place in the ring's heap: no task, no cancellation source, no lock, nothing
for the thread pool, no timer thread to wake. A `Task.Delay` cancelled from a ring costs all of these, its cancellation
thrown on the thread pool. One whose time moves on with each message, as the end of a silence does, is kept: `TrySetAgain(after)`, on its
ring, sets it anew, whether it waits, ran or was cancelled there, and allocates nothing. No more than 64 alarms run before the ring looks at the
rest of its work, however many are due together. An alarm cancelled from another thread stays in the ring's heap until its time (a ring asleep
then wakes for nothing); one of a ring that stops never runs.

What code on rings keeps to use again (buffers, parsers, counts) need not be shared between them: a `RingLocal<T>`, made once in a
static field, gives each ring an object of its own, `Current`, that only its thread ever has, without an atomic operation. It is null on a
thread that is no ring, which needs a stock that is synchronized. Ask for it again after an `await`: the code may have gone on elsewhere.

The async methods that ring code calls return a `RingTask` (or `RingTask<T>`) when their caller awaits them, and a
`RingFlow` when it starts them and leaves them: `async RingTask<int> ReadRecordAsync(...)`. Their builder takes each
method's box from its thread's own stock and gives it back when the result is read, so a ring that carries dozens of
flows of one method allocates none, and it completes the caller in line, on the ring. A thread that is no ring keeps only a few. That holds under runtime async
too, which leaves a method that returns a `Task` or a `ValueTask` to the runtime whatever builder it names. Await a
`RingTask` once, as a `ValueTask`; `AsValueTask()` gives one to code that needs it, and blocking on it is reported as
on an operation of the library (`EVA1001`). A `RingFlow` method handles its own failures: one that escapes ends the
process, as from an `async void` method.

Waiting synchronously, in code on a ring, for an operation of that same ring is a deadlock: only that thread could
complete it. One more trap: `ConfigureAwait(false)` on a task inside such code leaves the ring for the rest of the flow.

An exception that escapes code on a ring's thread (a delegate posted to its `SynchronizationContext`, the exception of
an `async void` method resumed there) ends the process, as it does on the thread pool. Ordinary code resumed inline on
a service ring is concerned too. The exception names the pool, the ring and its state; just before, the event
`RingFailed` (level Critical) says the same to an `EventListener` of the process. A session outside the process
(`dotnet-trace`, `dotnet-monitor`) may lose it with the process: the exception's message is the channel that always
arrives.

## Under pressure

**Work after an await: where should it run?** From [performance-details.md](performance-details.md#linux-work-after-each-read): flows
that read a 4 KiB block and then compute on it, against a tuned .NET:

| Your shape | Ordinary code (default) | `ResumeMode.ThreadPool` | Ring code (`pool.Run`) |
|---|---|---|---|
| About one flow per ring (up to as many flows as processors) | about 10 % below at 5 to 20 µs and from 250 µs | 0.88 to 0.97× up to 100 µs | the best, at any work size; handing the work over (`Task.Run`) only costs |
| Many flows per ring (hundreds of flows) | level or above at any work size | above | the best up to 250 µs of work; beyond, its p99 grows: hand the work over with `Task.Run` |
| Few rings for many flows (`Rings` limited) | 0.74 to 0.84× from 20 to 100 µs of work | level or above from 5 µs | capped at the rings' threads: hand the work over |
| A blocking call after each read | holds its ring once per backoff | **the safe choice** | never: 0.13× on 4 rings, p99 of 93 ms at 256 flows |

Ordinary code pays a thread hop only when its continuation is too long for the ring; ring code never pays one, and its
work delays the other code of its ring.

**A thread pool busy with CPU work.** Next to a pool whose every worker runs 2 ms items, ordinary code and code on a
ring keep reading; with `ResumeMode.ThreadPool`, whose continuations wait for a pool worker, the reads fall. The ring
threads run above normal priority, which this load needs.

**A starved thread pool** (blocking calls on pool threads, sync over async). Ordinary code and code on a ring keep
reading, and `ResumeMode.ThreadPool` nearly so (some passes far lower: the defect described above). A scan consumed from thread-pool code keeps
its throughput. Your continuations still run, on at most one library thread per processor: the code that starved the
pool remains your bottleneck.

**A small machine or container.** The default is a ring per processor. With 256 callers on 4 virtual processors, 2 rings
instead of 4 gave up to a fifth fewer reads for a third to a half less CPU per read: where processors are scarce,
measure `Rings` at half of them. Where io_uring is refused (Docker's default seccomp profile does), the fallback engine needs
threads: at the container's limit (`--pids-limit`), a ring that gets none makes its calls itself, one at a time, and
goes on; .NET's own thread pool may still end the process there.

**Garbage collections.** A collection stops the rings like every thread, but its pause is not held against the code
it interrupted, nor taken for a held ring (a hold of 25 ms or more is still counted and named, without the pause). The same goes for a compilation on
the ring's thread and, on Linux, for the time the thread waited for a processor: a CPU quota (a container's `cpu.max`)
or an overloaded host does not make your code look like it held a ring. On Windows a preempted ring still does.

**Far more callers than the device can serve.** A ring keeps at most `Depth` operations in the kernel; the others
wait in the ring as small pooled objects. 100,000 callers awaiting one read each: 2.21M reads/s from a PCIe 5 drive, as with a
tuned .NET, for 55 % of its CPU. Latency is the backlog divided by the throughput, as with any
queue. That holds for ring code (`pool.Run`) and for the default mode on Linux: every flow served about as often. In the
default mode on Windows it does not always: when the async method every flow shares is handed to the thread pool
after a long hold, the pool falls behind and part of the flows waits seconds while the others go on. Code
that keeps that many flows in flight on Windows is better served by ring code.

**Requests that arrive faster than they are served** (a server, an open loop). Callers that wait for their previous
operation limit themselves; requests that keep arriving do not, and the backlog becomes the latency, unless
something bounds it.

`QueueLimit` refuses an operation beyond that many waiting per ring with `RingOverloadedException`. An exception
costs more than the read it refuses: reading `pool.Waiting` first and shedding the request (an HTTP 503, a retry
later) is cheaper, and leaves the limit as a safety net. There is no limit by default because the right one is the
latency your application accepts.

## Synchronous callers

Blocking on an operation is not supported: `.Result`, `.Wait()` and `.GetAwaiter().GetResult()` hold a thread for
the whole I/O, starve the thread pool, deadlock code that lives on the ring of that operation, and are undefined on a
`ValueTask` that has not completed.

- Make the path asynchronous up to its entry point, or host it on a ring with `pool.Run`.
- Code that must stay synchronous should use .NET's synchronous file API (`RandomAccess.Read` on its own handle)
  for that path.
- Close a `RingStream` with `await using`: `Dispose` throws on an open stream. Give `leaveOpen: true` to wrappers
  that close their stream synchronously, such as `StreamReader`.

The package includes an analyzer that reports these at compile time:

| Rule | Severity | Reports |
|---|---|---|
| `EVA1001` | Error | `Result`, `Wait`, `GetAwaiter().GetResult()`, `Task.WaitAll` or `Task.WaitAny` on an operation of Evariops.IO.Rings or Evariops.IO.Rings.Network (the pipes of a connection too), directly or through `AsTask()`, `ConfigureAwait`, `Task.WhenAll` or a local variable. Reading the result of a task that was awaited or tested with `IsCompleted`, or in the continuation given to it (`ContinueWith`, `OnCompleted`), is fine. |
| `EVA1002` | Error | A synchronous `using`, `Dispose()`, `Close()`, `Read`, `Write` or `CopyTo` on a `RingStream`. |
| `EVA1003` | Warning | A blocking call written in ring code (a lambda or a local function given to `pool.Run`): `Thread.Sleep`, a `lock` (also `Monitor`, `Lock`, `ReaderWriterLockSlim`), a wait on a task, a wait handle or a slim primitive, the result of a task not awaited, a synchronous file call, `RingFile.Open`, `SetLength` and `TrySetValidLength` included. Not what only tries, with a timeout of zero, nor a `MemoryStream`. |

`EVA1001` and `EVA1002` follow Evariops.IO.Rings's own operations, not your methods that wrap them; `EVA1003` looks at
the code given to `pool.Run`, not at the methods it calls. To change a severity, set for instance
`dotnet_diagnostic.EVA1001.severity = warning` in `.editorconfig`.

**Where the analyzer runs.** Referenced as a package, it runs in every project that references the package, directly
or through another project of the solution (a test project that references your library included). Referenced by
path instead (a `ProjectReference` to the library's project), it runs only where you add it: add it to every project
of the solution from `Directory.Build.props`, or a synchronous wait in a test fixture goes unseen:

```xml
<ItemGroup>
  <ProjectReference Include="path/to/Evariops.IO.Rings.Analyzers.csproj" OutputItemType="Analyzer" ReferenceOutputAssembly="false" />
</ItemGroup>
```

A wait on a task of your own that awaits an operation (`MyStore.OpenAsync(...).GetAwaiter().GetResult()`) is not
seen by `EVA1001`: it blocks as surely. A rule of your own over every task, as some applications write, catches it.

## In a container

The default seccomp profiles of Docker and Podman refuse io_uring. The library then runs on worker threads, Kestrel keeps its own sockets, and `RingPool.Backend` says why.
To have the rings, allow their three system calls in a copy of the default profile:

```sh
curl -fsSL https://raw.githubusercontent.com/moby/profiles/main/seccomp/default.json |
  jq '.syscalls += [{"names": ["io_uring_setup", "io_uring_enter", "io_uring_register"], "action": "SCMP_ACT_ALLOW"}]' > io_uring.json

docker run --security-opt seccomp=io_uring.json ...
```

With Podman, start from its own: `/usr/share/containers/seccomp.json`.

- **The rings need nothing more**: neither a capability, nor root, nor a writable file system.
- **The kernel is that of the host**, whatever the image: Linux 6.18 or later.
- **The default profiles refuse io_uring for a reason**: flaws in it have let processes out of their container. Allow it for code that you trust, and keep the kernel of the host up to date.

## Options

Every default was chosen by measuring it against the scenarios it could affect. Change one when you have measured
a reason.

| `RingPoolOptions` | Default | Change it when |
|---|---|---|
| `Rings` | One per logical processor, up to 32 | The application must leave processors to other work. A ring gets its thread when the load first needs it (on Linux; on Windows at the start), and keeps it. At most 64. |
| `Depth` | 64 operations in the kernel per ring | The device's latency is a millisecond or more. On a fast NVMe drive a deeper queue adds nothing and lengthens the tail under overload. |
| `Buffers` x `BufferSize` | 32 x 64 KiB per ring | Leases are larger than 64 KiB, or a ring holds more than 32 at once. With 0 buffers there are no leases: a leased read throws, and reads into your own memory go on. The pool allocates them when it starts: on Windows they count against the commit limit at once (64 MiB for 32 rings), and physical memory is taken on first use. |
| `QueueLimit` | 0 (no limit) | Requests arrive on their own schedule and latency must stay bounded. |
| `Resume` | `ResumeMode.Ring`: short code resumes on the ring | `ResumeMode.ThreadPool` when the code after your awaits is not yours to control (it may block, or wait synchronously for its own I/O), or the latency of each caller must not depend on its neighbours. Every completion then costs a thread hop: 14 % to 18 % fewer reads at 256 callers, about 40 % at 16 callers on a fast device. |
| `MaxPerformance` | `false`: a ring with nothing to do sleeps | Latency matters more than processors, and they have nothing else to do (Linux). With few operations at once: 10 to 15 % more of them and a few microseconds less each, for two to four times the CPU. Little once the rings are busy ([figures](design.md#sleeping-or-looking-for-work)). |

Scans, `RingStream` and `RingWriter` use their own memory, not the lease buffers.

## Monitoring

`pool.Waiting` is the load gauge: operations waiting for a ring right now, 0 while the pool keeps up. It is cheap
enough to read before every request. It also grows when code holds a ring (what was posted to that ring before the
pool stopped sending it work waits there): the events below tell which.

Every pool publishes its counters as .NET metrics on the meter `Evariops.IO.Rings`, one series per pool (tag
`evariops.io.rings.pool`): `dotnet-counters monitor -n <process> --counters Evariops.IO.Rings` shows them, and OpenTelemetry collects
them with `AddMeter("Evariops.IO.Rings")`. They are summed over the rings only when a listener collects them: the rings pay
nothing for them.

| Instrument | What it tells |
|---|---|
| `evariops.io.rings.operations` | Operations completed. |
| `evariops.io.rings.operations.in_flight`, `evariops.io.rings.operations.waiting` | Operations in the kernel, and waiting for a ring, right now. |
| `evariops.io.rings.operations.refused` | Operations refused by `QueueLimit`. |
| `evariops.io.rings.ordinary_code.inline`, `evariops.io.rings.ordinary_code.handed_over` | Continuations of ordinary code that a ring ran itself (short ones, with `ResumeMode.Ring`), and those it handed to the thread pool (every one with `ResumeMode.ThreadPool`). |
| `evariops.io.rings.ordinary_code.overruns`, `evariops.io.rings.ordinary_code.overrun_time` | Continuations of ordinary code that held their ring for more than 400 µs, and for how long: blocking or CPU-heavy code after an await. That ring's other callers waited for it. |
| `evariops.io.rings.ordinary_code.held_rings` | Rings that the ordinary code they resumed holds right now, for more than 25 ms. New operations go to the other rings meanwhile. |
| `evariops.io.rings.ring_code.holds`, `evariops.io.rings.ring_code.held_time` | Pieces of ring code that held their ring for more than 400 µs, and for how long. A steady growth points at blocking or CPU-heavy code started with `pool.Run`: its ring's other code waited for it. |
| `evariops.io.rings.ring_code.held_rings` | Code rings that their code holds right now, for more than 400 µs. New ring code goes to the other code rings. |
| `evariops.io.rings.ordinary_code.debts` | Continuations longer than the inline budget (100 µs) on a ring with many operations waiting behind them: inlining paused on that ring for 100 times their excess. A steady growth means code that computes for a few hundred µs after an await, on a busy ring. |
| `evariops.io.rings.ordinary_code.faulty_handed_over` | Continuations handed to the thread pool because their async method held a ring for 25 ms or more not long ago (the event `OrdinaryCodeOverran` names it). A method you do not recognise there is worth reporting. |
| `evariops.io.rings.routing.active_rings`, `evariops.io.rings.routing.active_ring_changes` | Linux: the rings that outside callers are routed to now (fewer than the pool's under light load), and how many times that count changed. It moves with the load; a count that keeps changing under a steady load is worth reporting, with these values. Windows: every ring, and no change. |
| `evariops.io.rings.routing.contended` | Linux: 1 while the ring threads wait long and often for a processor (other processes, the application's own threads, a CPU quota), and every ring is active; 0 otherwise. A 1 on a quiet machine is worth reporting. |
| `evariops.io.rings.routing.flows_moved` | Linux: flows of ordinary code that a saturated ring sent to an idle one (deep flows, such as a `Task.WhenAll` over many reads, gather on a few rings otherwise). |
| `evariops.io.rings.thread_pool.stalls` | The thread pool stopped starting work for 1 ms or more. Threads named `Evariops.IO continuations` in a dump mean it lasted 100 ms or more. |
| `evariops.io.rings.wait_timeouts` | Sleeps of a ring that lasted their whole second, and after which there was something to do: a wake-up was lost. Should stay at 0, but for one in twenty thousand (what comes just then counts too). |
| `evariops.io.rings.submissions`, `evariops.io.rings.operations.submitted` | System calls that handed operations to the kernel, and the operations they handed over: their ratio is the operations per submission. Direct calls are not among them. On worker threads (io_uring unavailable), one per operation. |
| `evariops.io.rings.kernel_calls`, `evariops.io.rings.wakeups`, `evariops.io.rings.sleeps` | System calls the rings made to submit or to wait; wake-ups other threads sent to a sleeping ring (a system call each); times a ring went to sleep. |
| `evariops.io.rings.posted` | Work items the rings took from their inboxes: work handed to a ring by another thread (or posted by a ring to itself). Each one moves its state between processors: per request, the hand-offs a request makes. |
| `evariops.io.rings.direct_calls`, `evariops.io.rings.direct_calls.time` | Single operations run as a synchronous system call instead of through the I/O ring, and their time in ms, made by a ring's thread for a flow alone on it, tagged `evariops.io.rings.direct_call.kind` (`read`, `write`, `write_through`, `flush`). The ring's thread waited for the device meanwhile: a write through made so lasts as long as the drive makes it. |
| `evariops.io.rings.connections` | TCP connections that live on the rings now, tagged `evariops.io.rings.connection.kind`: `accepted` by a server, or `made` by `RingHttpHandler`. |
| `evariops.io.rings.connections.ended` | Those that ended, by kind and tagged `evariops.io.rings.connection.end`: `closed` in order, `reset` by the peer, `cut` from this side (aborted, given up, a client that takes nothing any more), or `lost`: the peer's machine, or its network, answers no more. |
| `evariops.io.rings.accept_failures` | Times that no connection was accepted, for want of descriptors or of memory. It is tried again every 100 ms, and the connections wait in the kernel: a count of the tries, and not of connections. The last descriptors that the process may have, a sixteenth of them and 1,024 at most, are not for connections. |
| `evariops.io.rings.datagrams.received` | UDP datagrams given to their receiver. |
| `evariops.io.rings.datagrams.lost` | UDP datagrams lost on this machine, tagged `evariops.io.rings.direction`: `receive`, that the kernel dropped because the receiver did not follow (looked at once a second), or `send`, that it refused. |
| `evariops.io.rings.memory.allocated` | Native memory of the pool, in bytes: its rings' buffers (the leases' slab: `Buffers` × `BufferSize` per ring), its scans' windows, its writers' buffers. |
| `evariops.io.rings.memory.registered`, `evariops.io.rings.memory.registrations_refused` | Memory the rings have registered with the kernel now, in bytes (their slabs, on Linux once a ring has lent a buffer; on Linux the `RingMemory` blocks they used, counted once per ring), and registrations refused (the locked-memory limit, no place left, a block over 1 GiB): operations on that memory still work, at a higher cost each. The event `MemoryRegistrationRefused` says why, once per pool. |
| `evariops.io.rings.memory.ring_memory` | Bytes of `RingMemory` blocks allocated and not disposed, in the process (no pool tag: they belong to none). |
| `evariops.io.rings.files.handles` | Windows: handles the rings opened for the pool's files beyond each file's own (a file object per ring for a file used a lot, 256 operations within 10 ms, and one or two per ring that makes direct calls on it), open now. |
| `evariops.io.rings.files.registered`, `evariops.io.rings.files.registrations_refused` | Linux: files registered in the rings' tables (1,024 places per ring), counted once per ring, and files a ring could not register (they work through their descriptor, without the gain). |

The event source `Evariops-IO-Rings` (collect it with `dotnet-trace collect --providers Evariops-IO-Rings`, or an
`EventListener` in the process) says what the counters cannot:

| Event | Level | What it says |
|---|---|---|
| `RingCodeHeld` | Warning | Ring code (started with `pool.Run`) held its ring for more than 25 ms: the ring, how long, whether it still holds it, the async method or delegate. Once per hold. |
| `OrdinaryCodeHeld` | Warning | A service ring was held for 25 ms or more: while it lasts (another ring sees it) and when the code returns. What held it: your code resumed on the ring (`ResumeMode.Ring`), named both times, with a hint when it issued operations on the ring it holds (a synchronous wait for one of them never ends); a direct call of the ring (a device that does not answer); or no code of yours (the library's own work). |
| `OrdinaryCodeOverran` | Informational | Every overrun of your code on a ring (more than 400 µs), with its method and length: what `ordinary_code.overruns` counts, named. Nothing is written without a listener at that level. |
| `MemoryRegistrationRefused` | Warning | The first registration of memory a pool's rings could not make, and why, in terms an operator can act on. |
| `ReceiveBuffersRefused` | Warning | The kernel refused the buffers that the connections of a ring share, and why. [Kestrel's connections](kestrel.md) then receive into memory of their own, 64 KiB each. Once per ring. |
| `RingFailed` | Critical | An exception escaped a ring's thread: the process ends (see [Ring code](#ring-code)). |

Without a listener (dotnet-counters, OpenTelemetry, an `EventListener`), none of this is seen: the library has no
other channel, and an application can only watch, since nothing repairs a held ring. A test assembly can write the
events to its output with a few lines:

```csharp
sealed class RingEventsToOutput : EventListener
{
    protected override void OnEventSourceCreated(EventSource source)
    {
        if (source.Name == "Evariops-IO-Rings") EnableEvents(source, EventLevel.Warning);
    }

    protected override void OnEventWritten(EventWrittenEventArgs e) =>
        Console.Error.WriteLine($"[rings] {e.EventName}: {string.Format(e.Message ?? "", e.Payload?.ToArray() ?? [])}");
}
```

`RingPool.Backend` names the engine: `IoRing`, `io_uring (...)`, or `threads (io_uring unavailable: <why>)`; rings
that differ (one whose buffers were not registered) are counted apart.

### A hang: where to look

An operation that never completes, or a flow that stops, has few causes. In order:

1. **`OrdinaryCodeHeld` or `RingCodeHeld`, still holding.** A ring's thread is in code that does not return: the
   event names it. If the hint says the code issued operations on that ring, it waits synchronously for one of them
   (`.Wait()`, `.Result`, `GetAwaiter().GetResult()`, even through your own async methods): only that ring could
   complete it. Remove the wait, or use `ResumeMode.ThreadPool`.
2. **The same event saying a direct call holds the ring.** The device does not answer a synchronous call. The ring's
   other operations wait behind it; the next direct calls of that ring go through the I/O ring for a second.
3. **`thread_pool.stalls` growing.** Blocking work elsewhere in the application starves the thread pool; the rings
   keep your continuations meanwhile and run them on threads of their own (`Evariops.IO continuations` in a dump).
4. **`operations.waiting` growing with nothing held.** The pool is saturated: set `QueueLimit`, and shed on
   `pool.Waiting`.
5. **`wait_timeouts` growing.** Wake-ups are lost (Linux 7.2 and 7.3 before their fixes), and what came waits for up to
   a second.

With no listener at all, a dump shows the same: a thread named `Evariops.IO ring N` in your code is a held ring.

## Checklist

- Await every operation; the analyzer catches the exceptions (`EVA1001`, `EVA1002`).
- Know which of the three modes each piece of code is in ([Where your code runs](#where-your-code-runs)).
- With the default (`ResumeMode.Ring`), keep blocking calls and heavy work away from the code right after an await,
  or move them with `Task.Run`: short continuations run on the ring that completed the operation.
- Never wait synchronously for a task that awaits an operation of the library (`.Wait()`, `.Result`, even through
  your own async methods): with `ResumeMode.Ring` it can deadlock the ring it runs on. If you cannot rule it out, use
  `ResumeMode.ThreadPool`.
- Code that only awaits I/O and must keep its thread can run as ring code with `pool.Run`; keep blocking calls and
  heavy work out of it (`EVA1003`). On Windows, several deep flows (each keeping many operations in flight) belong
  there too: as ordinary code they gather on the rings where they resumed (Linux spreads them).
- Dispose leases promptly, and do not hold them across heavy work or other awaits.
- Never mix buffered and unbuffered access to one file.
- Open loop? Set `QueueLimit`, and shed on `pool.Waiting`.
- Watch `evariops.io.rings.ordinary_code.overruns`, `evariops.io.rings.ordinary_code.held_rings`,
  `evariops.io.rings.ring_code.holds`, the `OrdinaryCodeHeld` and `RingCodeHeld` events,
  `evariops.io.rings.thread_pool.stalls` and `evariops.io.rings.operations.waiting` in production. Without a listener
  (dotnet-counters, OpenTelemetry, an `EventListener`), nothing of this is seen.
- Linux containers: the default seccomp profiles of Docker, containerd and Podman block io_uring, and so does RHEL's
  `kernel.io_uring_disabled`. Evariops.IO.Rings then runs on worker threads (as many as the operations in flight, up
  to 8 per processor; idle for 20 s, they end). Log `RingPool.Backend` at startup, and
  [allow its system calls](#in-a-container) to get the rings.
- Linux, locked memory: each ring pins its buffers (`Buffers` × `BufferSize`, 2 MiB by default) when it lends the
  first of them, and the `RingMemory` blocks it registers. Without `CAP_IPC_LOCK` they count against `RLIMIT_MEMLOCK` (often 8 MiB): past it, a ring does
  without registration (`RingPool.Backend` says "registered buffers" when it has them), and its reads cost a little
  more. Raise the limit (`LimitMEMLOCK=` in systemd, `--ulimit memlock=` in Docker) for many rings.
- macOS is not a target. The rings run there on worker threads, in a compatibility mode meant for development
  (`RingPool.Backend` says so): do not deploy on it, and take no decision about performance from what you measure there.
