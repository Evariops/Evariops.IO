# Using Evariops.IO.Rings in an application

This guide covers what you need to write correct, fast code with Evariops.IO.Rings: opening files, reading, writing, where
your code runs after an `await`, how the library behaves under load, and what to watch in production. The numbers
quoted come from the benchmark's integration scenarios (Windows, NVMe, .NET 10, every option at its default);
[performance.md](performance.md) has the full tables.

- [Files and pools](#files-and-pools)
- [Reading](#reading) · [Writing](#writing)
- [Where your code runs](#where-your-code-runs)
- [Under pressure](#under-pressure)
- [Synchronous callers](#synchronous-callers)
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
for files that are small or read again and again.

Do not mix buffered and unbuffered access to the same file. On Windows, once a file has been read through the
cache, unbuffered reads of it can fall from 390K to 8K per second, and the slowdown can outlast the cached handles.

A file opened for writing is shared `ReadWrite` by default. That lets each ring write through its own file
object once the file is used a lot: writes through a single one serialize in the kernel (256 writers: 484K writes/s
against 237K). Pass `FileShare.Read` only if other processes must be kept out.

### Disposal and cancellation

- `await pool.DisposeAsync()` lets the operations in flight end, for a second at most. After that, those still in
  the kernel are cancelled and those still waiting in a ring fail, both with `ObjectDisposedException`: a device
  that does not answer cannot hold the disposal. An operation issued on a disposed pool or file throws
  `ObjectDisposedException`.
- `file.Dispose()` closes the file's handles once its operations have ended. Operations issued after it throw.
- A cancelled token ends an operation still waiting in its ring at once, and cancels one in the kernel if its
  transfer has not started; one that has started completes with its result. The same holds on every platform and
  engine.
- Dispose each `IoLease` once. A second `Dispose`, of the lease or of a copy, throws `InvalidOperationException` and
  leaves the buffer to whoever has it now; reading a disposed lease throws `ObjectDisposedException`. A lease still
  out when its pool is disposed stays readable until it is disposed.

## Reading

| You need | Call | Notes |
|---|---|---|
| One block, then decide what to read next | `using IoLease page = await file.ReadAsync(offset, length)` | The bytes land in a buffer owned by the ring: no copy, no allocation. Dispose the lease once the bytes are consumed. |
| A block in your own memory (a cache, a page frame) | `await file.ReadAsync(offset, memory)` | Use `RingMemory.Allocate` for aligned memory. |
| Many independent blocks | `await foreach (IoBlock b in file.ReadManyAsync(offsets, length))` | Blocks arrive as they complete, not in order: `b.Index` says which offset. |
| A whole file or a large range, in order | `await foreach (IoBlock chunk in file.ScanAsync())` | The read-ahead follows the consumer (below). |
| A contiguous range into separate pages | `await file.ReadScatterAsync(offset, pages)` | One request for contiguous 4 KiB pages held in separate buffers: 16 pages cost about 6 times less CPU per page than 16 reads. |
| A `Stream` for an API that takes one | `file.CreateReadStream()` | `CopyToAsync` hands the chunks over without copying. Close it with `await using`. With `leaveOpen: false` the stream closes the file: for a stream handed to code that disposes it (an HTTP response). |

- **Leases are borrowed memory.** A ring has `Buffers` of them (32 by default). Holding leases across long work or
  other awaits makes the next reads of that ring wait for a buffer.
- **An `IoBlock` is valid until the next iteration.** Copy what must outlive it.
- **Fewer, larger operations are cheaper.** The kernel path of an operation costs about 10 µs of CPU whatever its
  size, so read 64 KiB once rather than 4 KiB sixteen times when you need the range anyway.
- **Scans adapt to their consumer.** A scan starts with one 128 KiB request in flight. Each time the consumer has
  to wait for the device, it gets one more request in flight (up to 4) and requests twice as large (up to 4 MiB).
  A consumer that keeps up is served in large requests; a slow one (a download over a slow link) keeps about
  256 KiB in flight, so hundreds of them cost megabytes, not gigabytes. A range of at most 1 MiB is read in one
  request.
- **Many small files** need nothing special: a file costs one open, whatever its access, and each ring opens its
  own handle only after 256 operations of the file. Keep a `RingFile` open if you use the file again: the open and
  the close are most of the cost of a small file.

## Writing

| You need | Call | Notes |
|---|---|---|
| A record that must be durable | `await file.WriteAsync(offset, record, writeThrough: true)` | One request, durable when it completes. A single committer gets the latency of a synchronous write; 256 committers, 544K commits/s, level with the best .NET code for three quarters of its CPU. |
| Writes, then a flush | `WriteAsync`, then `FlushAsync()` | The flush persists the data and the metadata needed to read it back (FlushFileBuffers; fdatasync on Linux). On Windows, flushes of a file issued while another one runs share the next one (64 committers: 37K commits/s instead of 11.7K). |
| A large sequential output | `file.CreateWriter()` (`GetSpan`, `Advance`, `FlushAsync`, `CompleteAsync`) or `file.CreateWriteStream()` | Write-behind in 1 MiB buffers, spread over 2 rings. |
| Dirty pages of a buffer pool | `await file.WriteGatherAsync(offset, pages)` | One request for contiguous pages held in separate buffers. |

- For commits, prefer `writeThrough: true` to a write followed by a flush. A flush asks the drive to empty its
  volatile cache (about 0.7 ms on the NVMe drive of the measurements): 16 committers make 218K commits/s with
  write-through writes, 9.7K with write + flush.
- `RingWriter.CompleteAsync(flushToDisk: true)` makes the output durable; without it, the data reaches the device
  but not necessarily its stable storage.

### Durable writes on Linux

- Prepare a log once with `file.TrySetValidLength(size)`: the range becomes written, zeroed extents. A write-through
  write below that length is then a single FUA write, with no flush and no kernel worker thread: 1.5 to 1.8 times
  the commits of a write followed by `FlushAsync`, and 2.7 times those into preallocated (unwritten) extents.
- `RingWriter` extends a growing file ahead of its writes and sets the exact length in `CompleteAsync`: a write
  that extends a file cannot be issued without blocking. After a crash before `CompleteAsync`, the file may end
  with zeros.
- On Windows, `TrySetValidLength` needs an elevated process (`SeManageVolumePrivilege`), and the range then shows
  whatever the disk held before until it is written. It returns false when the privilege is not available.

## Where your code runs

| Your code | After `await`, it runs | Use it for |
|---|---|---|
| Ordinary async code (thread pool, ASP.NET, a library): **the default** | On the ring's thread while continuations are short, on the thread pool otherwise | Everything. Nothing to decide. |
| Started with `pool.Run(...)` | Always on that ring | Pipelines of dependent reads, code known to be short and non-blocking: with 256 callers, about 10 % more reads than the default. |

### The default: adaptive resumption

When ordinary code awaits an operation, the ring that completes it decides where the continuation runs:

- **On the ring's thread**, as long as the ring has spent less than 100 µs running such continuations in its
  current turn (a turn: take new requests, reap completions, submit, sleep if idle). No thread hop, and the next
  operation of that code goes straight into the ring.
- **On the thread pool's high-priority queue** for the rest of the turn, where .NET runs the continuations of its
  own I/O.
- A continuation that holds the ring for more than 400 µs is CPU-heavy or blocking: the ring then stops running
  continuations inline for 100 times that long. Such code can cost a ring about 1 % of its time, no more.
- When the thread pool stops starting what a ring hands to it, the ring keeps running its continuations itself.
  When the pool starts nothing for 100 ms, threads of the library named `Evariops.IO continuations` run the
  continuations bound for it until it recovers.

What it means for your code:

- After an `await` you may be on a thread named `Evariops.IO ring N`. Async code that is correct on any thread is
  correct there. Code that checks `Thread.CurrentThread.IsThreadPoolThread` is not.
- The continuation has no `SynchronizationContext`. Awaiting a timer or a socket from there continues wherever those
  continue, not on the ring.
- A loop that reads, looks at the block and reads the next one ends up living on a ring, where its reads no longer
  cross threads at all. That is where most of the gain comes from.
- Ring threads and the library's other threads have the stack of a thread-pool worker, and none of the
  `ExecutionContext` of the code that created the pool. Your `AsyncLocal` values flow with your awaits, wherever they
  resume.

### Code that lives on a ring

`pool.Run(async () => ...)` starts the delegate on a ring's thread, under that ring's `SynchronizationContext`:
every await of that code comes back to the same ring, and nothing is ever handed to the thread pool. It is the
cheapest way to issue I/O, and the continuations of one ring never run in parallel with each other.

The price: that code must never block, and should not compute for long, because it holds the ring and every other
operation the ring owns. Waiting synchronously on a ring for an operation of that same ring is a deadlock: only
that thread can complete it. One more trap: `ConfigureAwait(false)` on a task inside such code leaves the ring for
the rest of the flow.

An exception that escapes code on a ring (a delegate posted to its `SynchronizationContext`, the exception of an
`async void` method) ends the process, as it does on the thread pool. The exception names the ring and its state.

## Under pressure

**Expensive code after an await.** 256 callers, each spending CPU on every 4 KiB block it reads:

| CPU per block | Best .NET | Evariops.IO.Rings |
|---|---:|---:|
| 5 µs (a lookup) | 603K/s | **953K/s** |
| 50 µs (a decode) | 359K/s | **396K/s** |
| 500 µs (a heavy parse) | 57.8K/s | 59.1K/s |

Short work runs on the rings and saves the hop; heavy work goes to the thread pool while the rings keep doing I/O.
Heavy code inside `pool.Run` lowers the CPU per block, but every continuation then delays the I/O of the others on its ring.

**A thread pool busy with CPU work.** 64 readers next to a pool whose every worker runs 2 ms items: 673K reads/s
(`RandomAccess.ReadAsync`: 46K). Ring threads run above normal priority, and continuations that run on them do not
wait for a pool worker.

**A starved thread pool** (blocking calls on pool threads, sync over async). 64 readers: 626K reads/s
(`RandomAccess.ReadAsync`: 20K on .NET 10, zero on .NET 11). A scan consumed from thread-pool code keeps
11.6 GB/s (`FileStream`: 1 MiB/s). Your continuations still run, on at most one library thread per processor: the
code that starved the pool remains your bottleneck.

**Garbage collections.** A collection stops the rings like every thread, but the pause is not held against the
continuation it interrupted. 256 readers with a blocking full collection every 100 ms: 954K reads/s (.NET: 735K).

**Far more callers than the device can serve.** A ring keeps at most `Depth` operations in the kernel; the others
wait in the ring as small pooled objects. 100,000 callers awaiting one read each: 1.09M reads/s and under 10 MB
allocated in two seconds (`RandomAccess.ReadAsync`: 716K/s and 150 MB). Latency is the backlog divided by the
throughput, as with any queue.

**Requests that arrive faster than they are served** (a server, an open loop). Callers that wait for their previous
operation limit themselves; requests that keep arriving do not, and the backlog becomes the latency. 1M requests
per second on 4 rings that serve about 250K:

| | Served | p50 / p99 latency |
|---|---:|---:|
| No limit (the default) | 232K/s | 1.0 s / 1.9 s |
| `QueueLimit = 256` | 232K/s | 3.6 ms / 23 ms |
| `QueueLimit = 256`, and the caller checks `pool.Waiting` before each request | **275K/s** | **2.0 ms / 5.0 ms** |

`QueueLimit` refuses an operation beyond that many waiting per ring with `RingOverloadedException`. An exception
costs more than the read it refuses: reading `pool.Waiting` first and shedding the request (an HTTP 503, a retry
later) is cheaper, and leaves the limit as a safety net. There is no limit by default because the right one is the
latency your application accepts.

## Synchronous callers

Blocking on an operation is not supported: `.Result`, `.Wait()` and `.GetAwaiter().GetResult()` hold a thread for
the whole I/O, starve the thread pool, deadlock on a ring thread, and are undefined on a `ValueTask` that has not
completed.

- Make the path asynchronous up to its entry point, or host it on a ring with `pool.Run`.
- Code that must stay synchronous should use .NET's synchronous file API (`RandomAccess.Read` on its own handle)
  for that path.
- Close a `RingStream` with `await using`: `Dispose` throws on an open stream. Give `leaveOpen: true` to wrappers
  that close their stream synchronously, such as `StreamReader`.

The package includes an analyzer that reports these as compile errors:

| Rule | Reports |
|---|---|
| `EVA1001` | `Result`, `Wait`, `GetAwaiter().GetResult()`, `Task.WaitAll` or `Task.WaitAny` on an Evariops.IO.Rings operation, directly or through `AsTask()`, `ConfigureAwait`, `Task.WhenAll` or a local variable. Reading the result of a task that was awaited or tested with `IsCompleted` is fine. |
| `EVA1002` | A synchronous `using`, `Dispose()`, `Close()`, `Read`, `Write` or `CopyTo` on a `RingStream`. |

The rules follow Evariops.IO.Rings's own operations, not your methods that wrap them. To lower a severity, set
`dotnet_diagnostic.EVA1001.severity = warning` in `.editorconfig`.

## Options

Every default was chosen by measuring it against the scenarios it could affect. Change one when you have measured
a reason.

| `RingPoolOptions` | Default | Change it when |
|---|---|---|
| `Rings` | One per logical processor, up to 32 | The application must leave processors to other work. An idle ring costs a sleeping thread. |
| `Depth` | 64 operations in the kernel per ring | The device's latency is a millisecond or more. On a fast NVMe drive a deeper queue adds nothing and lengthens the tail under overload. |
| `Buffers` x `BufferSize` | 32 x 64 KiB per ring | Leases are larger than 64 KiB, or a ring holds more than 32 at once. The pool allocates them when it starts: on Windows they count against the commit limit at once (64 MiB for 32 rings), and physical memory is taken on first use. |
| `QueueLimit` | 0 (no limit) | Requests arrive on their own schedule and latency must stay bounded. |

Scans, `RingStream` and `RingWriter` use their own memory, not the lease buffers.

## Monitoring

`pool.Waiting` is the load gauge: operations waiting for a ring right now, 0 while the pool keeps up. It is cheap
enough to read before every request.

Every pool publishes its counters as .NET metrics on the meter `Evariops.IO.Rings`, one series per pool (tag
`evariops.io.rings.pool`): `dotnet-counters monitor -n <process> --counters Evariops.IO.Rings` shows them, and OpenTelemetry collects
them with `AddMeter("Evariops.IO.Rings")`. They are summed over the rings only when a listener collects them: the rings pay
nothing for them.

| Instrument | What it tells |
|---|---|
| `evariops.io.rings.operations` | Operations completed. |
| `evariops.io.rings.operations.in_flight`, `evariops.io.rings.operations.waiting` | Operations in the kernel, and waiting for a ring, right now. |
| `evariops.io.rings.operations.refused` | Operations refused by `QueueLimit`. |
| `evariops.io.rings.continuations.inline`, `evariops.io.rings.continuations.handed_over` | How much of your code runs on the rings. Mostly handed over: continuations are long (fine), or the rings are saturated by them. |
| `evariops.io.rings.continuations.overruns` | Continuations that held a ring for more than 400 µs. A steady growth points at CPU-heavy or blocking code after an await: contained, but worth a look. |
| `evariops.io.rings.thread_pool.stalls` | The thread pool stopped starting work for 1 ms or more. Threads named `Evariops.IO continuations` in a dump mean it lasted 100 ms or more. |
| `evariops.io.rings.wait_timeouts` | Waits that ended on their one-second safety timeout with operations in flight. Should stay at 0. |

`RingPool.Backend` names the engine: `IoRing`, `io_uring (...)`, or `threads (io_uring unavailable: <why>)`.

## Checklist

- Await every operation; the analyzer catches the exceptions (`EVA1001`, `EVA1002`).
- Dispose leases promptly, and do not hold them across heavy work or other awaits.
- Heavy CPU work after an await is fine in the default mode, never inside `pool.Run`.
- Never mix buffered and unbuffered access to one file.
- Open loop? Set `QueueLimit`, and shed on `pool.Waiting`.
- Watch `evariops.io.rings.continuations.overruns`, `evariops.io.rings.thread_pool.stalls` and `evariops.io.rings.operations.waiting` in production.
- Linux containers: the default seccomp profiles of Docker, containerd and Podman block io_uring, and so does RHEL's
  `kernel.io_uring_disabled`. Evariops.IO.Rings then runs on worker threads (as many as the operations in flight, up
  to 8 per processor; idle for 20 s, they end). Log `RingPool.Backend` at startup, and allow `io_uring_setup`,
  `io_uring_enter` and `io_uring_register` to get the rings.
