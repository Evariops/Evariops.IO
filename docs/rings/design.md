# How Evariops.IO.Rings works

This page explains the design: what runs where, why each mechanism exists, and the measurements behind each
choice, including the ideas that were measured and dropped. Read [guide.md](guide.md) first if you want to use
the library rather than change it.

The measurements date from the decision they justify, on the machines of the time (Windows and Linux), and are not
kept up to date: the current figures are in [performance.md](performance.md), for Linux.

- [The problem](#the-problem)
- [The pieces](#the-pieces)
- [Where continuations run](#where-continuations-run)
- [No lock](#no-lock)
- [Single flows: direct calls](#single-flows-direct-calls)
- [Scans, writers and logs](#scans-writers-and-logs)
- [Lifetime, cancellation and failures](#lifetime-cancellation-and-failures)
- [Windows](#windows) · [Linux](#linux) · [macOS](#macos-a-compatibility-mode) · sockets: [kestrel.md](kestrel.md)
- [Defaults](#defaults) · [Measured and dropped](#measured-and-dropped)
- [How the code is checked](#how-the-code-is-checked)

## The problem

An I/O ring lets a program queue many operations in memory it shares with the kernel and submit them with one
system call; completions come back through a second queue. The submission side is cheap. The expensive part, in
.NET, is what happens after a completion: it is handed to the thread pool, and the code that awaited it resumes on
a worker. That is a thread hop per operation, plus a queue, plus a wake-up.

Resuming the awaiter directly on the thread that reaps completions removes the hop. It also means that any slow or
blocking continuation delays every other operation of that ring. Evariops.IO.Rings resolves that tension in two ways
([spec-ring-code.md](spec-ring-code.md)): a ring that serves many callers runs their code only while it is short, and
moves code that holds it to the thread pool, measured and named; code that wants to resume on a ring for good says so,
gets rings of its own, and answers for itself.

Most of the gain comes from that execution model, not from the I/O ring itself. A benchmark-only engine with the
same model on classic overlapped I/O and a private completion port gets within a few percent of the I/O ring on
Windows (1.075M against 1.063M random reads per second from 32 threads).

## The pieces

- **`RingPool`**: the executor. One dedicated thread per ring, one I/O ring per thread, for life. *Service rings*
  (by default one per logical processor, up to 32) carry the operations of ordinary code; with adaptive rings, each gets its
  thread when the load first needs it, two at the start (one serves, one watches it). *Code rings* host the code
  started with `pool.Run` and carry only its operations, created when `Run` first needs them, up to as many, and a spare
  one when requests of a server block them all ([kestrel.md](kestrel.md#where-a-request-runs)).
- **A ring's turn**: take the work posted by other threads, reap completions and resume their awaiters, submit
  everything built during the turn in one system call, then sleep if there is nothing left to do.
- **Operations** are pooled `IValueTaskSource` objects. A steady stream of awaits allocates nothing; tests check it.
  A ring keeps at most 64 x `Depth` of them: the operations a burst creates beyond go to the garbage collector,
  instead of a peak becoming the floor for the life of the pool.
- **Ring code's async methods** (`RingTask`, built by `RingMethodBuilder`): an async method that returns a `RingTask`
  completes its caller in line (the default builder completes through a task, whose continuations .NET never runs in line on a
  thread that has a synchronization context of its own: on a ring, a caller that awaits it without the context went to the
  thread pool), and takes its box from its thread's own stock, given back by the thread that reads its result, up to 256 a
  method and a ring, and 8 on another thread, for there may be hundreds of those. The runtime's pooled builder keeps one a thread and one a core: a ring that carries dozens of flows
  of a method allocated nearly every box (1.7 KB of the 4.2 KB an S3 GET allocated). The builder is named on the
  library's task type rather than on each method: runtime async (.NET 11, opt-in) leaves a method that returns a
  `ValueTask` to the runtime and ignores a builder named on it, and keeps the one of a `RingTask` or a `RingFlow`.
- **Ring alarms** (`RingAlarm`): a one-shot timer set on the calling thread's ring, run there at its time unless it was
  cancelled first, for the timers a request arms and nearly always drops (a hedge: one more read when the others are
  late). A binary heap by time that only the ring thread touches: each turn runs the alarms due, and a sleep ends at the
  next one's time at the latest (a sleep its alarm ended is no lost wake-up). Set again for later (`TrySetAgain`), it stays where it is, with
  its new time beside the one that gives it that place, and goes to its new one when it reaches the top: putting off a time that nearly never comes is two writes and the reading of a clock. Cancelled on the ring, an alarm leaves the
  heap at once; from another thread, an atomic state settles which of the cancellation and the ring wins, and the ring
  drops the alarm when it comes to it. The object store armed a `Task.Delay` and its cancellation source for each read of
  a part, and cancelled it: a task, a timer of the runtime whose thread was woken to re-arm it, and the cancellation,
  thrown, on the thread pool. Its GET of 1 MiB at 16 connections, with a ring alarm: 280 → 261–269 µs of CPU, 2.2
  context switches of the thread pool and the timer thread a GET → 0.02.
- **The inbox**: other threads post work to a ring through a lock-free stack, one atomic operation per post, and
  wake the ring if it sleeps. A ring takes the whole stack at once.
- **Lease buffers**: each ring owns a slab of buffers (32 x 64 KiB by default). `ReadAsync(offset, length)` reads
  into one of them and hands it out as an `IoLease`. The slab is allocated when the pool starts; physical pages are
  taken on first use, so an idle ring costs a sleeping thread and little memory. On Windows the slab counts against
  the commit limit from the start (64 MiB for 32 rings). A lease carries the generation of its buffer: disposed
  twice, or read after that, it throws instead of giving back, or showing, a buffer that another reader holds now.
- **What is lent** (`Lending`): a lease's buffer, or the memory of a scan's block, has its state in one word: whether it is lent, the count of its lendings,
  and how many operations have it pinned. It goes to another reader only once it was given back *and* no operation holds it: a write that nobody awaited
  kept its place, and wrote what the next reader had been given. A block that is still held when its scan moves on leaves the scan's window with its memory,
  which is freed as the last operation ends. The rooms that datagrams leave from are never lent at all: the application gives its bytes, or a function that writes them into a
  span, which the compiler lets nobody keep.
- **`RingFile`** opens files itself, always for asynchronous I/O, and never binds them to the thread pool's
  completion port.
- **Streams**: on Linux, a code ring also carries the sockets of [Evariops.IO.Rings.Kestrel](kestrel.md), in a table of
  their own: their operations end when the peer wants, perhaps never, and take neither a slot of the ring's depth nor a
  buffer of its slab. While a ring carries any, it handles at most eight batches of completions before the rest of its turn.
  The requests of these sockets run under a context of their own: they come back to their ring after an `await`, and one
  that blocks leaves the ring at work ([kestrel.md](kestrel.md#where-a-request-runs)).
- **Memory of the application** that a connection sends from, or receives into (`WriteLentAsync`, `ReadIntoAsync`): the call ends once the kernel has let go of it, whatever became of the connection. For a send, the
  connection's own wait is held back until the last piece has come home, so that no path can end it early. A receive is the ring's alone from when it begins: it copies what had come, ends the receive that fills its own
  buffers, has the kernel write the rest where it goes, and starts the other again. Whoever gives it up asks the ring. **Neither copies what it is given, whatever its length**: whoever calls them has chosen. What made short ones
  cost more than a copy is gone instead: all the pieces of a write are one description, that one call to the kernel takes; the handles that keep an array where it is are made once, and kept with the block that says where; a send
  that is alone in its batch leaves by a call of its own, since its writer waits for it; a reader that says where its bytes go has one receive at a time, so that none is cancelled for the next; and the kernel is told when
  the socket is known to be empty. To measure it, the bytes must not leave from the same place each time: where the kernel copies to a place that is 1 to 160 bytes further in its page than the source, AMD's Zen 4 takes up to
  sixteen times as long (`rep movsb`), which an application meets now and then (3.6 % of random places), and a benchmark always or never. A stream of .NET's (`Response.Body`, the connection of an `HttpClient`) does not say what comes next: what it writes is lent from where the connection sends at once (16 KiB), and
  below is written in the memory that is sent, to leave with what follows.
- **An operation that is to end**: the kernel does not find one that is between two tries, and says so. The engine knows which operations of a socket the kernel has, and asks again until that one has ended.
- **Three packages**: Evariops.IO.Rings has the rings, and files on them (`Files/`); Evariops.IO.Rings.Network has the network, and Evariops.IO.Rings.Kestrel gives its
  connections to ASP.NET Core. The files are not in a package of their own: a server that sends one reads it with a `RingFile`, so that nobody would do without that package,
  and the rings alone would have nothing to offer. They can still be told apart later, the rings in a package below this one, without a change for who uses it.
- **The public surface** holds what an application cannot do without: eighteen types. Options whose default was
  measured (resuming every caller on the rings, writer buffers and rings, scan chunk sizes, flush modes),
  and diagnostics are internal: the tests and the benchmark reach them, applications get the measured
  defaults. Counters are published as .NET metrics (meter `Evariops.IO.Rings`) rather than through a type of the library.

## Where continuations run

Three modes, one vocabulary (docs/rings/guide.md, "Where your code runs"): ordinary code resumed on the ring
(`ResumeMode.Ring`, the default), ordinary code resumed on the thread pool (`ResumeMode.ThreadPool`), and ring code
(`pool.Run`). Internally, *service rings* carry ordinary code and *code rings* host ring code; a ring is one or the
other, never both.

**Ring code** (started with `pool.Run`) always resumes on its code ring, inline, without a thread hop,
and its operations go straight into that ring. Its continuations never run in parallel with each other and keep their
thread. It must not block nor compute for long: when it does, it holds its ring, and only the code of that ring waits.
A held ring says so (below).

**Ordinary code, resumed on the ring** resumes on the service ring that completed its operation, inline, within a budget of 100 µs per turn
of the ring; beyond the budget, the rest of the turn goes to the thread pool's high-priority queue. Its next operation,
issued on the ring's thread, goes into that ring: a flow of short continuations stays on one ring and never crosses
threads. A flow that one of the penalties below sends to the thread pool keeps its ring too: its next operation goes
back there unless the ring is held or no longer active (beyond the budget, it goes to the round robin). Flows that
stay where they resume gather: a deep flow moves to the ring of the operation it awaits whenever that one comes last,
and 16 flows keeping 32 reads in flight each ended on two or three saturated rings of 32. A pool also starts with one
ring, where all those that are there first begin: the rings it then adds serve nobody until flows are sent to them. So a ring
that several flows crowd sends some of them to those that have room, at each regulation (20 ms, Linux): half of the operations
it has above the mean, each flow whole, which resumes where its operations went. It is crowded when it is half busy, as busy
as makes the pool add rings, or when it has twice the operations of the mean: what waits in the kernel takes no time
of its thread. The `Post` of
a context the awaiter captured is always made from the thread pool. What protects the other callers of a ring, from
the cheapest to the rarest case:

- **An overrun** (a continuation of more than 400 µs, four budgets: a preemption is not one) makes its ring hand
  everything over for a hundred times its length. A collection that stopped the ring meanwhile is not charged: an
  overrun that stays under 25 ms without the collector's pauses is forgiven, a longer one is charged without them.
  Nor are a compilation on the ring's thread (the first call of a method) and, on Linux, the time the thread waited
  for a processor (its schedstat run delay: preempted on an overloaded host, or stopped by a CPU quota until the next
  period): taken off strictly, a continuation whose remainder is under 400 µs is no overrun. Under a quota of two
  processors, 16 rings stopped for 40 to 81 ms by the quota marked as faulty a method that only loops. The kernel
  counts a wait once it has ended: for a ring that still waits, the time it did not run is taken off too. What remains
  under a quota is a ring that waits for a lock whose owner the quota has stopped. Windows has no such counter for a
  thread: there a preempted continuation still looks like its code.
- **A block** (more than 25 ms) puts the continuation's async method in a table every ring reads (`FaultyCode`: the
  type of its state machine box, nothing read from the code): every ring hands that method over for a hundred times
  the block, and keeps running the rest inline. Shorter overruns stay the ring's: under a healthy load, preemptions
  and compilations make overruns of 1 to 11 ms in the method every caller shares, and handed over everywhere they
  brought 256 callers on a fast device from 10M reads per second to 3.5M.
- **A debt** on a busy ring (more than 16 operations in flight or to submit): a continuation over the budget but short
  of an overrun makes its ring hand over for a hundred times its excess. On 4 rings of 17 flows, 4 flows computing
  150 to 400 µs after each read halved the others before.
- **A held service ring** (not waiting for work, no turn nor direct call for 25 ms) is seen by the ring that watches
  the others every 10 ms, reported (`OrdinaryCodeHeld`), and left out of the round robin until it moves again: a
  deadlock of ordinary code on its own ring loses its new callers instead of collecting them. The ring publishes the
  continuation it runs, so the report names it while the hold lasts, and says when a direct call (a device that does
  not answer) or the library itself holds the ring instead. A wake from a sleep counts as a turn, and the last look at
  the completions before a sleep runs as work: before both, an idle ring reported itself held after each sleep, and a
  hold that began in that last look was never seen. On Linux, the time the held ring's thread waited for a processor
  is taken off before it is reported.
  One ring looks at a time, and it gives the watch back before it reports: two that overlapped undid each other's work, and
  callers went to a deadlocked ring again for 25 ms at least. Whatever gives a service ring something to do leaves out those
  that are held: the round robin, a burst that adds a ring, a crowded ring that sends its flows away, a writer that takes its
  rings. When every ring looks held, as after a machine has stopped for a moment, callers go to the one that was seen at work
  last: one that a deadlock holds stopped before it.
- **The thread's state** (name, priority, background) is put back after each continuation, as the thread pool does:
  the runtime flags the change, the ring reads the flag.

**Ordinary code, resumed on the thread pool** (`ResumeMode.ThreadPool`, the strict isolation of the first version of
the contract): every continuation is handed to the thread pool, nothing a caller does can delay another, for a thread
hop per completion. Every operation goes through the I/O ring then: an asynchronous call never blocks its caller for
the I/O (the callers' own synchronous calls, removed on 10 December, see "Measured and dropped").

- A ring counts every continuation it hands to the thread pool and every start. When the pool starts nothing for
  **100 ms**, a library thread (`Evariops.IO continuations`) takes over what was bound for it, starting with what the
  rings of every pool handed over lately. At 10 ms it started for nothing under ordinary full load: pool workers can wait 10 to
  30 ms for a processor when the rings take them all.
- That thread sleeps while nothing comes, and whoever hands a continuation over wakes it. One more starts only when none
  sleeps and none has got on for 10 ms (blocked by the code it runs), or when one was busy for 60 % of 10 ms with batches of
  more than 25 µs; one per logical processor at most, and two on a machine of one, where only a blocked one calls another.
  At most one sleeps: another with nothing to run ends. The last one leaves once a probe shows the pool answers again, or after a
  second without a continuation.
- Until 29 December they polled for 2 ms, then ended: next to a starved pool, a read every 5 ms cost a thread and 44 % of a
  processor, and behind a blocked thread each continuation waited 100 ms (under 0.1 ms since). Sleeping is a trade, for fewer
  threads and less CPU per operation: about the same throughput with many flows, and about half of it with 16 flows that
  compute 10 µs after each read, on 3 threads instead of 13.
- While the probe of the last of these threads still waits for a pool worker, the pool is still starved: the next
  continuation handed over starts one at once. A flow on a device that answers in 5 ms paid 100 ms per operation
  before, each completion arriving after the thread had left.
- Ring threads and library threads start without the `ExecutionContext` of whoever created them, and with the stack
  of a thread-pool worker: code rings run callers' code. An awaiter that flows its context gets it wrapped around the
  continuation wherever that runs.
- A garbage collection that stops a ring in the middle of a piece of ring code is not held against that code, nor
  taken for a pool stall; nor are a compilation on the ring's thread and, on Linux, its waits for a processor.

Every handover to the thread pool goes through one place in the code, which is what lets the rings count handovers
and starts. A new kind of awaitable that queued to the pool directly would stop with a starved pool again.

What the handover costs, measured on Windows: nothing with 1 to 16 callers (their single operations are direct calls,
below); 30 % fewer reads with 256 callers (700K against 990K per second when continuations ran on the rings, and
1.05M for the same work on code rings); 39 % next to a thread pool busy with CPU work (355K, against 573K on code
rings and 54K for `RandomAccess.ReadAsync`). On Linux: 16 callers 180K against 215K, 256 callers 1.01M against 1.1M.
The handover itself is cheap; what costs is that the next operation must wake the ring that sleeps meanwhile.

**A held ring says so.** A code ring stamps the start of each piece of its code (a continuation it resumes, a body or
a callback posted to it) and clears it after: one clock read per piece, the end of one piece being the start of the
next in a turn (two reads cost 5 % on a null device; one is within the noise there, and invisible on real I/O). A
piece longer than 400 µs is counted when it returns; one longer than 25 ms is reported once, with the async method or
delegate it belongs to (event source `Evariops-IO-Rings`), while it lasts or when it ends. While it lasts, whoever
looks at the ring reports it: the other rings at their regulation, every 10 ms (an idle ring passes there at least
once a second), a thread that posts to it, the disposal of the pool. The library's own work inside a piece (opening a
ring's handle of a file, a direct call that completed) and the collector's pauses are not counted. `pool.Run` places
new code on a code ring that is not held, nor blocked by a request.

Before the code rings, ordinary code resumed on the ring that completed it while the ring had time for it (100 µs per
turn), and a continuation longer than 400 µs suspended that for 100 times its duration. That mode stays as an internal
option for measurements. It bounded the share of a ring's time bad code could take, not the time itself: one
continuation that slept held its ring for as long, and code started with `pool.Run` was not protected at all. A
takeover of the held ring by a spare thread was built and measured, and set aside (spec-ring-code.md says why).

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
pool that mode went from 32K to 495K reads/s. The default mode did not move. Group commit (since removed) at 256 committers gained 70 %.

A test reads the assembly's metadata and fails on any lock, monitor, blocking wait, concurrent collection, timer or
thread-blocking primitive. It cannot see protocol races, so each race found in the lock-free code is replayed by a
test that holds one thread inside the race window, and that test fails on the code before the fix. Two rules came
out of those races: decide a wake-up only after owning the flag that allows it, and never decide that something is
drained from counters read one after the other.

## Single flows: direct calls

A flow that issues one operation, then the next once the first result was read (a commit loop, a chain of dependent
lookups), gets nothing from an I/O ring: there is nothing to batch it with. Such operations run as synchronous calls on
a file handle of a ring. The thread is woken by the kernel inside the call, as a thread blocked in `WriteFile` would
be, instead of going through the ring and two wake-ups.

What it is worth, read right: at one and sixteen flows, most of the CPU the library saves against .NET comes from this
synchronous call on the thread that waits (Windows), or from gathering the flows on few rings (Linux): it measures what
.NET's asynchronous path costs, not the ring. On the ring's own path, at 256 flows on Windows, the saving is 8 %.

- **Code on a ring**: its ring makes the call on its thread, from the fifth such operation in a row. Durable 4 KiB
  commits from one writer went from 22.7K/s at a p50 of 43 µs to 25.0K/s at 33 µs, against 26.6K/s for the
  synchronous .NET API.
- **Ordinary code resumed on the ring** (`ResumeMode.Ring`, the default): the same, made by the service ring for a
  flow alone on it (nothing in flight, waiting or posted). The code that issued the operation resumes on that ring: it
  would wait for the operation in any case, and a chain of such calls is the ring serving that one flow.
- **`ResumeMode.ThreadPool`**: none. Every operation goes through the I/O ring, so that an asynchronous call never
  blocks its caller. Until 10 December the caller made the call on its own thread ("Measured and dropped").
- Operations issued together stay concurrent: an operation issued while a direct result waits to be read goes
  through the ring. A call longer than 1 ms sends the ring back to the I/O ring for a second, and so does a device
  found that slow before the first direct call (the fastest of the operations timed through the I/O ring). A ring that
  carries several connections makes none: what the others wrote would wait for the device. A direct
  call cannot be cancelled: operations whose token can be cancelled never run as direct calls. A file without a
  position (a pipe, a FIFO) never does: its reads are not positional.

## Scans, writers and logs

- **Scans** keep their own memory, not the lease buffers, so a pool sized for small random reads still scans at full
  speed. The read-ahead follows the consumer: one 128 KiB request at first, then one more request in flight and
  requests twice as large each time the consumer waits (up to 4 x 4 MiB). A fast consumer reaches the device's
  ceiling at 56 µs of CPU per MiB; a slow one keeps 256 KiB in flight. A range of at most 1 MiB is read in one
  request: a small file read whole took five requests in sequence before (1 MiB files, 1 caller: 2.1K to 2.6K files
  per second). Scan windows are cached: those that have just served, and 40 MiB at most once they have not for a
  second.
- **`RingWriter`** writes behind in 1 MiB buffers spread over 2 rings. On Windows, BitLocker encrypts on the
  submitting thread, which makes a single ring the bottleneck of a fast device (1, 2 and 4 rings: 9.6, 11.0 and
  11.7 GB/s).
- **Shared flushes** (Windows): a flush issued while another flush of the same file runs waits for the next one,
  which serves every flush that waited. NTFS serializes concurrent flushes: committers doing write + flush went
  from 7.0K to 9.7K commits/s with 16 of them, from 11.7K to 37K with 64. On Linux, XFS already merges concurrent fsyncs, and sharing halved the throughput, so
  it is off there.

## Lifetime, cancellation and failures

- **Cancellation** is the same on every engine. A ring watches each token once, whatever the number of its
  operations that carry it. When it is cancelled, an operation still waiting in the ring (for a slot or a buffer)
  ends at once; one in the kernel is cancelled if its transfer has not started (on the fallback engine, if no worker
  has taken it), and otherwise completes with its result. At most 8 cancellations are in flight per ring; the others
  wait for their turn.
- **Disposal** is bounded. A stopping ring lets its operations end for a second, then cancels those in the kernel and
  fails those still waiting, with `ObjectDisposedException`: a device that does not answer cannot hold it. Operations
  issued on a disposed pool or file are refused at once. A file counts its operations and closes its handles when the
  last one has ended, so an operation built and not yet submitted never lands on a handle reused by another file.
- **Leases outlive their pool**: the slab of a stopped ring is freed when its last lease is disposed.
- **Wake-ups after the end**: a thread about to wake a ring holds a reference on what it signals (the event on
  Windows, the eventfd of io_uring, the futex word of the fallback engine); the last one out closes it.
- **A pool that cannot start** leaks nothing: the rings created before a failure release their kernel rings, events
  and slabs, and when a ring's thread cannot start, the rings started stop.
- **An exception that escapes a ring thread** ends the process, as one that escapes a work item of the thread pool
  does: a broken invariant of the library, a system call that failed in a way the ring cannot handle (attaching its
  engine to its thread included: the pool's constructor does not wait for its threads), or the caller's code (a
  delegate posted to the ring's `SynchronizationContext` that throws). It goes up wrapped in an exception that names
  the pool, the ring and its state, and the event `RingFailed` says the same to a listener of the process just before
  (measured: an EventPipe session outside the process loses it with the process). Keeping the process alive with a
  dead ring (its operations failed, the others going on) was weighed and set aside: after a broken invariant the
  ring's state is doubtful; the kernel may still hold its memory (registered buffers, operations in flight); a ring
  created with `SINGLE_ISSUER` can only be driven by its thread; every flow, writer, scan or piece of ring code bound to
  it would wait for ever, which is a deadlock reported as such; and .NET makes the same choice for the thread pool. The
  one case worth revisiting, if it is ever observed: a kernel ring that fails while the ring's own state is sound,
  which could stop the ring as `DisposeAsync` does.

## Windows

- **I/O ring version**: Evariops.IO.Rings needs version 4 (Windows 11 24H2, Windows Server 2025), so that reads, writes,
  flushes and scatter/gather are always available. Every earlier Windows 11 release is out of servicing. Rings are
  created at version 4, not at the highest version the system offers: a later one may change what its callers see.
- **Handles**: a handle opened without `FILE_FLAG_OVERLAPPED` serializes the ring (13K reads/s at any depth,
  against 117K). `RingFile` always opens overlapped handles with `CreateFileW`.
- **One file object per ring**: writes through one file object serialize in the kernel (8 rings: 235K against
  338K writes/s). Each ring reopens the file for itself when the share mode allows it, which is why files opened
  for writing default to `FileShare.ReadWrite`. A file earns it by its rate, whatever its access: 256 operations
  within 10 ms. A small file costs one open (100 writes from the thread pool over 8 rings cost 16 handles before),
  and many files each used a little share their own handle: after a count of 256 operations, 2,048 files on 32 rings
  held 80,000 handles and read 21 % slower (written at random: 22 % slower, 40 % more CPU per write). The handles of
  direct calls keep the count: a flow alone on its ring is slower than that rate until its direct calls start. On
  Linux the same rule decides which files a ring registers in its table (1,024 places).
- **Completion event**: the ring's completion event is manual-reset and stays signaled while the ring works, so
  completions skip the kernel's event lock; the ring resets it before sleeping and looks at the queue once more.
  A busy ring spends 9 % less CPU per read. A sleep ends after a second at most, as on Linux: a lost wake-up costs a
  second and shows in `wait_timeouts`.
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
  x64 and arm64 only: the io_uring calls have the same numbers everywhere, but futex and `O_DIRECT` do not. arm64 runs the test
  suite in CI, and has not been measured.
- **Setup**: `SINGLE_ISSUER | DEFER_TASKRUN`, plus `NO_SQARRAY` when the kernel has it. Completions are posted only
  when the ring thread asks for them, in batches, on its own processor. The cooperative and interrupt-driven modes
  measured the same in a VM.
- **A code ring submits while it fetches completions.** With `DEFER_TASKRUN` the kernel holds a ring's completions
  until its thread asks; the ring asks between its continuations, and as long as completions keep coming it does not
  sleep, where it submits. A deep flow's new operations waited there while the device ran dry: one flow with 32 writes
  in flight on a Samsung 9100 PRO (bare metal) did 519K writes/s, fio with batches 750K. A code ring now submits in that
  same call once 16 operations or more wait and the device holds no more of its operations than that: 631K, at the
  same CPU per write. Reads gain 1 %, and 256 flows nothing; unconditionally, 256 writers paid 17 % more CPU for it.
  Service rings do not: a submission between their continuations eats the turn's inline budget.
- **Only ring threads submit.** io_uring runs a request's completion work on the thread that submitted it and
  cancels a thread's requests when that thread exits, so callers on the thread pool always go through the inbox.
- **Waking a ring**: other threads write to an eventfd watched by a multishot poll that stays in the ring. The ring
  submits what it built in the same system call as it sleeps, and its descriptor is registered with its thread.
  Waits end after a second at most, so a lost wake-up costs a second, not a hung ring (Linux 7.2 and 7.3 lost
  wake-ups with `DEFER_TASKRUN` before their fixes).
- **Adaptive rings**: outside callers are routed to as many rings as the load needs (two operations per active ring,
  twice as many when the active rings are half busy or when operations wait for them, every ring while the ring threads wait for processors; adjusted
  every 20 ms), so that a light load does not wake every ring. A ring that waits sleeps (see [below](#sleeping-or-looking-for-work)). 16 callers
  of an NVMe drive read 411K blocks per second from eight rings, as the kernel's own tool on io_uring does, for 4.0 µs of CPU each. On Windows light load is already served by direct
  calls, and this brought nothing, so it is off there.
- **Registered buffers**: each ring registers a table with the kernel when it starts: places for its slab, filled when
  it lends its first buffer (an application that reads only into its own memory pins no slab, and keeps the
  locked-memory limit for its own blocks), then 1,024 places for caller memory. A `RingMemory` takes a place on a ring the first time one of its operations starts there once it has been used
  already (its very first operation is a plain one: a block used once, a read's own buffer, would cost two system calls,
  its registration and its removal, for the pinning of one operation's pages; each GET of the object store paid them,
  0.35 µs, and as much again once the locked-memory limit refused it), and frees it when disposed; reads and writes into registered memory are `READ_FIXED` and `WRITE_FIXED`, whose pages are not
  pinned again for each operation (+29 % for leased reads, +24 % into a `RingMemory`, on a device that answers at
  once). A refusal (locked memory) leaves that ring as it was. The Windows rings register their slab too (+3 to +4 %
  on the NVMe); caller memory is not registered there, where a registration replaces the whole set.
- **`O_NOATIME`** on the unbuffered files the caller owns, as fio does: +5 to +6 % on a fast device.
- **One descriptor per file**, shared by the rings: a descriptor per ring measured no faster.
- **Priority**: .NET does not apply `Thread.Priority` on Linux, so ring threads set their own nice value (-5 for
  above normal; silently refused without `CAP_SYS_NICE`).
- **Writes that extend a file** cannot be issued without blocking: the kernel hands them to a worker thread.
  `RingWriter` extends a growing file ahead of its writes and sets the exact length at the end (new 512 MiB files:
  10.6 to 11.1 GB/s against 6.7; punts to a worker from 1.00 to 0.11 per write, +31 to +83 % throughput). `TrySetValidLength` writes zeroed extents so that later write-through writes are
  single FUA writes.
- **Errors** keep their Windows HRESULTs where the library gives them a meaning (end of file, cancellation); other
  `errno` values arrive as `0xA000xxxx` with the Linux message.
- **Without io_uring** (a sysctl, a seccomp profile, an old kernel, a low `RLIMIT_MEMLOCK`, or
  `EVARIOPS_IO_RINGS_DISABLEIOURING=1`) the same rings run their operations as blocking calls on shared worker threads. Everything
  works, at the speed of .NET's own file I/O. Workers start as operations need them, up to 8 per processor (32 to
  512), and end after 20 s idle. A pool whose rings cannot all have io_uring (the locked-memory limit reached on the
  way) runs every ring on worker threads, rather than letting the slowest ring set the pace of the round robin. A
  refusal that may pass (no locked memory or descriptor left right now) is not kept: the next pool asks again.
  A code ring is created later, when it is first needed, and may be refused what the others had: that one alone runs on worker
  threads. It carries no socket, which only io_uring can. Kestrel's connections go to the rings that carry them, and to its own
  sockets when the first code ring is refused. The log says so in both cases.

## macOS: a compatibility mode

macOS is not a target. It has no I/O ring, and the library does not imitate one: the rings run on the worker threads that
serve Linux without io_uring, so that a program built on the library can be developed and tested on a Mac as it is. Nothing
is tuned for it, CI does not run on it, and its performance is not an aim. Apple silicon only, from macOS 14.4. What
differs from Linux is in `Interop/MacOS.cs`, and `Interop/Posix.cs` chooses between the two:

- **Variadic calls**: Apple silicon passes the variadic arguments of `open` and `fcntl` on the stack, not in registers as
  Linux and x64 do. Bound as on Linux, `open` gave a new file whatever permissions the stack held.
- **Without the cache**: `F_NOCACHE` on the descriptor stands for `O_DIRECT`. It asks for no alignment; the library keeps
  its own (4,096 bytes), so that code written on a Mac does not fail elsewhere.
- **Durability**: `fsync` leaves the data in the drive's cache (20 µs, against 3 ms for a flush that empties it, on an M4
  Pro). Flushes are `F_FULLFSYNC`. There is no `RWF_DSYNC`: a write-through write is a write and that flush, on a worker thread,
  never on the ring's own. Flushes of a file issued while one runs share the next one, as on Windows.
- **Waiting**: `os_sync_wait_on_address`, the public counterpart of the futex, exists from macOS 14.4: hence that version.
- **Errors**: some `errno` values have other numbers than Linux's (`EAGAIN`, `ECANCELED`, `EDQUOT`).
- **Kestrel** keeps its own sockets, as on Windows.

## Sleeping or looking for work

A ring with nothing to do sleeps in the kernel and uses no processor. That is the default, and the rule the rest of the design
follows. An application that would rather spend its processors than wait asks for it with `RingPoolOptions.MaxPerformance`
(Linux): a ring then looks for work before it sleeps, for about twice as long as work usually takes to come and 50 µs at
most, and not at all where it usually takes longer. While it looks, whoever posts to it makes no system call, and the
time it spends so does not count as work for the adaptive rings.

What it changes, Kestrel over the loopback, medians of two to four rounds on a quiet machine. With 16 processors for the server
and 16 for the load:

| Load | Requests/s | p50 | CPU per request |
|---|---|---|---|
| 1 connection | 55.6K → 63.5K | 17 → 15 µs | 6.8 → 13.0 µs |
| 8 connections | 404K → 460K | 18 → 16 µs | 7.4 → 14.5 µs |
| 64 connections, saturated | 1.02M → 1.02M | 49 → 36 µs | 7.0 → 12.0 µs |
| 1,000 connections, saturated | 1.04M → 1.02M | 468 → 456 µs | 6.3 → 9.1 µs |
| 64 connections, 100K requests/s in all | the same | 20 → 16 µs | 8.0 → 33.0 µs |

With 2 processors for the server, whose rings leave them to the other threads as soon as those want them:

| Load | Requests/s | p50 | CPU per request |
|---|---|---|---|
| 1 connection | 72.4K → 83.7K | 12 → 11 µs | 5.7 → 10.3 µs |
| 8 connections | 255K → 258K | 30 → 30 µs | 4.1 → 5.4 µs |
| 64 connections, saturated | 358K → 370K | 41 → 40 µs | 3.5 → 3.9 µs |
| 64 SignalR connections | 208K → 209K | 223 → 228 µs | 6.4 → 6.6 µs |

So it buys latency where few operations are in progress at once, a few microseconds each time, which a real network hides; and
little once the rings always have work. The price is highest in between: at 100K requests/s on 16 rings, each one looks for most of
its time, and a request costs four times the CPU. The threads that stand in for a starved thread pool sleep in both modes.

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
| Ring thread scheduler slice (Linux) | 200 µs | Needs no privilege, unlike the priority: a ring woken by a completion preempts a busy thread. Bare metal, ordinary user: next to a busy thread pool 754K → 1.03M reads/s at 30 instead of 42 µs of CPU per read; 256 flows next to two busy loops per processor 1.02M → 1.57M (a thread per flow: 1.50M). 100 µs: 2 % more there, 30 % more CPU per read with work after each read. No change on an idle machine nor under a CPU quota. One loss: 256 writers resumed on the thread pool, which keep 26 processors busy, 1.92M → 1.48M writes/s (0.5 ms: 1.78M, 1 ms: 1.84M); in that mode a busy thread pool 67K → 218K reads/s (0.5 ms: 123K). |
| Routing of outside callers | Round robin | Binding a caller's thread to a ring loads rings unequally (157K against 53K completions on two rings): round robin had 1.7 to 3.7 times the throughput. |
| Share mode of a written file | `ReadWrite` | Lets each ring have its own file object: 484K against 237K writes/s from 256 writers. |
| Scan read-ahead | Adaptive, 128 KiB to 4 x 4 MiB | Fast consumers get large requests, slow ones keep memory low: a fast consumer pays 60 µs of CPU per MiB with the large chunks against 150 with 256 KiB ones; a slow one keeps a quarter of a megabyte. |
| Scatter reads (`ReadScatterAsync`) | One request for contiguous pages into separate buffers | 16 pages read 8 times faster than 16 separate reads, at a sixth of the CPU per page, without the copy of one large read. |
| `RingWriter` rings | 2 | See above: one ring is the bottleneck on Windows. |
| `FlushAsync` | FlushFileBuffers on Windows, fdatasync on Linux | Write + flush commits on XFS: fdatasync made 4 to 8 % more than fsync, for 8 to 10 % less CPU and half the p99. On NTFS the minimal-metadata flush made 7 % more with 64 committers and the same with 1 or 16, and FlushFileBuffers works on every file system. A data-only flush (`FILE_FLUSH_DATA`) does not empty the drive's cache: ten times the commits, and not durable. |
| `QueueLimit` | None | The right bound is the latency the application accepts. Without one, 100,000 waiting callers cost about 20 MB and no throughput, and each waits about 100 ms. |
| `Resume` | `ResumeMode.Ring` | Short code after an await runs without a thread hop. `ResumeMode.ThreadPool` pays one per completion: 29 % fewer reads at 256 callers on Windows (NVMe), 14 to 18 % on Linux, about 40 % at 16 callers on a device that answers at once. |

## Measured and dropped

| Idea | Result |
|---|---|
| Registering lease buffers with the kernel | No measurable gain, and every page pinned up front. |
| `IORING_CREATE_SKIP_BUILDER_PARAM_CHECKS`, `FILE_SKIP_SET_EVENT_ON_HANDLE` | No measurable gain. |
| Sleeping in the ring until a batch of completions is ready | No gain on Windows; on Linux (`min_wait`) no gain either. |
| A saturated ring spreading its flows through the round robin (every operation its ordinary code issues for 20 ms) | Each flow it held landed on a ring at random: 16 deep flows on 12 to 15 rings, from 1.91M to 2.30M reads/s (median 1.97M against 1.86M), and each read gained cost 7 times a read. One flow at a time, to the idlest ring, kept. |
| Keeping ring threads off the processors that take the drive's interrupts (an affinity mask) | One deep flow, bare metal: 515K → 528K reads/s; only the three processors whose queue interrupts another core give 543K, which no rule found elsewhere would give; one CCD (its own L3): 507K. 16 flows: within the noise, for up to 15 % more CPU per read. And a pinned thread waits behind whatever else holds its processor. |
| Pinning each ring thread to a core | 4.5 % slower with 16 rings. |
| Routing callers per thread or per processor | Half the throughput of round robin. |
| A descriptor per ring on Linux | No faster than one shared descriptor. |
| Waking a Linux ring with a `MSG_RING` completion instead of an eventfd | Measured equal. |
| Callers submitting into a sleeping ring | Faster at light load, but it is a lock: removed. |
| Adaptive rings and spin on Windows | Nothing gained: direct calls already serve light load. |
| Spinning before sleeping, whatever the ring has in flight | Dependent reads went from p50/p99 63/97 µs to 54/73 µs, at three times the CPU per read of the default (which runs them as direct calls). Removed, with its benchmark cases. |
| Switches for each Linux mechanism (submitting in the call that sleeps, the one-second wait, the multishot wake-up, the registered ring descriptor) | Each one measured against its absence, then fixed: the switches made sixteen configurations of which one runs. Removed. |
| Submitting in the middle of a batch of completions | Lower p50, higher p99: it only redistributes latency between callers. |
| A spare thread that takes over a ring whose thread is held by the code it resumed | It works (good consumers next to bad ones: 1.1K to 300K reads/s), but it repairs instead of preventing, grew to some fifteen mechanisms, needs rings that change thread (no `SINGLE_ISSUER`, no `DEFER_TASKRUN`), and cannot tell a held thread from one waiting for a processor. Replaced by the code rings (spec-ring-code.md). |
| Handing continuations over in batches (a relay item per ring) | 256 callers: 700K reads/s with and without it. The pool's queue was not the cost. |
| A service ring that spins on its inbox after handing continuations over | Nothing with 1 and 16 callers (the next operation comes back after more than 30 µs: a pool worker must wake), 7 % fewer reads with 256. |
| Posting to a sleeping ring with operations in flight without waking it (its next completion does) | +15 % with 256 callers on Windows, but an operation posted behind a long flush would wait for it: Windows has no wait short enough to bound it. |
| Deciding a caller's direct calls by the operations its thread issued | The thread pool runs many flows on one thread: their operations broke every run (16 callers: no direct call). |
| Spilling a loaded ring's next operation to an idle ring (Windows) | One flow at queue depth 32: 136K → 216K reads/s for 1.1 → 6.2 cores. Each read gained cost 64 µs of CPU, 7.6 times a normal read. Removed (spec-ring-code.md). |
| Polling the completion of a ring's direct call (Windows) | 58.9 → 54.8 µs per read at queue depth 1, for 0.35 → 0.8 core while the flow waits. Removed. |
| Spinning before sleeping with operations in flight (Linux, adaptive spin) | Default until 6 December, an option since 29 December ([above](#sleeping-or-looking-for-work)): +22 % reads at 16 callers on the 50 µs bed for twice the CPU per read, nothing on a device that answers at once. Off: a ring that waits does not use a processor. |
| Keeping a caller thread's burst of submissions on one ring (ordinary code, 50 µs window) | 16 flows with 32 reads in flight each: ×2.6 to ×3.4 on Linux (each flow on one ring, as `pool.Run` does). 16 callers with one read each on the device without latency: 8.3M → 3.6M reads/s, a thread-pool worker runs several of them in one burst and they all landed on one ring. No window separates the two. Not kept: deep ordinary flows are a documented limit (guide.md). |
| Stopping the callers' direct calls (`ResumeMode.ThreadPool`) for a second when the thread pool stalls | The defect it answers, found by the final benchmarks: at 256 callers the callers' synchronous calls block the pool's workers, their rings go idle, which invites more of them; one pass in three ran 95 % of its reads as direct calls, 128K reads/s instead of 620K (Windows), and 256 flows computing 1 ms after each read read 20K instead of 29K with a p99 of 143 ms. Stopped at the first late start (1 ms): fixed on Windows (29.5K, p99 14.5 ms), but 16 callers on a device without latency fell from 4.9M to 0.85M reads/s, a pool kept busy by fast direct calls being late, not blocked. Stopped at a starvation (100 ms): no longer fixed (3 passes in 5 still collapsed). Not kept; the callers' direct calls themselves were removed on 10 December (next row). |
| Direct calls of the caller (`ResumeMode.ThreadPool`): a solo operation's synchronous call made on the caller's own thread when its ring was idle | One flow: 11.8K reads/s at 20 µs of CPU per read, against 10.0K at 59 µs without; 27.3K durable commits/s against 17.6K. Removed on 10 December: an asynchronous call returned only once the I/O was over, so code that issued a write under a lock held the lock for the whole write (a journal under a lock, 16 writers: 22,866 commits/s instead of 164,947, waits of 0.7 s; Linux 10,806 instead of 91,244), and with hundreds of callers these calls blocked the thread pool's workers and fed on each other. |
| Group commit (`RingLog`, internal): concurrent records sharing write-through writes, 16 in flight, batches of 64 KiB | 256 committers: 1.36M commits/s at 10 µs of CPU each, against 545K for the best .NET code. Removed on 10 December: a record was acknowledged once its own batch was durable, before an earlier batch could be (a replay that stops at the first hole would lose it), and the first consumer wrote its own journal on plain write-through writes (1.0 to 1.5M commits/s at 128 writers, `w.journal`). |
| An outside caller whose round-robin ring is behind sent to the next ring when fewer operations wait there | 100,000 flows, Windows, 32 rings: the worst ring's backlog fell (3,591 operations against 9,772 and 14,660), throughput at 256 flows unchanged; but flows still went seconds without a read (one run in three, against two), because the dominant cause is elsewhere: the async method every flow shares, handed to the thread pool for 100 times a long hold, and a pool that falls behind (54,000 to 94,000 continuations pending). The threshold set beforehand (p99 at most twice the mean cycle) was not reached. |
| A batch across files: reads in several files issued together kept on one ring (one submission, one wake-up) | The bound, measured before any API: a page of 30 reads in 30 of 2,048 files (and 32 reads in 8 files), 128 callers, 16 rings, each request starting on the thread pool. Spread over the rings, the rings already submit 15 to 28 operations per call; kept on one ring: 8 % less CPU per read on Linux, none on Windows, 3 to 15 % more throughput, and a p99 three times longer (the ring that takes a page holds it all). The threshold set beforehand was 15 % less CPU: not reached. Fewer rings serve the same purpose (guide.md). |
| Cloning a ring's table of registered buffers into the others (Linux 6.13), so that a block used by every ring is pinned once | The kernel refuses it between our rings (`EEXIST`): a ring set up with `SINGLE_ISSUER` lends its table only to its own thread. A ring kept aside for the table, without that flag, would do it: a mechanism more, for a gain seen only under a tight locked-memory limit. |
| A function that the ring calls at each completion and that issues the next read itself (pointer chasing without an await) | The bound, measured before any API with an internal prototype (cases `chase.`): chains of dependent reads against the same chains awaited in ring code, Linux. On the 50 µs device, +1 to +3 % reads and the same CPU per read at 1, 16 and 256 chains; on the device without latency, the same at 1 chain, +5 % at 16, +15 % and 13 % less CPU per read at 256. The threshold set beforehand was 10 % on the 50 µs device: not reached. Resuming an await on the ring is already that short (see above). |
| Not counting, for ring growth, the continuations handed over during an overrun's backoff (Linux) | 16 flows computing 500 µs after each read: +2 % (noise), the active rings fell from 16 to 1 and the reads still came back through a ring. The loss against .NET there is the thread hops, not the ring count. |

The rows below were measured on 23 December on 4 virtual processors: two builds in one process, a window each in turn, 12
to 14 processes, the order of the builds changed from one to the next, 95 % intervals. Without that change of order, two
copies of the same build differed by 6 %, with an interval that left zero out.

| Idea | Result |
|---|---|
| One clock read for up to 16 short continuations | 32 flows of ring code: 3.7 % less CPU per read from the page cache (from -6.2 to -1.3), nothing certain on a null device (-2.3 %, from -13.4 to +10.2). For that, an overrun shorter than a tick of the coarse clock (4 ms) is charged to a neighbour, and a turn may pass its inline budget by as much: the bound on what a caller waits for the others was worth more. |
| Not pinning a `RingMemory`, whose memory is native, in single operations and scatter/gather | Nothing (-0.8 %, from -6.2 to +5.0; 32 pages at once -3.6 %, from -8.8 to +1.9): `Pin` on it is already a few instructions. |
| Regulating a ring at most once a millisecond | Nothing (-0.7 %, from -5.0 to +3.9). |
| Resetting only the fields of an operation that its kind used | Nothing (-0.6 %, from -6.0 to +5.2). |
| The two ends of a `ReadManyAsync` sequence on cache lines of their own | Nothing at 4 flows, 10 % more CPU per block at 16 (from +4.9 to +15.8): 256 bytes more per enumeration. |
| The fallback engine's count of waiting workers next to its state word, off the line of its static fields | Nothing (+3.4 %, from -8.9 to +17.4). |
| Keeping a thread's `schedstat` open rather than opening it at each sample | 0.2 instead of 1.1 µs, 100 times a second: a ten-thousandth of a processor, for a descriptor per ring. |

## Every mechanism, and why it is there

A list to keep the design in view: each one is justified by a measurement, and each one is the smallest answer found.

| Mechanism | System | Constants | Measured reason |
|---|---|---|---|
| Inline budget per turn (ordinary code) | both | 100 µs | Short continuations without a thread hop: 1.01M against 725K reads/s at 256 callers (Windows). |
| Overrun backoff by ring | both | 4 budgets, 100 times the duration | A preemption is not an overrun; an overrun costs about 1 % of the ring. |
| Credit of the streams' code | Linux | 10 ms, given back at a hundredth of the time | One hold in a while is seldom the code's (a collection met by an allocation: 5 ms; a host that takes the processor: 1 ms), and sent every connection of the ring away for 0.04 to 0.5 s: 14 to 18 % of the time with JSON or TLS. The p99 of TLS: 2.4 → 0.6 ms (4 processors, no pacing by TCP). |
| Faulty method on every ring | both | 25 ms, 16 entries | Blocking code no longer hits each ring in turn: 186 → 2.1 slow reads/s (Windows, 32 rings). |
| Debt on a dense ring | both | 16 operations, 100 times the excess | 4 dense rings with 150 to 400 µs continuations: ×2.2 on Linux, +14 % on Windows; no cost under a healthy load. |
| A flow handed over by a penalty keeps its ring | both | — (not a held or inactive ring; beyond the budget: round robin) | Under a quota of two processors, 256 flows read 0.82M to 1.54M blocks/s from one run to the next: one debt at the start sent the flows of one ring to the other for good. Kept: 1.51M to 1.53M in every run. Kept after the budget too: 128 callers on 16 rings −3 %, 16 flows a third more CPU per read; penalties only: no change elsewhere. |
| Garbage collections not charged | both | 25 ms | A collection is not code that held a ring (650K → 921K reads/s with frequent collections). Under 25 ms once the pauses are taken off, forgiven; beyond, charged without them, so that a long hold that met a collection is still counted and named. |
| Compilations and waits for a processor not charged | both (waits: Linux) | — (run delay sampled every 10 ms, and read again when a hold is long) | Under a CPU quota of two processors, 16 rings had holds of 40 to 81 ms in a method that only loops, past the 25 ms that mark a method faulty. Taken off strictly: a small wait from a wake-up does not forgive a real overrun. |
| Watch and routing around a held service ring | both | 10 ms watch, 25 ms hold, the collector's pauses (and on Linux the thread's waits for a processor) not counted | A deadlock of ordinary code stays on its ring (0 good consumers stuck, against 41 of 64). The watch used to skip its turn after any collection: under frequent collections it never ran, and a ring held for 5 s went unreported. |
| Thread-pool starvation detection and drainers | both | 1 ms, 100 ms; one more drainer after 10 ms without progress, or 60 % of 10 ms busy with batches over 25 µs; asleep for 1 s at most | I/O keeps going when the thread pool starts nothing, for as few threads as serve. |
| Threads of the service rings started by the load | Linux (adaptive rings) | one more than the active rings, which watches them | On 32 processors, a server whose connections live on code rings kept 32 threads that never served. The one that watches takes no callers: every active ring may be held at once by code that waits for another. |
| Reset of the ring thread's state | both | — | What ordinary code changes on the thread does not reach the next caller. |
| Direct call of a solo flow (ring) | both | 4 operations in a row, 1 ms, 1 s | The shortest path for dependent reads. |
| Adaptive rings | Linux | 2 operations per ring, 50 %, 20 ms; at once when a ring has as many operations that wait as it gives to the kernel (64) | With 8 operations per ring, 16 callers of a device in memory that answers in 50 µs had the throughput of 16 rings for a fifth of the CPU, but on an NVMe drive they wait for each other's turn: 350K reads/s and 1.04M writes/s, against 411K and 1.07M with 2 (fio on io_uring: 412K and 1.10M), 2.5 → 4.0 and 4.5 → 4.6 µs of CPU each (a synchronous thread per caller: 4.5 and 5.1). Nothing gained on Windows. Growth at 60 % busy rather than 75 %: 16 flows computing 50 µs after each read no longer share rings (95K → 110K reads/s, .NET 108K to 112K). A burst has more rings at once: of 100,000 reads that begin together in a quiet pool, the last waits for 0.14 to 0.29 s, and not 1.3 to 1.5. At 50 %: 16 writers on a bare-metal NVMe drive 0.95M → 1.05M writes/s, 3.7 → 4.4 µs each (.NET 1.14M, 5.0 µs). |
| Busy from the threads' CPU time | Linux | per 20 ms | io_uring submits and completes in the call that sleeps: 16 callers 2.5M → 7.0M on a fast device. |
| Contention from the run delay | Linux | 10 ms sample, 10 % of the ring threads' busy time spent waiting for a processor and 2 µs of wait each time one got a processor, 1 s | A contended machine gets every ring. Bare metal (32 processors), share of CPU time and wait per processor obtained: 0.2 to 4 % and 0.01 to 0.3 µs on an idle machine from 16 to 256 flows; 41 % and 34 µs with an application that fills the processors, 69 % and 8 µs next to 256 writers resumed on the thread pool, 2.2 times and 12 µs next to a busy thread pool, 3.4 times and 49 µs next to busy loops. The share alone took 16 flows spread on 16 rings for contention (8 %, 0.3 µs each: short waits are a large part of a few µs of work per wake-up) and gave them every ring in 7 runs of 66 on an idle machine, for up to 5.5 instead of 3.0 µs of CPU per read (none in 36 since). The count of preemptions used before (rate 2 per ring and 20 ms) took ring threads preempting one another for microseconds (4 to 11 times per 20 ms with 200 µs slices) for contention, and kept every ring active: 256 flows 5 to 6 % more CPU per read; 16 writers 1.08M instead of 0.98M writes/s, each write gained costing 4.8 times a write. Under busy loops and under a quota both see contention. |
| Sending the flows of a crowded ring to others | Linux | 50 % busy and 64 flow switches per 20 ms, or twice the operations of the mean and more than 2; to rings under 50 % and less than half as busy, or that have fewer operations than the mean and are no busier; half of the operations above the mean; when contended, by the operations alone | Bare-metal NVMe, a pool that starts with one ring. One flow per ring and period, from rings 90 % busy only, left most flows on the first ring: 256 readers 1.64M–1.80M → 2.33M reads/s (the drive's ceiling), 16 writers 0.48M → 1.05M, 256 committers 93K → 194K (the kernel gives each ring 16 threads for durable writes), 100,000 readers, the slowest hundredth of the reads: 0.56–0.76 s → 0.09 s. 16 flows keeping 32 reads in flight each: 2.31M, as ring code. |
| Shared flushes | Windows | — | NTFS serializes concurrent flushes: 16 committers 7.0K → 9.7K/s, 256: 10.4K → 126K/s. |
| Early submission | both | half the depth | 32 and 128 measured the same, 4 costs 4 %. |
| Submission while fetching completions (code rings) | Linux | 16 operations, no more in the device than wait | One flow with 32 writes in flight, bare-metal NVMe: 519K → 631K writes/s at the same CPU; 256 writers unchanged. |
| One-second sleep | both | 1 s | A lost wake-up costs a second, not a hung ring; it also lets an idle ring watch the others. |
| Rings sent apart | Linux, rings with connections | 0.2 ms behind another ring, seen every 4 turns (16 where the processor's number takes a system call) | Two processors, all busy. SignalR, 16 connections: p99 4.1 → 2.5 ms, 64 connections: 4.4 → 2.7; responses that go through the thread pool twice or five times: 4.5 → 3.5 and 4.6 → 4.0. The median is 4 to 18 % longer, the rate the same or better. Nothing where requests stay on their ring. With another program that keeps one of the two busy: p99 the same, median 11 % shorter, 13 % more CPU per message, for rings that wait less find less at each turn. |
| Look at the sockets that may have hung up | Linux | 1 s, 64 sockets a call | A receive that stays armed may miss a reset ([Receiving](kestrel.md#receiving)): one connection in 3,000 to 10,000 cut in the middle of 2 MB was never closed, none of 23,000 since. 2 µs for 64 sockets, 25 when they are out of the cache. |
| Memory asked for ahead | x64, rings with connections | 3 and 6 completions, 2 pieces of code | 4,096 connections: 8 to 11 % less CPU per request. 1,024: 3 to 4 %. 64, or 1: the same as without ([Receiving](kestrel.md#receiving)). |
| Ring alarms | both | — (a sleep ends at the next alarm's time) | The object store's speculative reads, a `Task.Delay` per read of a part: 2.2 context switches of the thread pool and the timer thread a GET of 1 MiB, 280 µs of CPU; on the ring, 0.02 and 261–269 µs. |

Six behaviours differ between the systems by their default (adaptive rings, busy from CPU time, run-delay sample,
shared flushes; the registered files and buffers follow what each kernel offers): each one was measured on the
system where it is on, and found useless or harmful on the other.

**What resuming a continuation inline costs.** A clock read, a look at the table of faulty methods, the thread's
reset flag, and the synchronization context set and put back. Profiled at 256 callers on the device without latency
(14.8M reads/s at 1.03 µs of CPU per read): the clock read is 1.0 % of the samples, the benchmark's own reads
included, and none of the others reaches 0.76 %; under 4 % of an operation in all. Most of the rest is the kernel
(block layer and io_uring, about 70 %).

**Three dependencies on the runtime's internals.** The reset of the ring thread reads `Thread._mayNeedResetForThreadPool`,
a private field the runtime raises when code sets a thread's name, priority or background state (the thread pool
resets its workers the same way, `Thread.ResetThreadPoolThread`). It is read through `UnsafeAccessor`: no reflection
at run time, and nothing breaks if the field disappears. A runtime without it makes the accessor throw
`MissingFieldException` once, at startup; the ring then compares the three properties at its regulation instead (every
64 turns and after each sleep), so a change lasts a few turns at most. A test says which path the runtime takes
(`OwnThread.ReadsChangeFlag`), so a runtime that drops the field is seen in the suite, not in production.
To settle before publication: keep it, or ask .NET for a public way to read the flag.

The second is the thread pool's high-priority queue (`ThreadPool.UnsafeQueueHighPriorityWorkItemInternal`), where .NET runs the
continuations of its own I/O: found once by reflection, and without it the ordinary queue serves
(`ThreadPoolHighPriority.IsAvailable`), so continuations wait behind the work a busy pool already holds.

The third is the names of the runtime's own waits (`RingRequestContext.WaitMayMove`): when a request blocks its ring, the stack says
whether the wait is a lock's or a task's, which another thread may do in its place, or a handle of the application's, which may be a
mutex. A name that changes makes the ring wait itself, in short turns: slower, never wrong.

The fourth is that those waits are for events, whose handle the runtime gives to the context: one that came for code that cannot go on yet is signaled again (`Attendant.GiveBack`).

## How the code is checked

- **Allocation**: tests run a steady stream of reads, scans and appends and fail if they allocate.
- **No lock**: the metadata test above, plus stress tests of each lock-free structure.
- **No half-written read**: a structure of several values takes several writes. A test lists every field that holds one, with what keeps its
  readers from its writer, and fails for one that it does not know. None is static: a value computed once is a `Once<T>`.
- **Races**: race-window hooks let a test hold one thread inside a protocol window and replay a race found earlier.
- **Protocols**: what a stress test may never meet, a model does. Four protocols are written anew, step by step, in `tests/Evariops.IO.Rings.Tests/Models`: a piece that a ring gives to another, what is asked of a connection that goes from ring
  to ring, the chains that a writer hands to who sends, and the event that a ring's code waits for. Every order of their steps is played, what a processor shows late included, and each has a version with a fault, which is to be found. Who
  changes one of them changes its model too.
- **Edges**: each defect found by the audit of the engine (a file closed under an operation, a lease disposed twice,
  a hung device, a starved thread pool, a pool that cannot start) has a test that failed on the code before its fix.
- **Both engines**: the suite runs on Windows and Linux (x64 and arm64), and on Linux once more with
  `EVARIOPS_IO_RINGS_DISABLEIOURING=1`. It runs a last time in a container with one processor, few threads and
  no io_uring.
- **The kernels**: the rings run on Linux 6.18, a long-term one, or later. It is told by its number (`UringEngine.TooOld`); below, the pool runs on worker threads and says why. `tools/ci/kernel.sh`
  runs the suites in a virtual machine on the first 6.18 and on the last stable kernel.
- **What the kernel refuses**: a machine at rest is never out of memory, and no card there refuses to cut datagrams. Tests have the kernel answer so, at random or where it hurts (`RaceWindow.RefusesHook`
  and the three beside it): the connection it happens to ends, and no other.
- **What comes back**: rings count no connection that ended, however it did, and a datagram allocates nothing.
- **Departures**: what a server is doing, by how its client leaves, falls silent or talks on: a table says what the server is told, how the connection is counted, and that nothing of it is left.
- **A frozen disk**: in the virtual machine, writers on a file system that is frozen and thawed without end, and a file longer than its disk.
- **Load**: the network library alone, while threads are held wherever two of them race, the kernel refuses a part of what it is given and connections go from ring to ring, and nothing is left in the end (`SoakTests`). Then clients of all kinds at once, every byte checked, over a good network and a bad one (`soak`, [benchmarks.md](benchmarks.md#kestrel-on-the-rings)).
- **An older C library**: a test asks the C library in which version each function that is called came, and fails for one
  that glibc 2.28 (RHEL 8) does not have.
- **The packages**: CI installs them in an application (`tests/Package`), compiled ahead of time and run.
- **Unsafe code** is confined to the interop layer, the mapped io_uring rings and one small helper type that turns
  addresses into spans; addresses travel as `nint` elsewhere.
- **Performance changes** are measured with an A/B of two builds run in alternation on the same cases
  (the benchmark's `ab`, [benchmarks.md](benchmarks.md#comparing-two-builds)): a difference counts only beyond twice the combined standard deviation, and
  p99 is read along with p50, since a lower median without more throughput usually means latency moved elsewhere.
