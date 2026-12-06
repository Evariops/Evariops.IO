# Ring code by contract: a ring never waits for code it did not admit

Status: implemented (5 and 6 December 2026). The three modes an application sees have their names in the API since
6 December: ordinary code **resumed on the ring** (`ResumeMode.Ring`, the default, called option D or the adaptive
mode in the campaign below), ordinary code **resumed on the thread pool** (`ResumeMode.ThreadPool`, option C, the
hand-off of the first version of rule 2), and **ring code** (`pool.Run`). The letters A to E name the options of the
campaign that chose between them ([Results](#results)); nothing else uses them. Resuming on the ring was hardened
against the regimes the campaign found ([After the decision](#after-the-decision-d-hardened)), validated on Windows
on 6 December, and measured against every standard .NET way the same day ([performance.md](performance.md)). The
mechanisms that bought throughput with processors (spilling to idle rings, polling a direct call, spinning before a
sleep) were removed: a ring that waits does not use a processor. This design replaces "Rings and drivers", whose implementation is kept at the tag
`prototype-ring-drivers` and whose measurements are in the [appendix](#appendix-what-the-prototype-measured). Where the
measurements changed the proposal, the text says so.

- [Summary](#summary)
- [The problem](#the-problem)
- [What the prototype taught](#what-the-prototype-taught)
- [One step up: a contract instead of a repair](#one-step-up-a-contract-instead-of-a-repair)
- [Criteria](#criteria)
- [The design](#the-design)
- [Guarantees and limits](#guarantees-and-limits)
- [What it costs](#what-it-costs)
- [What an application does to go fast](#what-an-application-does-to-go-fast)
- [Measurements that come first](#measurements-that-come-first)
- [Order of work](#order-of-work)
- [Results](#results)
- [Alternatives considered and dropped](#alternatives-considered-and-dropped)
- [Appendix: what the prototype measured](#appendix-what-the-prototype-measured)
- [Sources](#sources)

## Summary

Evariops.IO.Rings resumes the code that awaited an operation on the thread that reaped its completion. That saves
a thread hop per operation, and it lends the ring's thread to code the library knows nothing about: while that code
computes, waits or blocks, every other operation of the ring waits with it.

A first answer was built and measured: when a ring's thread is held, another thread takes the ring over. It works,
and it is set aside. It repairs after the fact what the design allowed in the first place, and the repair costs
some fifteen mechanisms, eight thresholds, the io_uring mode that the kernel's author recommends, and a detector
that cannot tell a held thread from one that waits for a processor.

This document goes one step up. Code that holds a thread is not the problem: threads are made to be held. The
problem is that **a resource shared by many callers waits for one of them**. The design therefore stops lending a
shared ring to unknown code, instead of taking the ring back afterwards. Three rules:

1. **A ring serves callers or hosts code, never both.** *Service rings* carry the operations of ordinary callers.
   *Code rings* host the code that asked to live on a ring, and carry only the operations of that code.
2. **A service ring runs ordinary code only while it is short, and never an application's context.** It resumes a
   continuation inline within a budget, hands the rest to the thread pool, and moves code that held it there for a
   while, by ring or, when it blocks, by method on every ring. A held service ring is reported and gets no new
   callers. (The first version of this rule handed every completion to the thread pool: it remains as the strict
   isolation, measured below.)
3. **Ring code is admitted by declaration, and answers for itself.** Code started with `pool.Run` resumes inline on
   its code ring, without a hop, as today. If it holds its thread, it delays itself and the code that shares its
   ring, nobody else, and the library says which code did it.

A ring keeps one thread for life, and its kernel ring stays in the mode `main` uses: one issuer, deferred task
work (`SINGLE_ISSUER | DEFER_TASKRUN`). There is no control word, no spare thread and no takeover. Compared with
`main`, the engine gains a second group of rings and a clock around ring code, and the inline resumption of ordinary
code gains its protections: a backoff by method for code that blocks, a debt on busy rings, the watch and the
containment of a held service ring, the reset of the thread's state.

Why D and not the strict isolation, measured on both systems against three other options
([Results](#five-options-one-campaign)): handing every completion over costs a hop each. At 256 callers the hand-off
reads 725K blocks per second on a real disk where the adaptive mode gives 1.01M to 1.02M (Windows), 940K against
1.09M to 1.15M on Linux, and about 4M against more than 10M on a device that answers at once; at 16 callers on that
device, 3.8M to 4.7M against 6.5M to 7.8M. The campaign also showed what the adaptive mode cost when a caller
misbehaves; the hardening of step 7 brought that cost below the hand-off's in throughput (64 good consumers next to
4 that block 50 ms: 820K to 870K reads per second against 650K to 690K), for 6 to 9 slow reads a second (none with
the hand-off). Ring code keeps the best figures of the library (1.05M, 1.18M and 14.8M).

## The problem

### What a ring thread does today

One turn of a ring's loop: take the work other threads posted, reap completions and resume their awaiters, submit
what was built, sleep when nothing is left. Awaiters resume **inline**, on the ring's thread:

- code started with `pool.Run` lives on its ring: it always resumes there;
- any other code resumes there while the ring has time for it (100 µs per turn), on the thread pool otherwise.
  This is the *adaptive* mode, an internal option whose default is "on".

A dependent flow (read, look at the block, read the next one) therefore ends up living on a ring without having
asked for it, and its operations no longer cross threads.

### Five ways application code holds a ring

| | What the continuation does | Example |
|---|---|---|
| 1 | Computes for long | Decoding a block, a JSON parse, a hash |
| 2 | Waits on something managed | `lock`, `Task.Wait`, `SemaphoreSlim.Wait`, a blocking collection |
| 3 | Blocks in the kernel or in native code | `Thread.Sleep`, a synchronous socket or file call, a P/Invoke |
| 4 | Waits synchronously for an operation of its own ring | `ReadAsync(...).AsTask().Wait()` on a ring thread: only that thread could complete it, a deadlock |
| 5 | Nothing: the library's own direct call does not return | A synchronous `ReadFile` or `pread` on a device that stopped answering |

Case 5 is the library's doing: a ring with nothing in flight runs single operations as synchronous calls on its
own thread ("direct calls"), and such a call holds the thread exactly as application code would.

### What protects a ring today, and what does not

The adaptive mode bounds the *share* of a ring's time that long continuations take: a continuation longer than
400 µs suspends inline resumption on its ring for 100 times its duration. It does not bound the *duration*: a
continuation that sleeps for three seconds holds its ring for three seconds, once. Code started with `pool.Run`
has no protection at all, by contract ("that code must never block"). Case 4 is a deadlock that nothing ends.

The cost of one misbehaving continuation is therefore paid by every operation of its ring, for as long as it
lasts. With one ring per processor and round-robin routing, one held ring out of sixteen stalls one operation in
sixteen of *every* caller.

## What the prototype taught

"Rings and drivers" separated a ring from its thread. A ring kept its state; a *driver* thread ran its loop; a
*spare* driver looked at the rings once per millisecond and took, with one compare-and-swap, a ring whose driver
had been in application code for a whole period while work waited. It was implemented on Windows, on io_uring and
on the fallback engine, with 28 tests and a family of consumer benchmarks.

**What it showed.** Next to four `pool.Run` consumers that hold their thread 50 ms after each read, 64
well-behaved consumers read 1,100 blocks per second on `main` and about 300,000 with the takeover; their longest
wait drops from 126 ms to 8 ms. Alone, they read as fast as before within the noise of the machine. The full
tables are in the appendix.

**Why it is set aside.**

1. *It repairs, it does not prevent.* The first operations behind a held thread still wait two periods, and the
   ring then keeps that kind of code away for 100 times as long: the incident is shorter, it is not gone.
2. *It is not simple.* Three rules on paper became, once the tests passed: a control word, a ready queue with a
   single exit, steps in and out around every call into the library, the spare, a shared watch memory, a late-look
   guard, a collection guard, a quiet state with its handshake, outsiders, a helper thread with errands, direct
   calls split in two, a wake-up poll per driver, a registered descriptor per driver, a periodic high-resolution
   timer, and a table of 4N + 2 threads. Eight thresholds. Most of these were found by a failing test, not derived.
3. *It leaves the kernel's main road.* A ring that changes thread cannot be created with `SINGLE_ISSUER` nor
   `DEFER_TASKRUN`. That is the mode the author of io_uring uses in his own peak benchmark, the one its recent
   optimizations assume, and the one the measured literature recommends (see [Sources](#sources)). The prototype
   switched to `COOP_TASKRUN` without measuring what that costs. (Measured since: nothing measurable on the WSL bed,
   215K and 1,099K reads per second at 16 and 256 callers against 215K and 1,092K.)
4. *Its detector is a timeout.* A driver that the scheduler leaves aside for two periods looks exactly like one
   that is held. On a machine short of processors that means takeovers for nothing, each followed by the
   100-times rule: a system that slows down under load because it is under load. (Measured since: under healthy load,
   no takeover on Windows, 0 to 5 a second on Linux, with no visible cost; the bed never ran short of processors.)
5. *Its best result is on code that broke a written rule.* `pool.Run` code "must never block". For ordinary code
   the existing rule already protected the throughput of the others: next to four ordinary consumers that sleep,
   the 64 good ones read 239K to 249K per second before and after, against 303K to 318K alone (263K and 285K
   against 339K and 377K in the five-option campaign).
6. *It could not help the last case.* Well-behaved and misbehaving code that live on the same ring are tied by
   the promise "never in parallel": 1,300 reads per second before, 1,500 after (worst wait 65 ms instead of 126).

**What is kept.** The facts it established about the kernels, the consumer benchmarks, the tests that hold a
thread in seven ways, and one finding that matters below: the adaptive mode has two regimes, and it changes
regime when a caller misbehaves, which is the worst moment.

## One step up: a contract instead of a repair

The takeover came from reading the problem as a failure to recover from: a thread is lost for a while, another
one steps in. The systems that inspired that reading also say something earlier, about what a shared resource
accepts in the first place.

- A partitioned store that offers transactions does not let a client open one, think, and close it later: the
  transaction is submitted whole, and the store never waits for a client between two steps (DynamoDB; Calvin and
  FoundationDB order whole transactions in a log for the same reason).
- Such systems aim for *constant work*: the same path whether things go well or badly, so that stress does not
  switch the system into a mode it rarely exercises.

The general form: **a shared resource never waits for its tenant.** What a tenant wants done on the shared
resource, it submits whole; a tenant that needs to stay gets a resource of its own.

io_uring applies that rule to itself. The kernel never calls application code: it pushes *results* into a queue
and the application comes for them. One ring belongs to one thread (`SINGLE_ISSUER`), and completions are posted
when that thread asks (`DEFER_TASKRUN`). When a request may block in the kernel, the current work of its author
moves the blocked thread's identity to another thread; it does not let a second thread drive the ring. Every
recent gain per core (batched task work, lockless rings) is built on that ownership.

Inline resumption is where this library broke the rule: it pushes *control* into code it did not choose, on a
thread that many callers share. The fix follows from the rule:

- shared rings do not run tenants' code (rule 2);
- a tenant that wants to stay on a ring says so, and gets rings that only such tenants share (rules 1 and 3).

What the library offered implicitly, and withdrew after the fact when it went wrong, becomes an explicit contract
in two levels: ordinary code, which nothing can hurt and which hurts nobody; and ring code, which is fast and
answers for itself.

## Criteria

Three criteria were set during the study, and hold:

1. **It holds whatever the code does.** Native code blocks too, and an application compiled ahead of time has no
   IL to look at: no guarantee may depend on reading, rewriting or instrumenting application code, nor on the kind
   of wait it performs.
2. **It is deterministic.** An operation is issued once and completes once. Nothing is issued again elsewhere
   "in case", and no continuation runs twice.
3. **It is simple.** One mechanism, the same on both systems, with no second line of defense for what the first
   one misses.

The prototype adds a fourth:

4. **It stays on the kernel's main road.** One ring per thread, one issuer, deferred task work. A design that
   needs another mode must first show, by measurement, that the mode costs nothing.

## The design

### Vocabulary

- **Ordinary code**: any code that awaits an operation without having asked to live on a ring. A thread-pool
  task, an ASP.NET handler, a thread of the application.
- **Ring code**: code that asked to live on a ring. Today: what `pool.Run` starts, and what resumes under a
  ring's `SynchronizationContext`.
- **Service ring**: a ring that carries the operations of ordinary code, and resumes that code inline while it is
  short.
- **Code ring**: a ring that hosts ring code and carries the operations that code issues.
- **Hand-off**: what a service ring does with a completion it does not resume inline: it gives the awaiter to the
  thread pool.
- **Budget, overrun, block, debt**: 100 µs of ordinary code per turn of a ring; a continuation of more than 400 µs; one
  of more than 25 ms; a continuation over the budget on a busy ring.
- **Unit**: several operations that the library runs on a ring as one request of the caller: a scan, a batch of
  reads, a log's group commit, a writer's window.
- **Held**: a ring is held while code it runs (ring code, or ordinary code resumed inline) has kept its thread longer
  than a threshold.

### Rule 1: a ring serves callers or hosts code, never both

A pool has two groups of rings. The rule that routes an operation is the one `main` has, read on two groups:

- an operation issued on a ring's thread goes to that ring, built straight into it: no inbox, no wake-up. On a
  code ring that is ring code. On a service ring it is ordinary code resumed inline, or one of the library's own
  units;
- any other operation goes to a service ring, chosen as today (round-robin over the rings that the load keeps
  active);
- `pool.Run` posts its code to a code ring.

Service rings are the pool of today. Code rings are created when `pool.Run` first needs them: a pool that hosts no
ring code has exactly the threads it has today.

A ring keeps its thread for life, and that thread is the only one that touches its kernel ring. Nothing is
shared between the two groups but the files, which belong to neither.

### Rule 2: a service ring runs ordinary code only while it is short, never an application's context

On a service ring, a completion resumes its awaiter inline, on the ring's thread, as long as the turn has spent less
than its budget (100 µs) in such continuations; beyond it, the rest of the turn is handed to the thread pool. The
continuation runs without the ring's context, so what it awaits next does not come back on its own, but its next
operation, issued on the ring's thread, goes into that ring: a flow of short continuations stays on one ring. The
ring's thread never executes the `Post` of a `SynchronizationContext` or the scheduling of a `TaskScheduler` that the
awaiter captured: those are called from the thread pool.

What protects the other callers of a service ring from the code it resumed:

- **Overrun** (a continuation of more than 400 µs, four budgets: a preemption or an interrupt is not one): the ring
  hands every continuation over for a hundred times its length, about 1 % of its time whatever the code does. A
  garbage collection that stopped the ring meanwhile is not charged.
- **Block** (more than 25 ms): the backoff becomes the async method's, on every ring of every pool, and the ring keeps
  resuming the rest inline (`FaultyCode`: the type of the state machine box, the identity of an object). Before, the
  method, handed over, came back through the round robin and held the next ring: with the default number of rings,
  some ring was held several times a second, and each one stopped inlining everyone's code meanwhile. Shorter
  overruns keep the ring's backoff: under a healthy load, preemptions and compilations make overruns of 1 to 11 ms in
  the method all callers share, and handed over everywhere they brought 256 callers from 10M reads per second to 3.5M.
- **Debt** on a busy ring (more than 16 operations in flight or to submit): a continuation over the budget but short
  of an overrun makes the ring hand over for a hundred times its excess. Code that computes 150 to 400 µs after each
  read was neither suspended nor counted, and on dense rings it held them at every turn.
- **Containment** of a held service ring: see [A held ring says so](#a-held-ring-says-so).
- **The thread's state**: the name, priority and background state that the code changed are put back after each
  continuation, as the thread pool does for its workers; the runtime restores the `ExecutionContext` (culture,
  `AsyncLocal` values) itself.

What a service ring also runs is the library's own: the pump of a scan, the group commit of a log, the window of a
writer. That code is bounded, tested with the library, and blocks on nothing.

When the thread pool is starved by blocking code elsewhere in the application, the continuations handed to it run on
a thread of the library, as today (`PoolContinuations`), never on a ring.

In the API: `RingPoolOptions.Resume` takes the value `ResumeMode.Ring` by default (the engine's `Adaptive`).
`ResumeMode.ThreadPool` is the strict isolation: every continuation handed over, and the callers make their own direct
calls. The engine's `Inline` (everything inline, no protection) remains internal, for the benchmarks.

### Rule 3: ring code is admitted by declaration, and answers for itself

**Admission.** Code lives on a ring because it said so: it was started with `pool.Run`. Later, a method may say
so by its return type (see [Order of work](#order-of-work)). Nothing else ever resumes on a ring's thread.

**What it gets.** Its awaits resume inline on its ring's thread; its operations are built straight into the ring
and submitted in the same turn; a single operation on an idle ring runs as a direct call. No hop, no wake-up, no
allocation: the model of every fast io_uring application, computation and I/O on the same thread. Its
continuations never run in parallel with those of the same ring, so it needs no synchronization of its own; and
since a ring keeps its thread, so does the code: a thread-static value or a thread identity is stable across
awaits.

**What it owes.** It does not hold its thread: no blocking call, no long computation between two awaits. The
contract is the one the guide already states for `pool.Run`.

**What happens when it breaks the contract.** Its ring is held for as long as it lasts. The code that shares
that ring waits, with the operations of that code. Ordinary callers and the other code rings are not concerned:
nothing of theirs is on that ring. The library does not move the ring, interrupt the code or issue anything
again. It does two things: it says which code holds the ring (below), and `pool.Run` does not place new code on a
ring that is held now.

Sharing a ring is sharing a fate, among code that signed the same contract. An application that wants two
groups of ring code to be independent of each other uses two pools, as today.

### Units: what ordinary code uses instead of living on a ring

Rule 2 makes ordinary code pay a hop per completion it awaits. The way not to pay it per operation is to await
less often: a unit runs many operations on the ring and completes once, or hands its results over in batches.

The units that exist are not changed: scans and batches of reads (`ScanAsync`, `ReadManyAsync`: the ring keeps a
window of reads in flight and the consumer takes blocks as they come), `RingWriter`, and the log's group commit
(records of many callers committed together; internal today). Measured with the prototype: a scan whose consumer
is *off* the ring delivers at the rate of one whose consumer lives on it (71.5K to 77K against 74K to 75K).

New units are a matter for the API, in a later step: the log made public, a chain (write, then flush) submitted
whole, a pointer chase whose next offset is computed by a small function. The last one runs code of the caller on
a ring: that is ring code, and it follows rule 3.

### Direct calls

A direct call is a synchronous `ReadFile`, `pread` or flush made by a ring's thread for a single operation when
nothing else is in flight. It stays where the thread that waits is the thread of the code that asked: on code
rings, and on a service ring for a flow resumed inline there, which is alone on that ring (nothing in flight, nothing
posted). The code that issued the operation would wait for it in any case, and a chain of such calls is the ring
serving that one flow (the watch of held rings counts direct calls as progress). On a fast device it is the fastest
regime: 16 callers on 16 rings read 6.5M to 7.8M blocks per second, mostly by direct calls.

Under the strict isolation, service rings make none, and the caller makes it on its own thread (variant H3): a
dependent flow of ordinary code gets no hop at all, and blocks its own thread, never a ring. As built:

- a service ring lends its direct handles to one caller at a time (a compare-and-swap) when it has nothing to batch
  the operation with: nothing in flight, waiting or posted;
- the operation completes before `ReadAsync` returns, through a pooled operation already completed, so that its
  awaiter does not suspend; a leased read takes a buffer that was given back to that ring and not picked up yet;
- a caller tries the ring of its thread's last direct call first (a flow of direct calls keeps its thread, and its
  returned buffer waits there), then the round robin's ring, then a few more when it is such a flow or when the
  routing leaves rings idle (Linux, adaptive rings);
- an operation issued while one of the thread's direct results is not read yet goes through the ring, and so do the
  thread's next 16: operations issued together stay concurrent;
- files without a position (pipes, FIFOs) never use direct calls.

The ring's own run of solo operations, which decides a code ring's direct calls, was first used for callers too. It
failed under moderate concurrency: callers that passed through a ring broke its run, and no ring found it again
(16 callers on Linux: no direct call). Counting the operations of the caller's thread failed as well: the thread pool
runs many flows on one thread.

A direct call that does not return holds its code ring, or its caller's thread. The existing guard stays: a call
slower than a millisecond sends the ring back to its kernel ring for a second.

### A held ring says so

The library cannot stop ring code from holding its thread (criterion 1). It can make sure that it never goes
unnoticed, and that the culprit has a name.

**The clock.** One word per code ring says "in application code since". The ring writes into it, before it runs
a piece of ring code, the time it read after the previous piece; it reads the clock again when the piece returns,
and clears the word. The cost is two stores and one clock read per piece: the accounting `main` does for ordinary
code in the adaptive mode, and does not do for ring code. Measured: two clock reads per piece cost 5 % on a null
device; one is within the noise on Windows (−4 %), −6 % on Linux, and invisible on real reads. The library's own
work inside a piece (opening a ring's handle of a file, a direct call that completed) and the collector's pauses are
not counted.

**Who reports**, in the order of what they cover:

- *The ring itself, when the piece returns.* Always available, covers every case that ends.
- *Whoever has business with that ring while it lasts*, and finds the stamp old: another ring at its regulation
  pass (every 64 turns and after each sleep; one of them every 10 ms), a thread that posts to the held ring,
  `DisposeAsync`. No thread is created to watch, and an idle ring passes there at least once a second: its wait ends
  after a second at most.

The proposal had a third reporter, the thread itself as it starts a managed wait (the ring's
`SynchronizationContext` asking to be told of waits). It was not written: since an idle ring passes at its regulation
at least once a second, the peers see every hold while it lasts, and that reporter would only have been faster for
managed waits, at the price of a wait relayed by the library.

**What a report says.** The ring; how long; whether it still holds it; and the code: the `async` method whose state
machine was resumed (the box given to `OnCompleted` names it), the local function or the method a lambda is in, or
the delegate that was posted. It names the first link of an `await` chain, which is not always the one that blocks.
Whether the thread computed or waited is not said (it would need a system call per piece).

**Where it goes.** An `EventSource` event, with a bounded rate, and two instruments of the existing meter: the
number of holds and the time held. The pool's statistics show, on request, the rings that are held at that
moment. No logging abstraction is needed.

**Service rings.** Ordinary code resumed inline can hold a service ring too, and a stamp per continuation, as for
ring code, cost 10 % on the fastest path (measured). Nothing is written for it on the hot path: the ring that
watches the code rings every 10 ms also looks at the service rings, and one that is not waiting for work and whose
turns and direct calls have not advanced for 25 ms is held. Then:

- it is reported while it lasts (event `OrdinaryCodeHeld`, still held, without the code's name, which only the ring
  knows), with a hint when it has operations built or waiting that it has not submitted: only the code holding it can
  have issued them, so a synchronous wait for one of them is likely, and never ends; and again, with the code's name,
  when the continuation returns (the overrun path);
- the round robin leaves it aside until it moves again (an inactive ring when every active one is held), as `Run` does
  for held code rings. Without that, a deadlock of ordinary code on its own ring (case 4 in its indirect form) froze the
  application progressively: every flow that passed through the round robin had one chance in N to land on the dead
  ring, for good (40 consumers out of 64 in 20 s, measured);
- the instruments `evariops.io.rings.ordinary_code.held_rings` (now) and `evariops.io.rings.ordinary_code.overrun_time`.

The watchers are the rings that work: when every other ring sleeps, a held ring is seen within a second or two (a
sleep lasts a second at most).

**At compile time.** `EVA1001` already rejects a synchronous wait on an operation of the library, which is case 4
in its direct form. `EVA1003` (a warning) reports the blocking calls written in a lambda or a local function given to
`RingPool.Run`: `Thread.Sleep`, waits on tasks, wait handles and slim primitives, the result of a task not awaited,
synchronous file calls. It reads the source it is given; no guarantee depends on it.

Thresholds: one for counting a hold, one for reporting it. First values: 400 µs, which is what `main` already
counts as an overrun, and 25 ms, the default of Seastar's reactor-stall detector. Both are set from measurements
like the other defaults.

### Threads and memory

- N service rings, as today; up to N code rings, created on demand. At most twice the threads of today, each
  asleep when it has nothing to do. An application that lives entirely in ring code leaves its service rings
  asleep.
- A ring's buffers are address space until first used: a ring that never works commits no memory for them.
- No thread is ever added because code blocks. Ring code that blocks holds the thread it was given; ordinary
  code that blocks holds a thread of the pool it runs on.

### Lifetime

Stopping a ring posts a message to its inbox, as today. A held code ring reads it when its code returns:
disposing a pool waits for that, and reports the ring it waits for.

### Linux, Windows, the fallback engine

Nothing changes in the kernel interface. On Linux the rings are created as on `main`: `SUBMIT_ALL | SINGLE_ISSUER
| DEFER_TASKRUN | TASKRUN_FLAG | R_DISABLED`, with `NO_SQARRAY` where available. With deferred task work the
completions of a held ring are not even posted until its thread asks for them: consistent with the rule, since
nobody else has business in that ring. The Windows I/O ring and the fallback engine need nothing.

## Guarantees and limits

**Guarantees**

1. An operation issued by ordinary code never waits for an application's context (the `Post` of a captured context
   or scheduler is made from the thread pool), nor for a device call made for somebody else.
2. Each operation is issued once and completes once; each continuation runs once.
3. The continuations of the ring code of one ring never run in parallel with each other, and always run on the
   same thread.
4. Ordinary code that holds a service ring holds it once per backoff: for a hundred times the hold on that ring
   (overrun), on every ring for that method (block, beyond 25 ms), or for a hundred times its excess on a busy ring
   (debt). What it changed on the thread does not reach the next caller.
5. A ring held for more than 25 ms, by ring code or by ordinary code, is reported: while it lasts (seen by the other
   rings within 25 ms when one of them works, a second or two otherwise), and with the code's name when it returns.
   A held service ring gets no new operations meanwhile.

**Limits, stated rather than hidden**

1. Ordinary code that blocks or computes after an await holds the ring that resumed it once before it is moved: the
   other callers of that ring wait that long, once per backoff (measured on 6 December with the default number of
   rings: 64 good consumers next to 4 that block 50 ms after each read see 2.1 to 2.8 reads a second wait more than
   10 ms on Windows, 5.6 on Linux; 0 to 4.6 with `ResumeMode.ThreadPool`, which reads 10 to 23 % less on Windows).
2. Ordinary code that waits synchronously for an operation of the same pool can wait for its own ring, which then
   never completes it: a deadlock of that ring. It appears under load only (alone, the read is a direct call that
   completes at once). The analyzer rejects the direct form; the indirect one (`.Wait()` on a task of one's own async
   method) is detected, reported with its likely cause and contained: the flows already on that ring stay blocked,
   and disposing the pool waits for it. The strict isolation has no such case.
3. Ring code that holds its thread delays the ring code of the same ring, and its operations, for as long as it
   lasts. The library names; it does not repair. Ring code that waits synchronously for an operation of its own ring
   deadlocks that ring.
4. A direct call that does not return holds its ring (a code ring, or the service ring of the flow that made it).
5. Disposing a pool waits for code that holds a ring.
6. Ordinary code that blocks on the thread pool is the thread pool's business. The pool replaces a blocked worker
   slowly (0.4 to 1 s measured, then one or two threads per second); the library's own threads keep completions
   flowing meanwhile.
7. A report names the first link of an `await` chain, and the backoff by method takes the method that awaited the
   operation: when the code that blocks is one of its callers, resumed synchronously when it returned, every user of
   that method is handed over during the backoff.
8. Without a listener (meter, event source), nothing of the reports is seen; the API offers no direct reading of a
   pool's health (decided on 6 December: an application cannot repair a held ring, only watch it).
9. On few rings crowded with flows (4 rings of 17 flows), continuations that compute 150 to 400 µs after each read
   cost the other flows of those rings: with 300 µs, they read 21 % less than with `ResumeMode.ThreadPool` on Linux,
   44 % less on Windows, where the kernel already takes 7 to 16 µs of each operation on the ring's thread. With the
   default number of rings (2 flows per ring here), resuming on the ring reads more. An application that limits its
   rings and computes after its awaits is better served by `ResumeMode.ThreadPool`, or by moving that work.
10. Several flows that each keep many operations in flight gather, as ordinary code, on the rings where they resumed:
   16 flows at queue depth 32 read 183K blocks per second on Windows (864K as ring code, 802K for a tuned .NET) and
   0.7M on the Linux test bed (1.32M as ring code). Run them as ring code (`pool.Run`).
11. `ResumeMode.ThreadPool` hands each completion to the thread pool, which issues the next operation through the
   round robin: a flow that keeps many operations in flight spreads over the rings and that many processors (one flow
   at queue depth 32: 210K reads per second on 6.7 cores on Windows, 32 µs of CPU per read).
12. On Linux, a few flows of ordinary code that compute for several hundred µs after each read (16 flows, 500 µs)
   read 7 to 10 % less than .NET: the continuation overruns, goes to the thread pool, and the next read comes back
   through a ring, two thread wake-ups per read, where .NET on Linux reads synchronously on the pool thread. Letting
   the pool thread make that call itself while the ring is in its backoff would be a new routing path: not built.
   As ring code, or with `ResumeMode.ThreadPool`, such flows equal .NET. Not on Windows, where .NET pays a hop too
   (the default reads 2 % more there, for 4 % less CPU per read).
13. `ResumeMode.ThreadPool` with hundreds of callers: a caller's synchronous call of a solo operation blocks its
   thread-pool worker; at 256 callers these calls can feed on each other (their rings go idle, which invites more):
   one pass in three at 128K reads/s instead of 620K on Windows. Two fixes were measured and not kept (design.md). A
   known defect, the first open item.

## What it costs

**Ordinary code: inline while short.** 256 callers, random 4 KiB reads, reads per second and processor time per read
([Results](#results); the fast-device column was measured again on 6 December, after step 7):

| Mode | Windows, NVMe | Linux, RAM disk at 50 µs | Linux, a device that answers at once |
|---|---:|---:|---:|
| Strict isolation (C) | 725K · 33.8 µs | 940K · 15.9 µs | 3.6M to 4.2M · about 4 µs |
| Default (D) | 1,012K to 1,020K · 21.3 to 21.9 µs | 1,092K to 1,145K · 12.8 to 13.1 µs | 10.1M to 12.9M · 1.2 to 1.4 µs (two modes, below) |
| Ring code (`pool.Run`) | 1,051K · 21.4 µs | 1,175K · 13.6 µs | 14.8M · 1.1 µs |

At 16 callers on the fast device: D 6.5M to 7.8M at 1.9 to 2.1 µs per read, C 3.8M to 4.7M at 2.7 to 3.4 µs (before
step 7, D stayed on 2 rings and read 2.5M: see [After the decision](#after-the-decision-d-hardened)). A hand-off in
batches gains nothing: its cost is two thread crossings per operation, the wake-up of a worker and of the ring that
the next operation needs.

**When a caller misbehaves.** 64 good consumers next to 4 that block 50 ms after each read (Linux, 50 µs, 16 rings,
16 s, measured on a quiet machine): D reads 820K to 870K blocks per second for them, with 6 to 9 reads a second over
10 ms; C reads 645K to 690K, with none (one pass had 59 when computing instead of sleeping). Before step 7 D read 557K
to 606K with 55 to 93 slow reads a second. Code that computes 150 to 400 µs after each read, on 4 rings of 17 flows:
D 440K to 490K, C 543K to 562K (D before the debt: 193K to 288K); on 16 rings D stays above C (830K against 765K to
803K).

**Ring code: what it costs on `main`, plus a stamp.** No control word, no queue between the completion and the
continuation. Two stores and a clock read per piece of ring code: within the noise on real I/O.

**Threads.** Up to N more, asleep unless ring code runs.

## What an application does to go fast

The order below is the order of the gains, from the state of the art of io_uring read for this design (see
[Sources](#sources)) and from this library's own measurements.

| | What the application does | What it saves |
|---|---|---|
| 1 | Lives on the ring: its hot path is ring code | The hop: 3 to 12 µs of processor time per read, tens of thousands of cycles. The raw cost of an I/O through io_uring is about 300 cycles (12.5M per second on one core); this library's own path, on the ring, about 300 cycles under Linux (65 ns per operation on a null device, against 105 ns for fio) and the whole operation about 2,000 cycles under Windows, three quarters of them in the kernel |
| 2 | Keeps its ring busy: many flows per code ring, not one ring per flow | System calls and wake-ups, shared by a batch. Measured elsewhere: 15,900 to 11,100 cycles per I/O with adaptive batching |
| 3 | Awaits units, not operations, where it stays ordinary code | A hop per batch instead of per operation |
| 4 | Brings prepared memory (`RingMemory`, leases) | Page pinning: the rings register their buffers and the `RingMemory` blocks they use (Linux), +24 to +29 % on a fast device; other memory is pinned for each operation |
| 5 | Leaves the file system (raw device, passthrough, polling) | +20 % and +21 % measured elsewhere. Outside the library's scope today |

A library cannot do the first two for an application; it can make them the obvious thing to write. That is what
the two levels of the contract are for.

## Measurements that come first

The principle (rule 2) does not wait for a number. Its implementation does: which hand-off, and what the default
costs once it is the best it can be. These run on `main`, behind internal options, before the engine changes.

| | Variant | What it tells |
|---|---|---|
| H0 | The hand-off of today: one entry per continuation in the pool's high-priority queue | The reference, known at 256 callers |
| H1 | A queue per ring and one relay item: the worker that takes it schedules the next relay, then drains | Whether batching the hand-off closes part of the gap |
| H2 | Completions gathered before the hand-off (`min_wait` on Linux, a bounded wait on Windows) | The same, bought with latency |
| H3 | A direct call on the caller's own thread, for a caller that issues single operations one after the other | Whether a dependent flow in ordinary code needs a ring at all |

Cases: random reads at 1, 16 and 256 callers; the dependent flow; durable commits; the null device; the good
consumers of the consumer family. References on every case: the adaptive mode and ring code. Windows and Linux.
Short runs, alternated passes, on a machine that does nothing else.

After the roles are in place, the consumer family is the acceptance test:

- ring code alone: within the noise of an A/B run against `main`;
- ordinary consumers next to ring code that holds its thread, in each of the seven ways the tests know: the
  throughput and the worst wait they have alone;
- ordinary consumers next to ordinary code that blocks: the same, less what the thread pool itself loses;
- the existing suite on both systems and on the fallback engine, including the test that forbids locks.

## Order of work

0. **Freeze the prototype.** Done: tag `prototype-ring-drivers`. The implementation of this spec starts from
   `main`; the prototype is not merged.
1. **Measure** (previous section). Done: H0 and H3 retained, H1 dropped (no gain), H2 not needed for the decision.
2. **Roles.** Done: code rings, the routing of rule 1, the hand-off of rule 2 (including contexts and schedulers), no
   direct call made by a service ring, direct calls made by callers. The consumer benchmarks and the hold tests came
   over from the prototype.
3. **A held ring says so.** Done: the stamp, the reports, the event and the instruments, the placement of `Run`, the
   analyzer diagnostic. Not the wait notification (see above).
4. **API.** Not started, with its own review: a return type that declares ring code (an `async` method builder),
   the new units, the number of code rings as an option. Nothing public changed.
5. **Prepared resources.** Done in part, each behind an A/B: the rings' buffers registered (Linux and Windows), the
   `RingMemory` blocks registered with the rings that use them (Linux), unbuffered files opened with `O_NOATIME`.
   Not done: registered files (about 2 % of an operation), a use count of a file per ring instead of one shared (+16 %
   at 16 rings on one file, nothing up to 8), `min_wait`.
6. **Documents.** Done: the guide, the design notes, the benchmark page, and the performance page measured again on
   6 December 2026 with the three modes, every standard .NET way, a tuned .NET and the native tools.
7. **D by default, hardened.** Done, measured on Linux and on Windows (6 December): the adaptive mode as the default, the
   strict isolation kept; the regulation counts a ring's CPU time; the held service ring reported and contained; the
   backoff by method for code that blocks; the debt on busy rings; the reset of the thread's state; the event before a
   ring stops the process. See [After the decision](#after-the-decision-d-hardened).

## Results

All on 5 December 2026, a shared machine (one to three busy cores besides the benchmark): orders of magnitude, a few
alternated passes each. Windows: NVMe, .NET 10. Linux: WSL 2, 16 cores, a RAM-backed device with a 50 µs latency.

### Five options, one campaign

Both systems, alternated passes of a second, medians of two or three, one filter for every option:

- **A**: `main`, the adaptive inline resumption on every ring (no code rings).
- **B**: the prototype (tag `prototype-ring-drivers`): A, plus a held ring taken over by a spare thread; Linux in
  `COOP_TASKRUN`.
- **C**: this design, with the first version of rule 2 (every completion handed off): the strict isolation today.
- **D**: this design with the adaptive mode on service rings (`ExternalContinuations = Adaptive`): the code rings,
  the reports and `EVA1003` kept; ordinary code resumes inline on its service ring while it is short.
- **E**: C, where a post does not wake a ring that is completing operations (the internal option `LazyWake`).

"Ring code" is code started with `pool.Run`, measured under C (it runs the same way under D and E).
`RandomAccess.ReadAsync` comes from an earlier campaign of the same day.

**Random 4 KiB reads, Windows** (reads per second, processor time per read):

| Case | A | B | C | D | E | Ring code | .NET |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 caller | 12K · 25 µs | 11K · 34 µs | 11K · 34 µs | 11K · 28 µs | 12K · 27 µs | 12K · 25 µs | 9.9K |
| 16 callers | 176K · 17.6 µs | 168K · 20.7 µs | 173K · 18.0 µs | 173K · 16.7 µs | 181K · 14.9 µs | 176K · 17.9 µs | 158K |
| 256 callers | 1,020K · 21.9 µs | 1,025K · 21.9 µs | 725K · 33.8 µs | 1,012K · 21.3 µs | 816K · 27.2 µs | 1,051K · 21.4 µs | 888K |
| 256 callers, their own memory | 1,018K | 1,032K | 707K | 1,022K | 785K | | |
| 256 callers, 5 µs of CPU per block | 879K | 859K | 626K | 869K | 726K | 953K | |
| 64 readers, thread pool busy with CPU work | 580K | 582K | 340K | 584K | 185K | 580K | 54K |
| 256 callers, garbage collections | 1,023K | 1,006K | 742K | 1,017K | 838K | | |
| 16 write-through committers, thread pool starved | 227K | 230K | 225K | 231K | 210K | | |

**Random 4 KiB reads, Linux** (RAM-backed device, 50 µs):

| Case | A | B | C | D | E | Ring code |
|---|---:|---:|---:|---:|---:|---:|
| 1 caller | 13K · 16.0 µs | 13K · 19.3 µs | 13K · 18.3 µs | 13K · 16.9 µs | 13K · 18.0 µs | 13K · 16.8 µs |
| 16 callers | 215K · 13.2 µs | 215K · 13.2 µs | 178K · 23.3 µs | 213K · 13.6 µs | 177K · 23.7 µs | 177K · 23.8 µs |
| 256 callers | 1,092K · 13.1 µs | 1,099K · 13.4 µs | 940K · 15.9 µs | 1,145K · 12.8 µs | 993K · 14.1 µs | 1,175K · 13.6 µs |
| 256 callers, their own memory | 1,201K | 1,217K | 846K | 1,090K | 867K | |
| 256 callers, 5 µs of CPU per block | 1,036K | 1,025K | 792K | 999K | 863K | 1,084K |
| 64 readers, thread pool busy with CPU work | 639K | 645K | 150K | 643K | 84K | 603K |

**Consumers, good next to bad.** Four rings; 64 good consumers; 4 bad ones that hold their thread 50 ms after each
read (16 that sleep 5 ms in the storm rows). Reads per second of the good consumers, and their longest read.

| Windows | A | B | C | D | E |
|---|---:|---:|---:|---:|---:|
| Dependent flow, alone | 45K, 1 ms | 46K, 3 ms | 46K, 2 ms | 45K, 3 ms | 46K, 1 ms |
| Good consumers alone, ordinary code | 339K, 8 ms | 377K, 4 ms | 273K, 3 ms | 361K, 8 ms | 266K, 12 ms |
| Good consumers alone, ring code | 388K, 4 ms | 420K, 4 ms | 420K, 4 ms | 417K, 4 ms | 390K, 4 ms |
| + bad ring code that sleeps | 1K, 126 ms | 388K, 8 ms | 281K, 3 ms | 386K, 4 ms | 287K, 3 ms |
| + bad ring code that computes | 1K, 101 ms | 303K, 8 ms | 255K, 3 ms | 322K, 3 ms | 262K, 2 ms |
| + bad ring code that waits on an event | 1K, 126 ms | 399K, 8 ms | 293K, 4 ms | 419K, 4 ms | 286K, 4 ms |
| + bad ring code in synchronous reads | 1K, 106 ms | 396K, 8 ms | 283K, 3 ms | 350K, 4 ms | 274K, 4 ms |
| + 16 bad ring consumers that sleep 5 ms | 1K, 126 ms | 406K, 8 ms | 294K, 4 ms | 358K, 5 ms | 287K, 4 ms |
| + bad ordinary code that sleeps | 263K, 61 ms | 285K, 8 ms | 289K, 3 ms | 268K, 63 ms | 286K, 4 ms |
| + bad ordinary code that computes | 236K, 50 ms | 265K, 8 ms | 265K, 2 ms | 247K, 50 ms | 260K, 3 ms |
| + bad ordinary code that waits on an event | 271K, 63 ms | 287K, 7 ms | 291K, 3 ms | 274K, 63 ms | 292K, 4 ms |
| + bad ordinary code in synchronous reads | 276K, 51 ms | 289K, 8 ms | 283K, 3 ms | 272K, 51 ms | 290K, 4 ms |
| + 16 bad ordinary consumers that sleep 5 ms | 287K, 16 ms | 287K, 7 ms | 289K, 2 ms | 287K, 16 ms | 282K, 3 ms |
| + bad ordinary code that waits for its own pool | deadlock | 268K, 7 ms | 265K, 4 ms | deadlock | |
| Good and bad ring code on the same rings | 1K, 126 ms | 1K, 65 ms | 1K, 126 ms | 1K, 126 ms | 1K, 126 ms |

| Linux | A | B | C | D | E |
|---|---:|---:|---:|---:|---:|
| Dependent flow, alone | 50K, <1 ms | 49K, <1 ms | 50K, <1 ms | 50K, <1 ms | 50K, <1 ms |
| Good consumers alone, ordinary code | 562K, 1 ms | 556K, 1 ms | 509K, 1 ms | 554K, 1 ms | 344K, 1 ms |
| Good consumers alone, ring code | 592K, 1 ms | 595K, <1 ms | 599K, <1 ms | 606K, <1 ms | 575K, 1 ms |
| + bad ring code that sleeps | 73K, 199 ms | 545K, 5 ms | 517K, 1 ms | 541K, 1 ms | 357K, 1 ms |
| + bad ring code that computes | 204K, 199 ms | 519K, 4 ms | 523K, 3 ms | 519K, 1 ms | 329K, 1 ms |
| + bad ring code in synchronous reads | 1K, 100 ms | 511K, 5 ms | 527K, 1 ms | 514K, 3 ms | 329K, 1 ms |
| + 16 bad ring consumers that sleep 5 ms | 2K, 31 ms | 542K, 5 ms | 503K, 1 ms | 559K, <1 ms | 352K, 1 ms |
| + bad ordinary code that sleeps | 451K, 51 ms | 511K, 5 ms | 497K, 2 ms | 459K, 51 ms | 358K, 1 ms |
| + bad ordinary code that computes | 498K, 50 ms | 563K, 5 ms | 519K, 3 ms | 502K, 50 ms | 333K, 1 ms |
| + bad ordinary code in synchronous reads | 460K, 51 ms | 543K, 4 ms | 525K, 1 ms | 461K, 51 ms | 330K, 1 ms |
| + 16 bad ordinary consumers that sleep 5 ms | 237K, 6 ms | 263K, 4 ms | 338K, 5 ms | 257K, 6 ms | 214K, 5 ms |

**What the campaign says.**

- **Throughput**: B and D keep A's figures everywhere. C pays 29 % (Windows) and 14 % (Linux) at 256 callers, 41 % and
  77 % next to a busy thread pool, 19 % and 9 % for good consumers alone. E gains on C at 256 callers and loses the
  most next to a busy pool: a posted operation waits for the ring's next completion.
- **Bad ring code**: A collapses (1K to 204K reads per second, 100 to 200 ms); B, C and D hold, D best on Windows
  (322K to 419K, 3 to 5 ms).
- **Bad ordinary code**: B and C hold (5 to 8 ms and 2 to 4 ms at worst); A and D let it cost the others 50 to 63 ms,
  then 1 % of a ring's time (the hundred-times rule). Both deadlock when ordinary code waits synchronously for an
  operation of its own pool: the benchmark had to be killed, and the row was measured for B and C only.
- **Good and bad ring code on the same rings**: limit 2, for every option (B: 65 ms instead of 126).
- **The prototype's two unknowns**: `COOP_TASKRUN` cost nothing measurable on this bed (Linux 215K and 1,099K
  against A's 215K and 1,092K); B took a ring over 0 times a second under healthy load on Windows, 0 to 5 on Linux,
  4 to 12 next to bad code, with no visible cost.
- Measured only in the first campaign of the evening (C against `main`): scans, writers (1 and 16) and durable commits
  unchanged; next to a starved thread pool, about 500K reads per second (.NET 220).

**Decided on 5 December**: D, on these figures and on those of the fast device below, where C's hop divides the
throughput of ordinary code by three. The text of this spec still describes C (rules 2 and the limits) until that
change is made.

### On a fast device

The bed above hides the library's cost: the RAM-backed device with a 50 µs latency costs 12 to 15 µs of processor time
per read, to fio as to this library, and its memory-backed mode serializes requests under one lock (fio stops at 1.64M
reads per second with 8 jobs, 1.18M with 16). The ceiling is measured on a `null_blk` device that keeps no data
(`memory_backed=0`, completions in softirq), read as a raw block device, 4 KiB at queue depth 128 per ring or job.

**Where an operation's cycles go** (one ring, `perf` profiles and process times): writes to the null device cost 245 ns
under Linux, 180 ns of them in the kernel and about 65 ns in the library, the runtime and the benchmark's loop
(fio with the same recipe: 297 ns, 109 in user mode); 450 ns under Windows, 76 % in the kernel. A 4 KiB read with
`O_DIRECT` from XFS is 95 % kernel.

**Prepared resources** (alternated passes, each against its absence):

| Change | Gain |
|---|---:|
| The ring's buffers registered (Linux): no page pinning per read | +29 % raw device, +8 to +12 % XFS |
| Unbuffered files opened with `O_NOATIME`, as fio does (no access-time check per read) | +5 to +6 % |
| `RingMemory` registered with the rings that use it (Linux) | +24 % |
| The ring's buffers registered (Windows, NVMe) | +3 to +4 %, 0.4 to 0.8 µs less processor time per read |

**Ring code, leased reads** (reads per second; fio with registered files and buffers, `O_NOATIME`):

| Rings or jobs | Before | After | fio |
|---|---:|---:|---:|
| 1 | 1.02M | 1.42M | 1.42M |
| 4 | 4.0M | 5.5M | 5.17M |
| 8 | 7.3M | 10.4M | 10.7M |
| 16 | 11.9M | 15.1M | |

Into a `RingMemory`: 1.40M, 5.42M, 9.8M at 1, 4 and 8 rings (1.12M and 4.35M unregistered). At 16 rings the file's
shared use count costs 16 % (an experiment without it: 17.5M).

**Ordinary code** (callers on the thread pool, reads per second and processor time per read):

| | 16 callers | 256 callers |
|---|---:|---:|
| .NET, blocking `pread` (it never blocks on this device) | 5.7M | 5.8M to 6.4M |
| Hand-off (C, the default of this branch) | 3.6M to 5.2M, 2.5 to 3.8 µs | 3.6M to 4.2M, about 4 µs |
| Adaptive mode (D) | 1.8M to 2.7M, 1.0 µs | 12.3M to 13.0M, 1.15 µs |
| Ring code | 8.0M to 8.4M | 14.8M |

A profile of the hand-off at 256 callers: half the processor time in the rings, half in the pool's workers; waking
threads about 13 % (`try_to_wake_up` and the scheduler's locks), the pool's high-priority queue about 7 %. Two thread
crossings per operation, which the 50 µs bed hid behind the device. The adaptive mode at 16 callers reads less for a
quarter of the processor time: the adaptive rings gather the flows on fewer rings, a policy tuned on the 50 µs bed.

**Tests**: 203 on each runtime: Windows 191 passed, 12 skipped (Linux only), on .NET 8, 10 and 11; Linux 199 passed, 4
skipped, on io_uring and on the fallback engine. They include 28 for the contract (seven ways to hold a thread, from
ordinary code and from ring code; code rings; held rings and their reports), the analyzer's, and one for registered
caller memory (more blocks than places, places freed and taken again, slices, writes). One time-sensitive test
(`HeldRingTests`, a held ring reported while it lasts) failed once on .NET 8 in a full run, and passed in five runs
alone and two full runs since.

**Found on the way**: a direct call on a file without a position (a FIFO) failed with `ESPIPE`; it was hidden in
`main` by the five solo operations a ring waits for before calling directly.

### After the decision: D hardened

Linux, WSL 2 (16 cores), 5 and 6 December 2026; each change against the previous build or behind an internal option,
alternated passes. The first measurements of 6 December were taken while the host had no free memory left (the VM's
memory paged out): they were thrown away, and the figures below come from a quiet machine, after an A/A run (16
callers ±6 %, 256 callers ±2 %, 1 caller ±2.5 %).

| Change | What it fixed | Measured |
|---|---|---|
| Held service ring reported and contained | A deadlock of ordinary code on its ring froze the application progressively (40 consumers of 64 stuck in 20 s); a ring held by blocking code went unseen | Detected within 25 ms, new flows routed around (32 new flows × 20 reads pass in less than 1.5 s, test); healthy load unchanged. Direct calls count as progress: without that, a flow alone on its ring was reported held for its whole run |
| Regulation by CPU time | With io_uring a ring submits and completes in the call it sleeps in, and a direct call counted as a wait: two rings at their ceiling seemed half idle, and 16 callers stayed on 2 rings | 16 callers on a device that answers at once: 2.5M to 2.8M → 6.5M to 7.8M (C 3.8M to 4.7M); 1 and 256 callers, 50 µs, `i.busy`, `gc.c256`, `i.work`: unchanged |
| Backoff by method for blocks | One blocking method held some ring several times a second, each ring it held stopped inlining everyone's code | 64 good consumers next to 4 that block 50 ms: 55 to 93 → 6 to 9 slow reads a second, 557K to 606K → 820K to 870K reads (C 645K to 690K); healthy load unchanged. Without the 25 ms threshold, spurious overruns of the shared method brought 256 callers from 10M to 3.5M |
| Debt on busy rings | Code computing 150 to 400 µs after each read was neither suspended nor counted, and held dense rings at every turn | 4 rings of 17 flows: 193K to 218K → 440K to 490K at 300 µs, 286K → 440K to 456K at 150 µs (C 543K to 562K); 16 rings and healthy load unchanged. Applied on every ring, it cost 16 rings 9 % |
| Thread state reset | A name, priority or foreground state set by ordinary code stayed for the next caller | Tests; 1, 16, 256 callers and ring code unchanged |

Tried and dropped: moving flows off a ring at its ceiling towards rings with room (faster to settle at start, 5 % fewer
reads and 7 % more CPU once settled); an overrun at two budgets (does not see 150 µs).

Found on the way: at 256 callers on the fast device, the same build reads 10.1M to 10.5M or 11.3M to 12.9M depending
on one allocation more or less before the pool is created, a stable mode for a given sequence of allocations. Likely
false sharing between fields a ring writes at each operation and fields other threads read; to be isolated (the
hot-path work after the merge). Until then, an A/B at 256 callers compares variants built the same way.

## Alternatives considered and dropped

| Idea | Why not |
|---|---|
| Take the ring over when its thread is held (the prototype) | See [What the prototype taught](#what-the-prototype-taught). |
| The strict isolation as the default on service rings (option C, the first version of rule 2) | Measured on both systems: a hop per completion costs 14 % to 29 % of the reads at 256 callers on real disks, half of them at 16 callers on a fast device, and the adaptive mode, hardened (step 7), keeps more throughput than it next to misbehaving callers too. Its strengths stay as an option: no caller can delay another, and no deadlock of a ring by ordinary code. |
| Hand continuations over in batches (H1) | No gain with 256 callers (700K with and without): the cost is not the pool's queue. |
| A service ring that spins for the operations coming back after a hand-off | Nothing with 1 and 16 callers (they come back after more than 30 µs), 7 % fewer reads with 256. |
| Post to a sleeping ring with operations in flight without waking it | Built as the internal option `LazyWake` (option E above) and measured on both systems: +13 % over the hand-off with 256 callers on Windows, but −46 % (Windows) and −44 % (Linux) next to a busy thread pool, −32 % for good consumers alone on Linux. A posted operation waits for the ring's next completion. |
| Spill the next operation of a loaded ring to an idle one (Windows, built and removed on 6 December) | One flow with 32 reads in flight on the NVMe drive: 136K → 216K reads/s, for 8.4 → 28.8 µs of CPU per read (1.1 → 6.2 cores busy): each read gained cost 64 µs of CPU, 7.6 times a normal read. It paid only because this machine's kernel spends 7.6 µs per read (BitLocker and an endpoint security agent); on Linux an earlier form took one flow from 1.34M to 0.51M. Large operations spread this way reached the drive out of order (14.6 → 11 GB/s). Against the rule kept since: a flow uses one processor at most, and a gain must not cost more than three times the CPU of a normal operation. |
| A ring that spins before it sleeps when it has operations in flight (Linux, `AdaptiveSpinLimit`, 200 µs; on by default from the Linux port to 6 December, off since) | On the 50 µs test bed, 16 callers read 22 % more for twice the CPU per read (5.2 → 11.1 µs: 37 µs of CPU per read gained, seven times a normal read), one flow with 32 reads in flight 26 % more for 13 % more CPU per read; on a device that answers at once, nothing (16 callers 8.0M with or without, 256 callers 14.3M to 14.7M). A ring that waits does not use a processor, and the gain is most likely the VM's expensive wake-ups (16 µs of a read at 16 callers): to measure again on a physical machine. |
| Poll the completion of a ring's direct call instead of sleeping in the kernel (Windows, built and removed on 6 December) | One flow at queue depth 1: 58.9 → 54.8 µs per read, for 20 → 45 µs of CPU per read (0.35 → 0.8 core while the flow waits for the device): 370 µs of CPU per read gained, 18 times a normal read. A ring that waits does not use a processor. |
| Admit the flows that proved short (a probation per call site) | What a flow did a thousand times says nothing of the next time. A table per site, and the same incident, later. |
| Pump the ring from inside a managed wait | Covers cases 2 and 4 only, and runs continuations nested in a wait. The notification is kept to report, not to repair. |
| Throw when ring code enters a wait | Sees managed waits only, and cannot know whether the wait will be long. Possible later as a development switch. |
| The kernel ring stays with its thread and only the ring's bookkeeping moves | Keeps `SINGLE_ISSUER`, but still needs the takeover protocol, plus the completions left in the old kernel ring. Never measured. (An earlier version of this table gave a wrong reason: the library registers no files.) |
| `SQPOLL`: a kernel thread submits | Not an answer to this problem: completions still need a thread that resumes code. As a performance lever it costs a core (+32 % measured elsewhere, one kernel thread can serve several rings): a candidate for step 5, not for this design. |
| Wait for the kernel's thread identity handoff | It handles a *request* that blocks in the kernel, not application code that blocks in user space; and it is not merged. It confirms the direction: the answer to blocking is never a second issuer. |
| One thread per flow, synchronous I/O | No hop and a protected ring, at one thread per flow. |
| A watcher on a completion port, `Thread.Interrupt`, `CancelSynchronousIo` | Each reaches some waits and not others. |
| Reading or rewriting the application's code | Native code and ahead-of-time compilation: criterion 1. |
| Take the operations a held service ring has not submitted yet and issue them on another ring | They never reached the kernel, so moving them replays nothing; it would free the flows already waiting on a deadlocked ring. But the ring's local queues would become readable by its peers (one thread owns them today), and a direct call or a submission already made escapes it. Not built: routing around the held ring is enough in what was measured (6 December, Windows: no good consumer stuck in 25 s, against 41 out of 64 before). |
| Be told when ordinary code on a ring blocks (`SynchronizationContext.SetWaitNotificationRequired`) | The notification covers waits on wait handles, not the `Monitor` waits behind `Task.Wait`, `.Result` and `ManualResetEventSlim`, which are the ones that hold a ring; and the ring's context is removed while ordinary code runs inline (so that its later awaits do not come back to the ring), so the context would not be there to be told. |
| Issuing the stalled operations again on another ring | An operation issued twice: criterion 2. |

## Appendix: what the prototype measured

All on Windows 11, a shared machine, at the tag `prototype-ring-drivers`.

**Healthy load, alternated A/B against `main`.** Fifteen cases, three passes of a second: 0.95× to 1.09×, nothing
significant. Five passes on the most sensitive ones: null device, 2,151K to 2,071K writes per second (−4 %, under
the significance threshold, consistent with about 20 ns added per continuation); 256 callers on a real disk,
0.97× to 1.03×.

**Consumers.** Four rings; 64 good consumers; 4 bad ones that hold their thread 50 ms after each read. Reads per
second of the good consumers, medians of four alternated passes:

| Case | `main` | Prototype, no spare | Prototype |
|---|---:|---:|---:|
| Good consumers alone, ordinary code | 303K | 316K | 318K |
| Good consumers alone, ring code | 321K | 325K | 320K |
| Dependent flow (direct calls) | 40.9K | 40.5K | 40.8K |
| + bad ring code that sleeps | 1.1K (worst wait 126 ms) | 1.1K | 309.5K (8 ms) |
| + bad ring code that computes | 1.4K | 1.4K | 283K |
| + bad ring code that waits on an event | 1.1K | 1.1K | 306K |
| + bad ring code in synchronous reads | 0.9K | 0.9K | 326K |
| + bad ring code that waits for its own ring | deadlock | deadlock | 259K to 266K |
| + 16 bad ring consumers that sleep 5 ms | 1.1K | 1.1K | 312K |
| + bad ordinary code that sleeps | 239K (61 ms) | 241K | 249K (7.7 ms) |
| Good and bad ring code on the same rings | 1.3K | 1.3K | 1.5K |

Under this design the cases "+ bad ring code" are expected at the level of the good consumers alone, by
construction and without a delay of detection; the last line is unchanged, and is limit 2.

**The kernels.** The Windows I/O ring is not tied to a thread. On Linux 6.18, on one ring, a second thread
driving while the first is busy elsewhere (no `SINGLE_ISSUER`, `COOP_TASKRUN`):

| First thread is | Second thread's own read | First thread's pending completions |
|---|---|---|
| asleep | 0.19 ms | on time |
| computing | 0.16 ms | at the next tick |
| in a blocking pipe read | 0.14 ms | on time |
| in one synchronous 512 MiB read | (device busy) | when that read ends |

With `SINGLE_ISSUER` a second thread cannot submit (`EEXIST`). With `DEFER_TASKRUN` it does not see the
completions: under this design a synchronous wait of ring code for its own ring stays a deadlock (limit 3).

**The thread pool.** Workers blocked in a sleep, a lock or a synchronous read: the first replacement comes after
0.4 to 1 s, then one or two threads per second. `Task.Wait` is compensated at once.

**Processors.** In a model on two processors: a continuation that waits three seconds costs a third of the
throughput without takeover and almost nothing with it; one that computes costs the same third without, and still
a quarter with: its processor is gone in any design.

## Sources

- fio, [`t/io_uring.c`](https://github.com/axboe/fio/blob/master/t/io_uring.c): the peak benchmark of io_uring's
  author. One ring per thread, `SINGLE_ISSUER | DEFER_TASKRUN | COOP_TASKRUN | NO_SQARRAY`, batches of 32,
  registered buffers, files and ring.
- liburing wiki, [io_uring and networking in 2023](https://github.com/axboe/liburing/wiki/io_uring-and-networking-in-2023):
  why deferred task work, and why submitting and waiting are one call.
- `io_uring_setup(2)`: `DEFER_TASKRUN` requires `SINGLE_ISSUER`.
- The work branches of io_uring's author, read from their commit messages
  (`git.kernel.org/pub/scm/linux/kernel/git/axboe/linux.git`): batched task work (11.3M to 12.5M I/O per second
  on one core, by interrupts), lockless rings (requires `SINGLE_ISSUER`), thread identity handoff (RFC of
  September 2026: "what we can move is the identity"). None of these is merged.
- Jasny et al., VLDB 2026 ([arXiv 2512.04859](https://arxiv.org/abs/2512.04859)): "The recommended io_uring
  configuration uses DeferTR with single-issuer"; the cost model and the gains per lever quoted above.
- Seastar's reactor-stall detector: a report with a name beyond a threshold, at a bounded rate.
