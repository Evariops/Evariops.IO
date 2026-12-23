# Kestrel on the rings

How Evariops.IO.Rings.Kestrel serves ASP.NET Core's connections with io_uring, and how to compare it with Kestrel's own
sockets (epoll). [Its README](../../src/Evariops.IO.Rings.Kestrel/README.md) says how to use it.

- [How it works](#how-it-works): [receiving](#receiving) · [where a request runs](#where-a-request-runs) · [sending](#sending) · [the end of a connection](#the-end-of-a-connection)
- [Measured and dropped](#measured-and-dropped) · [Comparing it with Kestrel's sockets](#comparing-it-with-kestrels-sockets)

## How it works

A connection lives on one *code ring* of a `RingPool` ([the rings that host code](design.md#the-pieces)) from its accept to
its end; a new one goes to the ring that carries the fewest. The listener is one operation on one ring, that accepts for as
long as the address is bound (a multishot accept).

Kestrel asks a transport for a `PipeReader` and a `PipeWriter`. Its sockets put a `Pipe` behind each: a lock at every step,
a copy of the bookkeeping on both sides, and a thread hop between the two halves. Here the reader and the writer are the
connection's own, over the memory the kernel fills and sends, and each hands over to the ring with one atomic operation.
As everywhere in the library, [there is no lock](design.md#no-lock).

### Receiving

One operation per connection receives for as long as the reader follows (a multishot receive). The kernel takes a buffer
when it has bytes to put there, among those the ring lends to all its connections:

- **A connection that waits holds no buffer.** Ten thousand idle connections cost what Kestrel keeps for each, and nothing
  of the transport's.
- **Kestrel reads where the kernel wrote.** Nothing is copied, except the start of a request that waits for its end: it
  moves to memory of the connection's own, so that a slow client keeps no shared buffer.
- **From Linux 6.12 a 64 KiB buffer is filled by one receive after the other**: small requests lie side by side in a few
  buffers, which stay in the processor's cache. Before, each receive takes a 16 KiB buffer.
- **How many buffers a ring lends follows the need**, from 2 (128 KiB) to 256 (16 MiB): it doubles when the kernel ran
  out. When every one is being read, a connection receives into memory of its own rather than wait.

Past `MaxReadBufferSize` bytes that the application has not looked at, the receive is cancelled, and the client waits, as
the kernel's own buffer fills. It starts again once half of them were looked at. As with a `Pipe`, bytes looked at and
not consumed do not count: a message larger than the limit is still received whole.

### Where a request runs

The ring resumes Kestrel's code where the bytes arrive, without a thread hop. It does so
**without the ring's synchronization context**: after an `await` that suspends, the request goes on wherever the awaited
operation completes, as in any ASP.NET Core application. A `.Result` on such a method blocks a thread; it never waits for
that very thread. One wait does not end: for code that reads or writes a file through the same `RingPool`, which only the ring
that is held could complete. It freezes the connections of that ring for good. Such code must be awaited, as
[everywhere in the library](guide.md#ordinary-code-resumed-on-the-ring-the-default); with `ResumeOnThreadPool` a request never holds a ring.

A ring times what it runs. A piece of code that held it for more than about 400 µs (computing, or blocked, but not
preempted: the ring asks the kernel) sends the code of all its connections to the thread pool for a hundred times as long.
Whatever the application does, the other connections of a ring lose about a hundredth of its time to it. This also covers
the first requests of a process, whose code is being compiled.

A file read through the same `RingPool` completes on the ring that serves the request, which goes on there.

A ring looks at what other threads gave it (a new connection, a response written on the thread pool) after each batch of 32
completions, and at the rest of its work after eight. Before that rule, the peers of a busy ring kept its completions coming,
and a request waited for up to 489 ms with 64 connections that each compute for 100 µs; the longest wait is now under 35 ms, with the
same throughput.

### Sending

What the application writes goes to pinned blocks, 4 KiB for the first of a response and 64 KiB for the next, and is sent
from there. Who sends depends on who flushes:

| The flush comes from | Who sends | Why |
|---|---|---|
| the ring | the ring, at the end of its batch of completions | Everything one piece of code flushes leaves in one send, and the sends of all connections in one system call. |
| another thread, now and then | that thread, at once | Waking the ring for one response costs more than sending it: 41 µs per request and not 81, with one connection. |
| another thread, while the ring is awake, or serves a crowd | the ring | One wake-up, or none, for many responses. |
| other threads, in bursts (the streams of an HTTP/2 connection) | the thread pool, once those that write had their turn | One send for many streams. |

A flush whose bytes still wait for their sender is written on in the same block, from any thread: a hundred responses
leave as one run of bytes. A large response leaves by pieces of 64 KiB while the rest is written, in memory just used. When
the socket is full the ring waits for room, and the writer's `FlushAsync` waits past `MaxWriteBufferSize`.

### The end of a connection

A connection counts who uses its descriptor, and the last closes it: an abort that comes late never touches the socket of
another connection which was given the same number. An answer cut short ends with a reset, never with an orderly end that
would look like the end of the answer. A pool disposed under a running server ends its connections, then stops its rings.

## Measured and dropped

| Idea | Result |
|---|---|
| Resuming requests with the ring's synchronization context, so that they come back to the ring after every `await` | Faster when an `await` only yields. But a request that blocks on an asynchronous method then waits for the thread it blocks: a deadlock, in code that is correct everywhere else in ASP.NET Core. |
| Always sending from the ring | Twice the latency with one connection whose requests end on the thread pool (81 to 93 µs, not 41 to 47): the ring has to be woken for each response. |
| Letting the ring sleep until several packets came (`min_wait_usec`, Linux 6.12), for HTTP/2 with many streams | 5 to 8 % fewer requests per second, 11 to 22 % more CPU, for waits of 20, 50 and 100 µs. |
| Sending from the ring with a system call per connection rather than with its next submission | Level. The submission is kept: one system call, whatever the number of connections. |
| Sending what is ready before the end of a batch that takes long | Level for short requests; a tenth of the throughput lost for those that compute for 100 µs, one system call each. |
| A block of its own for each flush that comes from another thread | HTTP/2 with many streams took 10 % more CPU than Kestrel's sockets: the kernel walked through a list of small pieces. Written on in the same block, 1 %. |
| Reading files by plain calls on a ring that carries several connections, as a ring does for [a single flow](design.md#single-flows-direct-calls) | Dropped without a measure of speed: what the other connections had written waited for the device. |

## Comparing it with Kestrel's sockets

`bench/Evariops.IO.Rings.Kestrel.Bench` is a server that runs on either transport, and `compare.py` measures them in turn on
one Linux machine: requests per second, latency, CPU and allocation per request. It needs `wrk`, and `h2load` for HTTP/2.

```sh
dotnet build bench/Evariops.IO.Rings.Kestrel.Bench -c Release -f net11.0
bench/Evariops.IO.Rings.Kestrel.Bench/compare.py plain1 plain64 b64k h2 idle
```
