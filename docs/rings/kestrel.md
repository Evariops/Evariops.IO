# Kestrel on the rings

How Evariops.IO.Rings.Kestrel serves ASP.NET Core's connections with io_uring, what it brings against Kestrel's own
sockets (epoll), and where it does not win. [Its README](../../src/Evariops.IO.Rings.Kestrel/README.md) says how to use it.

- [How it works](#how-it-works): [receiving](#receiving) · [where a request runs](#where-a-request-runs) · [sending](#sending) · [files](#files) · [the end of a connection](#the-end-of-a-connection)
- [What it brings](#what-it-brings) · [Where it does not win](#where-it-does-not-win) · [Measured and dropped](#measured-and-dropped)
- [Comparing it with Kestrel's sockets](#comparing-it-with-kestrels-sockets)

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

The ring resumes Kestrel's code where the bytes arrive, without a thread hop. The application's code runs there with a
`SynchronizationContext` of the library, which does two things.

**After an `await`, the request comes back to its ring**, with the connection it answers and the caches it filled. It promises no
more: the request goes on on the thread pool when the ring takes no code (a piece held it lately, or waits on it), or sleeps with
few connections to serve: waking it then costs more than the request gains there (138 µs per request and not 123, with one
connection whose requests call another server).

**When the code is about to block, the runtime tells the context** (a task's `Result`, a contended lock, a semaphore). The ring
does not wait with the code: from inside the wait it goes on accepting, receiving, sending and completing, and hands all code
to the thread pool, the one that is waited for included. While a request blocks, its ring serves the others at 11,000 requests per
second; without this it served none, for good if the request waited for something of its own ring.

- A wait of less than a millisecond, as most contended locks are, is simply done.
- A longer one is done by another thread, started for the first of them, and the ring sleeps as ever until it has work.
- A handle that the application waits for itself (`WaitHandle.WaitOne`) may be a mutex, which belongs to the thread that got it: the
  ring's thread does that wait, and looks at its connections in between, every 1 to 16 ms.
- Code that lives on the ring (`RingPool.Run`) never runs inside another's: it waits until the piece that blocks returns.

What a ring cannot know of (`Thread.Sleep`, a system call of a driver, a computation) holds it. It times what it runs. A piece of code
that held it for more than about 400 µs (computing, or blocked, but not preempted: the ring asks the kernel), or that blocked as
above, sends the code of all its connections to the thread pool for a hundred times as long. Whatever the application does, the
other connections of a ring lose about a hundredth of its time to it. This also covers the first requests of a process, whose
code is being compiled.

**A ring that code holds keeps no new connection waiting.** Another ring accepts in its place after 25 ms, and new connections go
to the rings that are free. Those that already live on the held ring wait for the end of that code: a connection does not move.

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

### Files

With `UseRingFiles`, or `SendFileAsync` on a `RingFile`, who reads depends on where the bytes are:

| The piece | What happens |
|---|---|
| 48 KiB or more, in the system's cache | It leaves from there (`sendfile`): nobody reads it, nobody copies it. Up to 1 MiB at once, in order with what was written before it. |
| smaller, in the cache | Read at once into the block that is sent. The kernel's calls to send pages cost more than the copy: 7 % more CPU at 32 KiB, 21 % less at 64 KiB. |
| not in the cache | A ring reads it into the block that is sent, 64 KiB at a time, and serves the others meanwhile. |
| after one that was not | Asked of the system beforehand, up to 1 MiB of what the response still needs: it is then in the cache in its turn. A client alone gets a large file from the disk 31 % faster; from 8 clients on it changes nothing. |
| of a file opened without `buffered: true` | Read by a ring, straight from the device, 64 KiB at a time. |

Kestrel's sockets read a file through a stream, into a buffer that is then copied to the response's, with a thread hop for each read.

Whether a piece is cached is asked with a read of one byte that refuses to wait, every 128 KiB. The file system of a container's image
(overlayfs) and tmpfs have no such read: there, what was read in the last ten seconds is taken as cached. Those of a server or a program (NFS,
FUSE) have none either, and nothing is supposed of them: a ring reads their files each time.

Over TLS, over HTTP/2, without a `Content-Length` or behind a compression, the bytes have to be seen: they are read into the
response, by the same rules.

### The end of a connection

A connection counts who uses its descriptor, and the last closes it: an abort that comes late never touches the socket of
another connection which was given the same number. An answer cut short ends with a reset, never with an orderly end that
would look like the end of the answer. A pool disposed under a running server ends its connections, then stops its rings.

## What it brings

.NET 11, HTTP/1.1 unless said otherwise, against Kestrel's sockets with their defaults: the percentages. "p99" of HTTP/2 is
the mean, all that `h2load` gives.

| Response, connections | Sockets: req/s · p50 · p99 · CPU | Rings: req/s | p50 | p99 | CPU per request |
|---|---|---|---|---|---|
| 13 bytes, 1 connection | 19K · 46 µs · 121 µs · 88 µs | 28K (+44 %) | 33 µs (−29 %) | 68 µs (−41 %) | 18.5 µs (−78 %) |
| 13 bytes, 16 | 121K · 109 µs · 4.2 ms · 11.6 µs | 386K (+233 %) | 32 µs (−70 %) | 99 µs (−98 %) | 5.0 µs (−58 %) |
| 13 bytes, 64 | 151K · 337 µs · 7.3 ms · 9.6 µs | 412K (+178 %) | 117 µs (−65 %) | 235 µs (−97 %) | 4.5 µs (−54 %) |
| 13 bytes, 256 | 168K · 1.3 ms · 6.5 ms · 9.6 µs | 357K (+91 %) | 669 µs (−49 %) | 1.2 ms (−71 %) | 5.5 µs (−41 %) |
| 13 bytes, 1,024 | 110K · 8.4 ms · 16 ms · 17.4 µs | 294K (+176 %) | 1.6 ms (−78 %) | 4.9 ms (−71 %) | 5.9 µs (−68 %) |
| 13 bytes, 256, by 16 in a pipeline | 1.27M · 1.7 ms · 5.7 ms · 1.5 µs | 2.07M (+70 %) | 1.0 ms (−42 %) | 3.6 ms (−24 %) | 0.9 µs (−41 %) |
| JSON, 64 | 158K · 342 µs · 3.6 ms · 11.5 µs | 328K (+102 %) | 155 µs (−54 %) | 1.4 ms (−63 %) | 5.8 µs (−49 %) |
| JSON, 256 | 164K · 1.4 ms · 4.0 ms · 11.3 µs | 351K (+109 %) | 652 µs (−50 %) | 1.9 ms (−62 %) | 5.3 µs (−51 %) |
| 4 KiB, 64 | 140K · 394 µs · 3.4 ms · 13.4 µs | 311K (+125 %) | 191 µs (−53 %) | 311 µs (−91 %) | 6.4 µs (−54 %) |
| 64 KiB, 32 | 41K · 671 µs · 4.6 ms · 40 µs | 138K (+227 %) | 148 µs (−78 %) | 311 µs (−94 %) | 13.3 µs (−68 %) |
| 1 MiB, 16 | 4.9K · 3.1 ms · 6.7 ms · 392 µs | 5.4K (+15 %) | 2.8 ms (−11 %) | 9.0 ms (+36 %) | 364 µs (−11 %) |
| 16 MiB, 4 | 210 · 18 ms · 32 ms · 9.1 ms | 372 (+72 %) | 11 ms (−38 %) | 19 ms (−40 %) | 5.3 ms (−40 %) |
| receive 4 KiB, 64 | 132K · 431 µs · 2.8 ms · 13.7 µs | 329K (+150 %) | 154 µs (−63 %) | 1.1 ms (−62 %) | 5.8 µs (−58 %) |
| receive 1 MiB, 16 | 3.5K · 3.9 ms · 12 ms · 492 µs | 8.2K (+137 %) | 1.7 ms (−55 %) | 3.1 ms (−70 %) | 222 µs (−55 %) |
| `Task.Yield`, 1 | 20K · 46 µs · 110 µs · 80 µs | 20K (+5 %) | 42 µs (−11 %) | 125 µs (+12 %) | 71 µs (−12 %) |
| `Task.Yield`, 64 | 144K · 387 µs · 3.9 ms · 11.6 µs | 172K (+21 %) | 274 µs (−25 %) | 4.1 ms (+6 %) | 10.2 µs (−16 %) |
| `Task.Delay(1)`, 256 | 62K · 4.0 ms · 6.5 ms · 16.5 µs | 62K (level) | 4.0 ms (−1 %) | 6.3 ms (−3 %) | 11.7 µs (−29 %) |
| 100 µs of computing, 64 | 17K · 3.8 ms · 7.9 ms · 118 µs | 18K (+10 %) | 3.4 ms (−10 %) | 6.1 ms (−18 %) | 108 µs (−9 %) |
| a connection per request, 64 | 40K · 1.2 ms · 4.9 ms · 38 µs | 65K (+63 %) | 530 µs (−59 %) | 2.8 ms (−42 %) | 25 µs (−33 %) |
| TLS, 64 | 112K · 497 µs · 4.5 ms · 14.4 µs | 228K (+92 %) | 237 µs (−47 %) | 2.5 ms (−45 %) | 8.6 µs (−39 %) |
| HTTP/2, 16 of 16 streams | 357K · 660 µs · 660 µs · 4.3 µs | 359K (+1 %) | 657 µs (+2 %) | 657 µs (+2 %) | 4.5 µs (+5 %) |
| HTTP/2, 64 of 1 stream | 101K · 586 µs · 586 µs · 15.6 µs | 160K (+52 %) | 382 µs (−32 %) | 382 µs (−32 %) | 12.1 µs (−22 %) |

Two other ways to serve the same load, against the same sockets. *Tuned*: `UnsafePreferInlineScheduling`, completions
inline and two epoll threads, the most Kestrel's sockets offer for short requests; code that blocks then stops the other
connections, and it allocates 145 bytes per request. *Always on the pool*: the rings with `ResumeOnThreadPool`.

| | Sockets, tuned: req/s | CPU | Rings, always on the pool: req/s | CPU |
|---|---|---|---|---|
| 13 bytes, 1 connection | +41 % | −76 % | +6 % | −18 % |
| 13 bytes, 16 | +98 % | −29 % | +15 % | +21 % |
| 13 bytes, 64 | +53 % | −12 % | +39 % | −10 % |
| 13 bytes, 256 | +18 % | +0 % | +54 % | −29 % |
| 13 bytes, 1,024 | +7 % | −6 % | +102 % | −54 % |
| 13 bytes, 256, by 16 in a pipeline | −77 % | +337 % | +13 % | −8 % |
| JSON, 64 | −17 % | +28 % | +15 % | −15 % |
| JSON, 256 | −26 % | +39 % | +51 % | −36 % |
| 4 KiB, 64 | +6 % | +0 % | +7 % | −15 % |
| 64 KiB, 32 | +62 % | −25 % | +108 % | −52 % |
| 1 MiB, 16 | −3 % | +4 % | +18 % | −12 % |
| 16 MiB, 4 | +2 % | −2 % | +75 % | −42 % |
| receive 4 KiB, 64 | −5 % | +16 % | +36 % | −30 % |
| receive 1 MiB, 16 | −18 % | +36 % | +163 % | −60 % |
| `Task.Yield`, 1 | +6 % | −4 % | +13 % | −14 % |
| `Task.Yield`, 64 | −10 % | +11 % | +23 % | −14 % |
| `Task.Delay(1)`, 256 | −0 % | +7 % | −1 % | −24 % |
| 100 µs of computing, 64 | −2 % | +3 % | +8 % | −6 % |
| a connection per request, 64 | −0 % | +9 % | +77 % | −36 % |
| TLS, 64 | +3 % | +7 % | +44 % | −19 % |
| HTTP/2, 16 of 16 streams | −45 % | +135 % | −3 % | +7 % |
| HTTP/2, 64 of 1 stream | −10 % | +33 % | +71 % | −32 % |

Allocations, collections and memory, sockets first. A connection that waits costs 2.9 KB, against 6.4 KB (5,000 of them, one
request made on each).

| | Allocated per request: sockets, rings | Pauses per 1,000 requests | Memory |
|---|---|---|---|
| 13 bytes, 1 connection | 1 B, 0 B | 0, 0 µs | 44, 46 MB |
| 13 bytes, 16 | 1 B, 0 B | 0, 0 µs | 50, 49 MB |
| 13 bytes, 64 | 3 B, 2 B | 0, 1 µs | 51, 50 MB |
| 13 bytes, 256 | 9 B, 7 B | 5, 0 µs | 56, 63 MB |
| 13 bytes, 1,024 | 53 B, 16 B | 36, 5 µs | 78, 80 MB |
| 13 bytes, 256, by 16 in a pipeline | 1 B, 1 B | 0, 0 µs | 74, 70 MB |
| JSON, 64 | 82 B, 84 B | 10, 17 µs | 78, 62 MB |
| JSON, 256 | 89 B, 87 B | 32, 13 µs | 80, 87 MB |
| 4 KiB, 64 | 3 B, 13 B | 0, 2 µs | 76, 88 MB |
| 64 KiB, 32 | 1,306 B, 1 B | 356, 0 µs | 66, 89 MB |
| 1 MiB, 16 | 7,251 B, 472 B | 1276, 0 µs | 84, 95 MB |
| 16 MiB, 4 | 627,266 B, 187,673 B | 39671, 17330 µs | 154, 128 MB |
| receive 4 KiB, 64 | 123 B, 134 B | 10, 28 µs | 155, 111 MB |
| receive 1 MiB, 16 | 767 B, 311 B | 169, 107 µs | 71, 78 MB |
| `Task.Yield`, 1 | 178 B, 285 B | 17, 71 µs | 87, 77 MB |
| `Task.Yield`, 64 | 300 B, 318 B | 50, 69 µs | 77, 79 MB |
| `Task.Delay(1)`, 256 | 504 B, 506 B | 81, 102 µs | 98, 107 MB |
| 100 µs of computing, 64 | 23 B, 15 B | 0, 0 µs | 99, 97 MB |
| a connection per request, 64 | 10,786 B, 6,721 B | 868, 742 µs | 83, 97 MB |
| TLS, 64 | 5 B, 100 B | 0, 13 µs | 111, 110 MB |
| HTTP/2, 16 of 16 streams | 8 B, 8 B | 0, 0 µs | 116, 122 MB |
| HTTP/2, 64 of 1 stream | 84 B, 89 B | 12, 12 µs | 128, 132 MB |

These figures come from a virtual machine (4 processors of a Xeon at 2.3 GHz, kernel 6.18), the server on two of them and the
load on the two others, through the loopback: they measure the software, without a network card, its interrupts or its
distance. The server is saturated in most rows: its latency is then the inverse of its throughput. Differences below 10 % come and
go from one run to the next, more for a p99. Nothing was measured on arm64, nor on a machine of many processors.

## Where it does not win

- **HTTP/2 with many streams on few connections**: level, for 5 % more CPU. The work is in Kestrel's streams, on the thread pool.
- **A request that ends on the thread pool** (after an `await` that suspends): 5 to 21 % more requests, not twice as many, and a
  p99 6 to 12 % higher. With one connection it allocates 100 bytes more per request.
- **Large responses of 1 MiB**: 15 % more, with a p99 that was 36 % above in this campaign and 30 % below in the one before.
- **Code that computes** (100 µs per request) gains what the transport cost: 10 %.
- **Memory while serving**: up to 23 MB more, the buffers the rings lend (16 MiB per ring at most, kept once allocated).
- **`ResumeOnThreadPool` with few connections**: 16 connections cost 21 % more CPU per request than on the sockets, for 15 % more
  requests.

## Measured and dropped

| Idea | Result |
|---|---|
| Resuming requests on their ring with the context of the code that lives there (`RingPool.Run`) | A request that blocks on an asynchronous method then waits for the thread it blocks: a deadlock, in code that is correct everywhere else in ASP.NET Core. Hence [a context of their own](#where-a-request-runs), under which the ring goes on. |
| Learning of the end of a wait through an `eventfd` registered on the ring, rather than with a second thread | The kernel (6.18) signals it up to 20 ms late: 50 requests per second served during a wait, not 11,000. |
| Sending small files from the cache without a copy | 7 % more CPU than reading them, up to 32 KiB. |
| Mapping files into memory, or `splice`, rather than `sendfile` | A mapping costs what reading does; `splice` is level with `sendfile`. |
| Asking the kernel which pages of a file are cached (`cachestat`) | Refused to who does not own the file, as most services do not own what they serve. |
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
