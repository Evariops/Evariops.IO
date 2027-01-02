# Kestrel on the rings

How Evariops.IO.Rings.Kestrel serves ASP.NET Core's connections with io_uring, what it brings against Kestrel's own
sockets (epoll), and where it does not win. [Its README](../../src/Evariops.IO.Rings.Kestrel/README.md) says how to use it.

- [How it works](#how-it-works): [receiving](#receiving) · [where a request runs](#where-a-request-runs) · [sending](#sending) · [files](#files) · [large pieces of memory](#large-pieces-of-memory) · [calls to other servers](#calls-to-other-servers) · [the end of a connection](#the-end-of-a-connection) · [when the thread pool waits](#when-the-thread-pool-waits)
- [What it brings](#what-it-brings) · [Where it does not win](#where-it-does-not-win) · [Measured and dropped](#measured-and-dropped)
- [Comparing it with Kestrel's sockets](#comparing-it-with-kestrels-sockets)

## How it works

A connection lives on one *code ring* of a `RingPool` ([the rings that host code](design.md#the-pieces)); a new one goes to a ring that
carries no more than its share, and [stays there](#where-a-connection-lives) as long as that ring can serve it. The listener is one operation on one ring, that
accepts for as long as the address is bound (a multishot accept).

One ring that accepts for all the others ends up with more to do than they have: at 180,000 connections a second it worked 82 % of the time, and the
fifteen others 57 %. So a ring that accepts 64 connections in a row without sleeping has another one listen on the address beside it (`SO_REUSEPORT`), one for
four rings at most: a server that its clients do not rush keeps one, and the kernel deals the connections out between those there are. The first
has the address for itself, so that one in use is refused as ever, and no other program can share it, until a second ring joins. When another cannot join (no descriptor or no thread left), those there
are go on, and the server's log says why, once for each address.

The rings accept no more than the server takes: once as many connections wait for it as the backlog says, they stop, and the kernel keeps the next ones, then refuses. Nothing is received
from a connection before it is taken. Without this, 200 clients of a server that took none of them cost it 191 MB, with a backlog of 16.

Nor do connections take the last descriptors that the process may have (`RLIMIT_NOFILE`): a sixteenth of them, from 32 to 1,024, are left to the rest of it, and the kernel keeps the connections that come then until others have left. .NET opens a
file for each thread that it makes, and ends the process when it cannot. With 1,024 descriptors, 1,300 clients that stay were the end of every server tried, on these rings as on .NET's sockets; now they wait. The log says so, and
`evariops.io.rings.accept_failures` counts it. Nothing is counted for that: the number of a descriptor is the lowest that is free.

Kestrel asks a transport for a `PipeReader` and a `PipeWriter`. Its sockets put a `Pipe` behind each: a lock at every step,
a copy of the bookkeeping on both sides, and a thread hop between the two halves. Here the reader and the writer are the
connection's own, over the memory the kernel fills and sends, and each hands over to the ring with one atomic operation.
The connections are those of [Evariops.IO.Rings.Network](../../src/Evariops.IO.Rings.Network/README.md), which knows nothing of ASP.NET Core. Kestrel
wants an object of a class of its own for each: one stands beside the connection, and Kestrel reads and writes past it.
As everywhere in the library, [there is no lock](design.md#no-lock).

### Where a connection lives

A ring serves what it receives, where it is: nothing changes thread, and the caches are warm. But connections are not equally busy. When
several that compute share a ring, they are served one after the other, whatever the other rings have to do.

So a connection can move, by one rule. **A ring that runs 16 pieces of code in a row without sleeping, for several connections, while another
ring sleeps, gives that one a connection.** The other serves the request at hand at once, and the connection lives there from then on: what it
receives next arrives there, and its data with it. When every ring has its share, nothing moves any more.

- **Nothing is timed**, and nothing is remembered of a connection: a ring with more than it can serve does not sleep, whatever its requests
  are. A piece of code pays for a count.
- **A ring takes a connection only if it had time**: it woke for one connection last time, or for none. One that has as much to do as the
  others sleeps for a moment too.
- **One connection alone never moves**: it would keep any ring as busy.
- What is under way keeps the connection where it is (a send, a reader that is behind): it is given again if need be.
- A ring whose code goes to the thread pool ([below](#where-a-request-runs)) neither gives nor takes: it does not lack time.
- **It costs the same with four rings and with a hundred.** A ring that wakes, serves and sleeps touches nothing but its own memory. Only one that
  is short of sleep looks at the others, once for 16 pieces of code.
- **What is given is taken.** The ring that is called looks before it runs anything else, and the one that gave sleeps meanwhile if it has nothing
  else to do. Should the first not be able to take it, it calls the next, the giver among them.

Eight connections of one ring, whose requests each compute for 100 µs, against the same without the rule:

| Processors for the server | Requests/s | p50 | CPU per request |
|---|---|---|---|
| 16 | 9.4K → 64K | 748 → 117 µs | 104 → 106 µs |
| 4 | 9.4K → 37K | 748 → 214 µs | 104 → 104 µs |
| 2 | 9.4K → 19K | 747 → 331 µs | 103 → 104 µs |

It takes some twenty moves at the start, then none. Short requests are served as before: on 2, 4 and 16 processors, with 16, 64 and 256
connections, neither their number, nor the median, nor the CPU changed by more than 3 %.

What it does not do: a request still waits for the piece of code that its ring runs already, however long, and processors that are all at
work are shared more evenly, not multiplied.

### Receiving

One operation per connection receives for as long as the reader follows (a multishot receive). The kernel takes a buffer
when it has bytes to put there, among those the ring lends to all its connections:

- **A connection that waits holds no buffer.** Ten thousand idle connections cost what Kestrel keeps for each, and nothing
  of the transport's.
- **Kestrel reads where the kernel wrote.** Nothing is copied, except the start of a request that waits for its end: it
  moves to memory of the connection's own, so that a slow client keeps no shared buffer.
- **A buffer of 64 KiB is filled by one receive after the other**: small requests lie side by side in a few buffers, which stay in the processor's cache.
- **How many buffers a ring lends follows the need**, from 2 (128 KiB) to 256 (16 MiB): it doubles when the kernel ran
  out. When every one is being read, a connection receives into a block of its own rather than wait: once it has bytes to receive,
  and one receive behind the other in the same block for as long as its reader does not follow.

**With thousands of connections, the ring asks for memory ahead.** What the transport and Kestrel keep for a connection has left the
processor's caches by the time it speaks again, and each line of 64 bytes read from further away takes 0.2 µs, one after the other: a request
of 13 bytes takes 0.9 µs of managed code with 64 connections, and 3 with 4,096. A batch of completions says whose turn comes
next. While the ring serves one connection, it has the processor fetch what the next ones will need: the transport's objects, then Kestrel's own for
the connection. That takes 8 to 11 % off the CPU per request with 4,096 connections, 3 to 4 % with 1,024, and changes nothing with 64
or with one. On x64 only: .NET gives no such instruction on arm64.

**The kernel may keep the end of a connection to itself.** A receive that stays armed takes the last bytes, and goes back to
waiting without a look at the reset that came behind them: up to Linux 6.18 and its updates of spring 2026
([CVE-2026-23473](https://nvd.nist.gov/vuln/detail/CVE-2026-23473)) whenever both are there as it looks, and since then when
more than 33 pieces wait as the receive is armed (seen on 6.18.44 and 7.0: a client that leaves in the middle of a large
upload). The reader would wait for ever, and the connection never be closed. A ring therefore asks the kernel, once a second
at most and in one call for all of them, which of the connections that said "bytes, and nothing left" hung up since; those
receive anew, and are told the end. A receive pays one comparison for this.

Past `MaxReadBufferSize` bytes that the application has not looked at, the receive is cancelled, and the client waits, as
the kernel's own buffer fills. It starts again once half of them were looked at. As with a `Pipe`, bytes looked at and
not consumed do not count: a message larger than the limit is still received whole. A piece counts for 256 bytes at least,
for each has an object of its own: what a client can make the server hold is about the limit, however small the pieces it sends.

### Where a request runs

The ring resumes Kestrel's code where the bytes arrive, without a thread hop. The application's code runs there with a
`SynchronizationContext` of the library, which does two things.

**After an `await`, the request comes back to its ring**, with the connection it answers and the caches it filled. It promises no
more. The request goes on on the thread pool:

- when the ring takes no code: a piece held it lately, or waits on it;
- when the ring sleeps with few connections to serve: waking it then costs more than the request gains there (138 µs per request and
  not 123, with one connection whose requests call another server);
- when it came back once already from another thread, until its connection has something for it again: the next request, a message of a
  WebSocket, a piece of a body. One return pays for itself. The next ones cost a post each, and often a wake-up: a response whose fifty
  pieces come from other threads was served three times more slowly than on Kestrel's sockets.

**The next requests of a connection begin where its last ones went.** When two of its last three came back too often, the next sixteen begin
on the thread pool, then one shows whether it is still so. A single one changes nothing: where one request in fifty is of that kind, the
others would lose half of what the ring gives them.

What completes on the ring itself never counts: a file read through the same `RingPool`, a call through `RingHttpHandler`, `Task.Yield`.
Neither does what the connection waits for. A request that left its ring and reads its body goes on on the ring, where the bytes are,
with its context.

**The application's code never runs on a ring without that context**, even after an `await` that asked for none (`ConfigureAwait(false)`).
ASP.NET Core has no such context, and there `ConfigureAwait(false)` changes nothing: an application seldom writes it, its libraries
always do. Here it only says that the code does not mind where it goes on. On the ring, it has the context, so that the ring knows if it blocks.

**Code that takes the context off by itself and waits right there holds its ring**, for good if it waits for something of that ring: the rest of its body, a file, room for its answer.
Some libraries do that to call their asynchronous methods from a synchronous one:

```csharp
SynchronizationContext.SetSynchronizationContext(null);
ReadAsync(stream).GetAwaiter().GetResult(); // nobody is told of this wait
```

An `await` in between is enough to have the context again. For a library that does this, set the server with `ResumeOnThreadPool`.

**The log says when code held a ring for a second or more**, whether it computed or waited so: once, as it returns, or while it lasts if another ring of the pool sees it first. They look every 10 ms
when they work, and once a second when they have nothing to do. What it names is what is known for sure:

- **the request**, by its endpoint, or by its method and path without one, if it held the ring before its first `await`, or holds it still and its connection has not gone to another ring;
- **the async method**, if it had awaited something, and was not built with runtime async.

Asking which request it was costs each of them 4 ns.

**What follows from a piece of code runs right after it**, up to eight times, before what the other connections have due: the layers of
an `await` complete one after the other, and .NET uses the objects they wait with again.

**When the code is about to block, the runtime tells the context** (a task's `Result`, a contended lock, a semaphore). The ring
does not wait with the code: from inside the wait it goes on accepting, receiving, sending and completing, and hands all code
to the thread pool, the one that is waited for included. While a request blocks, its ring serves the others at 11,000 requests per
second; without this it served none, for good if the request waited for something of its own ring.

- A wait of less than a millisecond, as most contended locks are, is simply done.
- A longer one is done by another thread, started for the first of them, and the ring sleeps as ever until it has work.
- What the ring serves meanwhile may have to wait as well, on the same thread: for the lock of the thread pool's queue, which grows under one, or for that of a logger. What
  comes for the request until then is given back, for whoever else sleeps, and asked for again after. A lock wakes one thread at a time: kept for a request that could not go on, that
  wake-up was lost, the lock was free, and the ring slept for good.
- A handle that the application waits for itself (`WaitHandle.WaitOne`) may be a mutex, which belongs to the thread that got it: the
  ring's thread does that wait, and looks at its connections in between, every 1 to 16 ms: 440 requests of the others per second. The
  stack says which it is. On .NET 11, a method of the application that calls `Monitor.Wait` or `ManualResetEventSlim.Wait` itself and
  has become hot looks the same, for the compiler has put them into it. A lock, a task, a semaphore and a reader-writer lock do not.
- Code that lives on the ring (`RingPool.Run`) never runs inside another's: what had begun there waits until the piece that blocks
  returns. New code begins on another ring. When all of them are blocked, a spare one is created for it, which carries no connection:
  a request can wait synchronously for `pool.Run`, even on a server of one ring.
- Two requests can still block each other for good, as two threads can: each waits synchronously for code that began on the other's ring
  before that ring was blocked. Await such code.

What a ring cannot know of (`Thread.Sleep`, a system call of a driver, a computation) holds it. It times what it runs. A piece of code
that held it for more than about 400 µs (computing, or blocked, but not preempted: the ring asks the kernel) is charged to its
connections. They have 10 ms of credit, given back at a hundredth of the time that passes; past it, the code of all of them goes to the
thread pool for a hundred times as long as what they owe. A piece that blocked as above sends it there at once. Whatever the
application does, the other connections of a ring lose about a hundredth of its time to it. This also covers the first requests of a
process, whose code is being compiled.

The credit is for holds that are not the code's: an allocation that meets a garbage collection can stop its thread for 5 ms, and the host
of a virtual machine takes a processor back for one. Without it, each of them sent every connection of the ring to the thread
pool for up to half a second: 14 to 18 % of the time under a load that allocates.

**On the thread pool a connection has its turn.** The ring receives while a thread of the pool answers: the next request of a
near client is there before the thread has gone back, and is served next. Requests that block followed each other so on
the only thread of a small container. A connection that has kept its thread for 10 ms queues behind the others before its next
request: with one connection whose requests sleep for 100 ms, on one processor, the others wait for 100 ms at most and not 600.
The time that a request awaits does not count, nor what it does after it awaited something other than its client.

**A ring that code holds keeps no new connection waiting.** Another ring accepts in its place, and new connections go to the
rings that are free: after 25 to 35 ms while another ring works, within a second when all of them sleep. Those that already live on the held ring wait for the end of that code: a connection [moves](#where-a-connection-lives) between two pieces of code only.
So does one given to that ring in the first 400 µs of the code: until then, nothing tells it from a ring at work.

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
| another thread, that writes to one connection after the other (a message to everyone in a room), from the 17th on | their rings, woken for that | Sent from there, each would delay all those behind it, on one processor, while the rings sleep. 27 % more messages with 50 connections, 84 with 100, ×3.7 with 1,000. |
| other threads, in bursts (the streams of an HTTP/2 connection: several flushes, and nothing received in between) | the thread pool, once those that write had their turn | One send for many streams. |

**Short answers leave before the long ones.** The kernel copies what it is given to send, and the ring does nothing else meanwhile: 100 to 200 µs for 1 MiB. Where short answers leave, they go first. Then one long
answer sends 256 KiB, or the whole of what is left if that is no more than 512, and the ring looks at what came meanwhile. Answers of 16 to 128 KiB still leave at once, up to 128 KiB in a turn. A ring where nothing short
left in the last 64 turns sends its long answers at once: 512 KiB of each in a turn, or all of it up to 1 MiB. On two processors, against a ring that sends everything in the order it comes:

| Short answers, 256 connections | beside | Median | p99 | The large ones |
|---|---|---:|---:|---:|
| 50,000 a second | 8 downloads of 1 MiB | 1.18 → 0.06 ms | 2.7 → 0.8 ms | −5 % |
| 2,000 a second | 8 downloads of 1 MiB | 0.87 → 0.06 ms | 2.3 → 0.3 ms | level |
| 50,000 a second | 8 downloads of a file of 1 MiB | 0.18 → 0.04 ms | 2.7 → 0.5 ms | no slower |
| 10,000 a second | 16 downloads of 16 MiB | 1.17 → 0.05 ms | 3.0 → 0.1 ms | +5 % |

Answers of one size alone, from 13 bytes to 1 MiB, come as fast as before, within 2 %; files of 1 MiB vary more than that from one run of a server to the next. `MaxUnsentSize` does not do this: it made the short answers wait
longer.

A flush whose bytes still wait for their sender is written on in the same block, from any thread: a hundred responses
leave as one run of bytes. A large response leaves by pieces of 64 KiB while the rest is written, in memory just used. When
the socket is full the ring waits for room, and the writer's `FlushAsync` waits past `MaxWriteBufferSize`.

### TLS

TLS is .NET's (`SslStream`), between Kestrel and the transport. A record of TLS holds up to 16 KiB, but one is made of each block of memory
that Kestrel writes a response in, and those of its own pool are 4 KiB: 256 records for 1 MiB, each with its encryption, its flush and
its place in the socket. That took 1.1 ms of processor, of which encrypting the bytes is 0.15.

- **The transport gives TLS blocks that grow**: 16 KiB for the first of a response, 64 KiB for the next. The records are full, and 1 MiB
  makes some seventy.
- **What a client sends gets the smallest block that takes it**, of 4, 16 or 64 KiB. A client that sends its request bit by bit makes the
  server hold what it did before.
- **A full record waits for what follows it** when the ring sends: an answer of 16 KiB is one, and the first bytes of another. They leave
  together.

The streams of HTTP/2 keep the blocks of Kestrel's pool: each holds one, and with larger ones short answers lose 15 to 22 %.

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

A file that becomes shorter while it is sent leaves a response that is not whole: the connection is reset. Closed in order, it
told a client that does not count the bytes that it had them all.

### Large pieces of memory

With `UseRingFiles` too, a piece of more than 16 KiB that the application writes to `Response.Body`, as `Results.Bytes` does, is sent
from where it is: nothing copies it into the connection's blocks.

- **The memory is the application's again when the write ends**, as with any stream. The write therefore ends once the kernel took its
  last byte, where a smaller one ends when 32 KiB are left to send.
- **A write that is given up** (its token, a client that left) ends once nobody can read that memory any more. The connection is cut
  for that, as Kestrel does: a peer that takes nothing would keep the memory for as long as it wants.
- **Smaller pieces are the connection's**: Kestrel writes them in its memory, where they wait for what comes next, and all of it leaves as one. Sent from where
  they are, they would each be a packet of their own, for which the application would wait: a response written by pieces of 200 bytes cost ten to thirty times as
  much, one written by pieces of 4 KiB three to four times. Above 16 KiB nothing waits, and nothing is copied: 2 to 4 % less CPU at 24 and 32 KiB, 6 % at 48,
  7 to 8 % at 64, 14 to 21 % at 96.
- **So is what goes through something else first**: TLS, HTTP/2, a response without a `Content-Length`, a body that the application
  put in place of the server's, `Response.BodyWriter`.

`RingHttpHandler` sends the large contents of its calls in the same way, unless over TLS.

### Calls to other servers

A gateway waits for another server in every request. Over `HttpClient`'s own sockets the answer arrives through epoll, on the
thread pool, and the request comes back to its ring by a second hop. With `RingHttpHandler` the call leaves by a connection
that lives on the ring of the request: its bytes arrive where the request goes on.

- **HTTP stays `SocketsHttpHandler`'s**: its pool of connections, HTTP/1.1 and HTTP/2, TLS, redirections, cookies, proxies. There is one per
  ring, whose `ConnectCallback` returns a stream over a connection of that ring, received and sent as [those of the
  server](#receiving).
- **The ring makes the connection** (`IORING_OP_CONNECT`), one address of the host after the other. .NET never sees the socket: it would
  watch it with epoll for as long as it lives, and wake a thread at each packet. Names are resolved by .NET.
- **All other code calls over a ring apart**, and goes on on the thread pool: HTTP/2 requests, those whose ring slept or was held, a
  server on Kestrel's sockets, a program without a server. There is one such ring per 8 processors.
- **The ring apart runs no code of the application**, so that none can hold it.
- **.NET's code of a call runs without the context of the request**, and the application's with it. Where a thread has a context, .NET hands each
  `await` that wants none to the thread pool, and `HttpClient` is made of those: with the context everywhere, a gateway served 29 to 46 % fewer
  requests. The flow of a call therefore has a mark (an `AsyncLocal`), and .NET says so on the very thread that goes from a flow that has it to one that has not:
  the context is there before the application's code runs.
- **What the application gives to a call has its context too**, although .NET calls it in the middle of its own code: a content that it writes, in whole or in
  part (JSON, a stream), after a redirection as well, and what checks a certificate. Such a content leaves in one of the library's, which stays in `HttpRequestMessage.Content` after
  the call and reads as it does. That takes 2 % of the calls that send a short JSON. With settings that have .NET call other code of its own (credentials, a proxy or a propagator of its
  own class, encodings, `PlaintextStreamFilter`), the whole of each call keeps the context: safe, and slower.
- **Who calls whom is known, not guessed.** `RingHttpClient` and the factory's `UseRings` make the chain of handlers, and put something between .NET's
  and the others, which spares the hop that a handler of the application costs otherwise: with one, 24 to 38 % more requests per second and 27 to 30 % less CPU. A plain `HttpClient` over a `RingHttpHandler` does not say that it is
  what calls: code that awaits it with `ConfigureAwait(false)` goes on on the thread pool.
- **One hop is left**, for a library that awaits its own methods with `ConfigureAwait(false)`: what awaits code that has a context, and wants
  none, is .NET's to place, and goes to the thread pool. Through a library of three such methods, a gateway serves 28 to 30 % fewer requests than without that hop, and 20 % more than
  on the sockets.
- **What listens to .NET** (loggers, listeners of its activities, meters and events) is called in its code, without the context: a ring
  is not told if one of them blocks.
- **A call that is given up closes its connection from another thread**, under the read or the write at work: that one ends its side
  as it leaves, and fails. What was written before an orderly close is still sent, for as long as the server goes on taking it: one that takes nothing for 5 seconds is cut.
- **An answer that nobody disposes** has its connection closed once the garbage collector finds it, as with a socket.
- **`HttpClient.Send`**, without await, keeps .NET's sockets, whose thread waits in the kernel.

### The end of a connection

A connection counts who uses its descriptor, and the last closes it: an abort that comes late never touches the socket of
another connection which was given the same number. An answer that the application or a limit of Kestrel cuts short ends with
a reset, never with an orderly end that would look like the end of the answer. A pool disposed under a running server ends its
connections the same way, then stops its rings.

A connection that Kestrel is done with sends what is left, and that depends on its client: one that reads no more held it for ever. It is cut once the client's kernel has
acknowledged nothing new for `CloseTimeout`, 60 s by default (what nginx allows with `send_timeout`). A slow client is not cut, since what it reads is acknowledged. The kernel counts that time
(`TCP_USER_TIMEOUT`), set as the connection ends if something is left: no timer of ours. A client that takes nothing and still sends keeps the kernel from counting, for each of its packets puts that off: it is looked at as what it sends
comes.

A client that stops sending (`shutdown`) has left as far as Kestrel is concerned, on its own sockets as here: the request is
aborted, and what the application writes from then on goes nowhere. What the kernel took by then still reaches the client,
followed by an orderly end.

Kestrel expects a read to throw when the client resets the connection. A protocol of one's own, on the connections of Kestrel, may see no difference
between that and a client that closes: with `EndsOnReset`, of `IRingConnectionFeature`, the read is over and throws nothing. In a small server of ours,
whose connections lasted ten requests, those exceptions took 14 % of the time spent outside the kernel.

A client may still send when its connection is closed: a body that was too large (413), a frame of HTTP/2 that gives room. The kernel resets
a connection that is closed then, and the client loses what it had not read of the answer: with an answer of 1 MiB and 4 KiB sent a
millisecond after the request, all of 400 clients did, here as on Kestrel's sockets. So the connection ends for Kestrel, which waits for
nobody, and its socket stays on the ring, which drops what comes. It is closed as the client closes its side, or once that one's machine has
had all of the answer for a second: a client that goes on with a body of gigabytes learns by the reset that nobody wants it.

A client whose machine or network is gone never says so. The kernel asks one that says nothing for 60 s whether it is there, three times,
and its connection ends two minutes after it was heard last (`KeepAlive`). With something on its way, the kernel gives up after as long, and not
after a quarter of an hour. A client that is there and reads nothing is not concerned, and a network that comes back in between is found
within ten seconds. Kestrel reads such an end as a reset; `evariops.io.rings.connections.ended` counts it as `lost`.

A read that waits as the server completes the reader fails, with an `InvalidOperationException`, and so does any read after that. The
loop that receives from a WebSocket often waits so when the request returns: it ends, and what follows it runs.

Whoever watches a connection (`ConnectionClosed`), then Kestrel, learns of its end on the ring, like the code of its requests and under the same
rules: a callback that blocks does not hold the other connections, and one that throws is logged. With `ResumeOnThreadPool`, on the thread pool. What waits for
`IRingConnectionFeature.Ended` goes on on the thread pool, unless it awaited it in a context of its own: there, without the context of a
request, a wait for something that the ring is to receive would hold the ring for good, for nobody would tell it of the wait.

The same goes for a connection middleware (`listenOptions.Use`), which has no such context either, and does resume on the ring: one
that blocks on bytes of its connection stops the ring and all its connections. It has to await, or the server to be set with
`ResumeOnThreadPool`. Giving that code the context of a request was [measured and dropped](#measured-and-dropped).

### When the thread pool waits

The rings do not spend a processor to wait, unless their pool was made with `MaxPerformance`
([what it gives](design.md#sleeping-or-looking-for-work)). .NET's thread pool does: a thread that runs out of work looks for more in a loop for a while
before it sleeps. That helps whoever needs it again at once and has a processor to spare. A server on rings gives it little work, in
small pieces, and those loops take processors from the rings: 12 % of all the CPU with a connection per request. An application can switch them off
in its project file:

```xml
<ItemGroup>
  <RuntimeHostConfigurationOption Include="System.Threading.ThreadPool.UnfairSemaphoreSpinLimit" Value="0" />
</ItemGroup>
```

What that changes for the rings, on two processors, .NET 11, median of 12 to 24 pairs of measures:

| Load, connections | Requests/s | p50 | p99 | CPU per request |
|---|---|---|---|---|
| a connection per request, 64 | 63K to 71K → 82K to 85K | 490 → 380 µs | 3.0 → 2.6 ms | −6 to −17 % |
| SignalR, a message sent back, 16 | +9 % | 85 → 133 µs | 3.5 → 1.1 ms | −15 % |
| SignalR, a message sent back, 64 | +7 % | level | −8 % | −6 % |
| HTTP/2, 64 of 1 stream | +6 % | −9 % (mean) | | −6 % |
| 13 bytes after five pieces of work on the thread pool, 64 | level | level | −4 % | −8 % |
| the same, 8 | +3 % | level | 3.4 → 1.1 ms | level |
| the same, 1 | −25 % | 40 → 58 µs | not known | −4 to −7 % |
| 13 bytes, 64; HTTP/2, 16 of 16 streams | level | level | level | level |

One client alone pays for it, 4 µs each time its request goes through the pool. The library does not touch the setting: it is the whole
application's.

## What it brings

.NET 11, HTTP/1.1 unless said otherwise, against Kestrel's sockets with their defaults: the percentages. "p99" of HTTP/2 is
the mean, all that `h2load` gives.

| Response, connections | Sockets: req/s · p50 · p99 · CPU | Rings: req/s | p50 | p99 | CPU per request |
|---|---|---|---|---|---|
| 13 bytes, 1 connection | 22K · 41 µs · 126 µs · 79 µs | 29K (+32 %) | 31 µs (−24 %) | 86 µs (−54 %) | 17.8 µs (−77 %) |
| 13 bytes, 16 | 117K · 111 µs · 4.2 ms · 11.5 µs | 431K (+280 %) | 28 µs (−74 %) | 314 µs (−93 %) | 4.3 µs (−62 %) |
| 13 bytes, 64 | 178K · 302 µs · 4.2 ms · 9.3 µs | 507K (+182 %) | 95 µs (−68 %) | 182 µs (−96 %) | 3.8 µs (−59 %) |
| 13 bytes, 256 | 213K · 1.0 ms · 3.5 ms · 8.7 µs | 488K (+132 %) | 447 µs (−57 %) | 651 µs (−81 %) | 3.9 µs (−57 %) |
| 13 bytes, 1,024 | 212K · 4.2 ms · 7.9 ms · 8.9 µs | 381K (+76 %) | 1.9 ms (−55 %) | 3.4 ms (−57 %) | 4.9 µs (−45 %) |
| 13 bytes, 256, by 16 in a pipeline | 1.72M · 1.3 ms · 3.4 ms · 1.1 µs | 2.88M (+67 %) | 860 µs (−36 %) | not known | 0.7 µs (−39 %) |
| JSON, 64 | 170K · 313 µs · 4.2 ms · 10.0 µs | 369K (+120 %) | 131 µs (−59 %) | 1.2 ms (−70 %) | 5.2 µs (−48 %) |
| JSON, 256 | 197K · 1.1 ms · 3.8 ms · 9.4 µs | 420K (+110 %) | 558 µs (−50 %) | 980 µs (−74 %) | 4.6 µs (−51 %) |
| 4 KiB, 64 | 133K · 430 µs · 4.2 ms · 12.2 µs | 382K (+190 %) | 146 µs (−66 %) | 475 µs (−89 %) | 5.0 µs (−59 %) |
| 64 KiB, 32 | 51K · 547 µs · 4.1 ms · 34 µs | 168K (+231 %) | 135 µs (−76 %) | 273 µs (−94 %) | 11.1 µs (−66 %) |
| 1 MiB, 16 | 4.8K · 3.1 ms · 6.6 ms · 407 µs | 8.8K (+83 %) | 1.5 ms (−52 %) | 5.9 ms (−19 %) | 208 µs (−49 %) |
| 16 MiB, 4 | 156 · 23 ms · 41 ms · 12 ms | 479 (+216 %) | 7.6 ms (−68 %) | 18 ms (−58 %) | 3.5 ms (−72 %) |
| file of 4 KiB, 64 | 75K · 747 µs · 2.3 ms · 25 µs | 201K (+168 %) | 259 µs (−65 %) | 2.3 ms (+22 %) | 9.7 µs (−61 %) |
| file of 64 KiB, 32 | 34K · 846 µs · 3.1 ms · 54 µs | 136K (+303 %) | 222 µs (−74 %) | 1.5 ms (−55 %) | 14.4 µs (−74 %) |
| file of 1 MiB, 16 | 2.9K · 5.3 ms · 12 ms · 671 µs | 6.4K (+123 %) | 2.5 ms (−52 %) | 3.6 ms (−70 %) | 308 µs (−55 %) |
| receive 4 KiB, 64 | 134K · 418 µs · 3.3 ms · 13.8 µs | 338K (+154 %) | 149 µs (−65 %) | 2.4 ms (−25 %) | 5.5 µs (−60 %) |
| receive 1 MiB, 16 | 3.0K · 4.8 ms · 12 ms · 615 µs | 11K (+281 %) | 1.2 ms (−76 %) | 2.7 ms (−78 %) | 162 µs (−74 %) |
| receive 1 MiB with `BodyReader`, 16 | 3.8K · 3.7 ms · 11 ms · 468 µs | 13K (+247 %) | 800 µs (−79 %) | 2.3 ms (−79 %) | 111 µs (−77 %) |
| `Task.Yield`, 1 | 21K · 44 µs · 99 µs · 86 µs | 28K (+29 %) | 33 µs (−25 %) | 65 µs (−37 %) | 19.1 µs (−77 %) |
| `Task.Yield`, 64 | 147K · 374 µs · 3.9 ms · 11.8 µs | 297K (+100 %) | 161 µs (−56 %) | 2.5 ms (−41 %) | 6.3 µs (−44 %) |
| `Task.Delay(1)`, 256 | 62K · 4.0 ms · 6.1 ms · 13.8 µs | 62K (−1 %) | 4.0 ms (level) | 6.0 ms (−1 %) | 9.0 µs (−41 %) |
| 100 µs of computing, 64 | 17K · 3.4 ms · 15 ms · 115 µs | 19K (+10 %) | 3.2 ms (−7 %) | 6.1 ms (−58 %) | 106 µs (−7 %) |
| a connection per request, 64 | 40K · 1.2 ms · 5.2 ms · 38 µs | 74K (+72 %) | 464 µs (−61 %) | 2.6 ms (−51 %) | 24 µs (−36 %) |
| HTTP/2, 16 of 16 streams | 375K · 627 µs · 627 µs · 4.9 µs | 389K (+4 %) | 610 µs (−3 %) | 610 µs (−3 %) | 4.7 µs (−1 %) |
| HTTP/2, 64 of 1 stream | 113K · 522 µs · 522 µs · 14.4 µs | 155K (+38 %) | 395 µs (−24 %) | 395 µs (−24 %) | 12.2 µs (−17 %) |

**Without the pacing of BBR.** The table above was measured where TCP's congestion control is BBR, the default of that machine. BBR spaces
what it sends with a timer, even through the loopback, and arming it is slow in a virtual machine: a file of 1 MiB takes the rings 308 µs
of CPU with it, and 110 without. CUBIC, the default of Linux, has no such timer. The same machine with Reno, which has none
either, seven rounds, after TLS stopped allocating for each read:

| Response, connections | Sockets: req/s · p50 · p99 · CPU | Rings: req/s | p50 | p99 | CPU per request |
|---|---|---|---|---|---|
| 13 bytes, 64 | 184K · 292 µs · 3.9 ms · 9.4 µs | 404K (+119 %) | 114 µs (−62 %) | 335 µs (−89 %) | 4.6 µs (−50 %) |
| 13 bytes, 4,096 (three rounds, another day) | 87K · 38 ms · 82 ms · 22 µs | 211K (+143 %) | 17 ms (−55 %) | 29 ms (−65 %) | 9.1 µs (−59 %) |
| TLS, 64 | 113K · 477 µs · 4.0 ms · 14.5 µs | 219K (+85 %) | 244 µs (−48 %) | 593 µs (−83 %) | 8.9 µs (−39 %) |
| 64 KiB, 32 | 44K · 636 µs · 5.0 ms · 35 µs | 133K (+205 %) | 201 µs (−70 %) | 339 µs (−93 %) | 14.3 µs (−61 %) |
| 1 MiB, 16 | 5.2K · 2.9 ms · 7.3 ms · 366 µs | 10.2K (+98 %) | 1.2 ms (−59 %) | 2.2 ms (−68 %) | 175 µs (−58 %) |
| 16 MiB, 4 | 158 · 24 ms · 47 ms · 11.9 ms | 565 (+261 %) | 6.2 ms (−73 %) | 18 ms (−55 %) | 2.4 ms (−80 %) |
| file of 64 KiB, 32 | 27K · 1.0 ms · 5.6 ms · 62 µs | 126K (+371 %) | 232 µs (−77 %) | 980 µs (−81 %) | 15.6 µs (−75 %) |
| file of 1 MiB, 16 | 2.7K · 5.4 ms · 15 ms · 698 µs | 12.8K (+377 %) | 757 µs (−85 %) | 1.7 ms (−88 %) | 110 µs (−84 %) |
| receive 1 MiB, 16 | 3.3K · 4.5 ms · 11 ms · 578 µs | 9.1K (+186 %) | 1.6 ms (−64 %) | 2.9 ms (−75 %) | 218 µs (−62 %) |

In both tables, the rows of 1 MiB and 16 MiB were measured another day than the others, with `UseRingFiles` once it
[sent large memory from where it is](#large-pieces-of-memory). The sockets sent 16 MiB more slowly on that day, 156 to 158 times
per second and not 244 to 260: against their better days, the rings gain 84 % with BBR and 131 % without.

**Bodies over TLS**, with Reno too, another day: the sockets once, the rings in three processes of which this is the middle one. The last
column is what the rings gained before [TLS had memory for whole records](#tls).

| Response, connections | Sockets: req/s · p50 · p99 · CPU | Rings: req/s | p50 | p99 | CPU per request | req/s before |
|---|---|---|---|---|---|---|
| 4 KiB, 64 | 87K · 651 µs · 2.2 ms · 21 µs | 186K (+99 %) | 302 µs (−50 %) | 614 µs (−72 %) | 10.6 µs (−43 %) | +74 % |
| 16 KiB, 64 | 61K · 950 µs · 2.2 ms · 31 µs | 112K (+97 %) | 462 µs (−51 %) | 970 µs (−55 %) | 17.6 µs (−48 %) | +59 % |
| 64 KiB, 32 | 22K · 1.4 ms · 3.9 ms · 85 µs | 45K (+100 %) | 658 µs (−48 %) | 1.5 ms (−62 %) | 44 µs (−45 %) | +62 % |
| 1 MiB, 16 | 1.5K · 10 ms · 20 ms · 1.28 ms | 3.1K (+105 %) | 4.5 ms (−56 %) | 17 ms (−16 %) | 635 µs (−51 %) | +20 % |
| receive 1 MiB, 16 | 1.6K · 9.5 ms · 23 ms · 1.28 ms | 2.6K (+69 %) | 5.3 ms (−43 %) | 15 ms (−36 %) | 739 µs (−42 %) | +24 % |
| HTTP/2, 13 bytes, 16 of 16 streams | 214K · 1.1 ms · 1.1 ms · 8.4 µs | 222K (+6 %) | 1.0 ms (−5 %) | 1.0 ms (−5 %) | 7.4 µs (−10 %) | +1 % |
| HTTP/2, 64 KiB, 8 of 8 streams | 17K · 3.8 ms · 3.8 ms · 114 µs | 28K (+66 %) | 2.2 ms (−40 %) | 2.2 ms (−40 %) | 70 µs (−39 %) | +9 % |
| HTTP/2, 1 MiB, 8 of 2 streams | 1.0K · 16 ms · 16 ms · 1.97 ms | 2.2K (+120 %) | 7.2 ms (−55 %) | 7.2 ms (−55 %) | 904 µs (−54 %) | +16 % |

At a rate that both can hold, 1 MiB takes 1.1 ms and not 3.1, with a p99 of 5 ms and not 21; 64 KiB takes 0.4 ms and not 1.3, with a p99 of
1.6 ms and not 6. On one processor, the memory for whole records brings 5 % more answers of 64 KiB, with a p99 of 3.4 ms and not 2.8, and
70 % more of 1 MiB; the process takes 125 to 145 MB there, and took 330 to 350.

**Code that other threads resume**, with Reno too, another day: the sockets once, the rings in two processes, of which this is the slower one. The
last column is what the slower of two gained while [a request came back to its ring each time](#where-a-request-runs).

| Response, connections | Sockets: req/s · p50 · p99 · CPU | Rings: req/s | p50 | p99 | CPU per request | req/s before |
|---|---|---|---|---|---|---|
| 50 pieces, each flushed, 64 | 66K · 890 µs · 2.7 ms · 29 µs | 111K (+66 %) | 546 µs (−39 %) | 1.0 ms (−61 %) | 18.0 µs (−37 %) | +66 % |
| 50 pieces that come from the thread pool, each flushed, 64 | 48K · 1.2 ms · 3.9 ms · 40 µs | 49K (+2 %) | 1.1 ms (−10 %) | 4.9 ms (+27 %) | 40 µs (level) | −64 % |
| 20 pieces, one per millisecond, 256 | 3.1K · 80 ms · 89 ms · 263 µs | 3.1K (level) | 80 ms (level) | 85 ms (−4 %) | 225 µs (−17 %) | level |
| 13 bytes after one piece of work on the thread pool, 64 | 153K · 349 µs · 4.3 ms · 10.8 µs | 175K (+15 %) | 298 µs (−14 %) | 3.5 ms (−21 %) | 10.1 µs (−7 %) | +9 % |
| 13 bytes after five, 64 | 133K · 402 µs · 4.4 ms · 12.4 µs | 144K (+8 %) | 244 µs (−39 %) | 4.4 ms (+1 %) | 12.5 µs (+1 %) | −20 % |
| the same for one request in twenty, 64 | 174K · 318 µs · 3.1 ms · 10.5 µs | 276K (+67 %) | 120 µs (−63 %) | 3.5 ms (+11 %) | 7.0 µs (−34 %) | +66 % |
| WebSocket, a message sent back, 64 | 147K · 365 µs · 1.5 ms · 12.2 µs | 310K (+110 %) | 184 µs (−49 %) | 485 µs (−68 %) | 6.4 µs (−48 %) | +125 % |
| WebSocket, after three pieces of work on the thread pool, 64 | 127K · 410 µs · 3.0 ms · 13.3 µs | 124K (+1 %) | 265 µs (−37 %) | 4.4 ms (+43 %) | 13.9 µs (level) | −7 % |

Two rows paid for the others. Pieces that come one per millisecond took 25 to 32 % less of the processors than the sockets when each brought
its request back to the ring, for a timer brings many back with one wake-up; they take 8 to 20 % less now, from one series of measures to
another. A WebSocket opened by a new connection was served without the context that tells the ring when its code blocks: a blocked one could
hold the ring for good. It has that context now, for some 5 % of its messages. On one processor, the rings serve 5 to 12 % fewer of the
responses in fifty pieces from the thread pool than the sockets, and served 16 to 18 % fewer.

Two other ways to serve the same load, against the same sockets. *Tuned*: `UnsafePreferInlineScheduling`, completions
inline and two epoll threads, the most Kestrel's sockets offer for short requests; code that blocks then stops the other
connections, and it allocates 145 bytes per request. *Always on the pool*: the rings with `ResumeOnThreadPool`.

| | Sockets, tuned: req/s | CPU | Rings, always on the pool: req/s | CPU |
|---|---|---|---|---|
| 13 bytes, 1 connection | +34 % | −76 % | +11 % | −20 % |
| 13 bytes, 16 | +133 % | −37 % | +34 % | +10 % |
| 13 bytes, 64 | +66 % | −30 % | +14 % | −7 % |
| 13 bytes, 256 | +24 % | −16 % | +35 % | −31 % |
| 13 bytes, 1,024 | +4 % | −6 % | +45 % | −34 % |
| 13 bytes, 256, by 16 in a pipeline | −74 % | +291 % | +9 % | −7 % |
| JSON, 64 | +8 % | +4 % | +28 % | −16 % |
| JSON, 256 | −18 % | +26 % | +42 % | −31 % |
| 4 KiB, 64 | +50 % | −20 % | +40 % | −21 % |
| 64 KiB, 32 | +78 % | −33 % | +102 % | −46 % |
| 1 MiB, 16 | +7 % | −2 % | +25 % | −15 % |
| 16 MiB, 4 | +18 % | −11 % | +64 % | −34 % |
| file of 4 KiB, 64 | −23 % | +24 % | +95 % | −51 % |
| file of 64 KiB, 32 | −33 % | +56 % | +177 % | −64 % |
| file of 1 MiB, 16 | −42 % | +76 % | +119 % | −54 % |
| receive 4 KiB, 64 | −7 % | +17 % | +41 % | −30 % |
| receive 1 MiB, 16 | −14 % | +24 % | +239 % | −71 % |
| receive 1 MiB with `BodyReader`, 16 | −19 % | +37 % | +233 % | −71 % |
| `Task.Yield`, 1 | +2 % | −13 % | +14 % | −32 % |
| `Task.Yield`, 64 | −14 % | +22 % | +27 % | −22 % |
| `Task.Delay(1)`, 256 | −1 % | −1 % | −1 % | −34 % |
| 100 µs of computing, 64 | −1 % | +2 % | level | +1 % |
| a connection per request, 64 | +12 % | level | +91 % | −39 % |
| TLS, 64 | +21 % | −8 % | +44 % | −21 % |
| HTTP/2, 16 of 16 streams | −43 % | +94 % | +4 % | +1 % |
| HTTP/2, 64 of 1 stream | −17 % | +39 % | +69 % | −31 % |

Allocations, collections and memory, sockets first. A connection that waits costs 6.9 KB, and 0.1 more with [the context of its requests](#where-a-request-runs), against 10.7 KB (5,000 of them,
one request made on each, on a server just started; one that served a load before reuses memory, and shows less). Of the 6.9 KB, 5.7
are there before the first request, and most of them are Kestrel's own.

| | Allocated per request: sockets, rings | Pauses per 1,000 requests | Memory |
|---|---|---|---|
| 13 bytes, 1 connection | 1 B, 0 B | 0, 0 µs | 45, 48 MB |
| 13 bytes, 16 | 1 B, 0 B | 0, 0 µs | 50, 51 MB |
| 13 bytes, 64 | 2 B, 1 B | 0, 0 µs | 52, 51 MB |
| 13 bytes, 256 | 7 B, 6 B | 4, 3 µs | 51, 60 MB |
| 13 bytes, 1,024 | 27 B, 15 B | 0, 7 µs | 87, 84 MB |
| 13 bytes, 256, by 16 in a pipeline | 1 B, 1 B | 0, 0 µs | 104, 90 MB |
| JSON, 64 | 82 B, 82 B | 5, 13 µs | 101, 79 MB |
| JSON, 256 | 88 B, 88 B | 9, 9 µs | 96, 85 MB |
| 4 KiB, 64 | 3 B, 13 B | 0, 2 µs | 96, 82 MB |
| 64 KiB, 32 | 1,354 B, 1 B | 269, 0 µs | 62, 83 MB |
| 1 MiB, 16 | 7,406 B, 192 B | 1411, 80 µs | 81, 61 MB |
| 16 MiB, 4 | 640,712 B, 967 B | 57488, 0 µs | 150, 61 MB |
| file of 4 KiB, 64 | 17,869 B, 182 B | 1446, 58 µs | 146, 124 MB |
| file of 64 KiB, 32 | 2,658 B, 265 B | 306, 54 µs | 150, 126 MB |
| file of 1 MiB, 16 | 18,419 B, 276 B | 1701, 121 µs | 158, 128 MB |
| receive 4 KiB, 64 | 123 B, 129 B | 23, 24 µs | 161, 130 MB |
| receive 1 MiB, 16 | 977 B, 440 B | 0, 106 µs | 150, 80 MB |
| receive 1 MiB with `BodyReader`, 16 | 889 B, 596 B | 0, 80 µs | 149, 81 MB |
| `Task.Yield`, 1 | 227 B, 216 B | 14, 31 µs | 171, 145 MB |
| `Task.Yield`, 64 | 347 B, 346 B | 55, 91 µs | 157, 143 MB |
| `Task.Delay(1)`, 256 | 552 B, 697 B | 78, 92 µs | 188, 151 MB |
| 100 µs of computing, 64 | 22 B, 15 B | 0, 0 µs | 193, 152 MB |
| a connection per request, 64 | 10,810 B, 6,760 B | 761, 569 µs | 174, 156 MB |
| TLS, 64 (measured with the table without BBR) | 6 B, 4 B | 0, 3 µs | 81, 82 MB |
| HTTP/2, 16 of 16 streams | 7 B, 7 B | 0, 0 µs | 189, 167 MB |
| HTTP/2, 64 of 1 stream | 83 B, 89 B | 4, 13 µs | 198, 181 MB |

**A gateway**, that asks another server for each answer, over [`RingHttpHandler`](#calls-to-other-servers). *Calls only*: the
server stays on Kestrel's sockets. The other server runs beside the load.

| Answer, connections | Sockets both sides: req/s · p50 · p99 · CPU | Calls only: req/s | CPU | Rings both sides: req/s | p50 | p99 | CPU per request |
|---|---|---|---|---|---|---|---|
| 13 bytes, 1 | 10K · 92 µs · 302 µs · 155 µs | −5 % | +4 % | 12K (+24 %) | 75 µs (−20 %) | 242 µs (−11 %) | 45 µs (−70 %) |
| 13 bytes, 16 | 42K · 328 µs · 4.2 ms · 33 µs | +42 % | −12 % | 81K (+88 %) | 156 µs (−51 %) | 3.4 ms (−19 %) | 21.5 µs (−35 %) |
| 13 bytes, 64 | 57K · 970 µs · 5.1 ms · 29 µs | +36 % | −26 % | 104K (+91 %) | 472 µs (−51 %) | 4.0 ms (−15 %) | 17.7 µs (−43 %) |
| 64 KiB, 32 | 23K · 1.3 ms · 5.0 ms · 72 µs | +1 % | level | 30K (+27 %) | 960 µs (−24 %) | 3.7 ms (−27 %) | 62 µs (−15 %) |
| 1 MiB sent to it, 16 | 9.5K · 1.5 ms · 3.9 ms · 181 µs | | | 6.9K (−27 %) | 2.1 ms (+37 %) | 6.2 ms (+63 %) | 239 µs (+32 %) |
| the same without BBR | 10.2K · 1.4 ms · 3.5 ms · 177 µs | | | 11.6K (+12 %) | 1.3 ms (−14 %) | 3.4 ms (−5 %) | 157 µs (−10 %) |
| asked over HTTP/2, 16 of 4 streams | 65K · 958 µs · 958 µs · 25 µs | +41 % | −26 % | 88K (+49 %) | 702 µs (−33 %) | 702 µs (−33 %) | 19.7 µs (−27 %) |
| asked over HTTP/2, 64 of 1 stream | 52K · 1.2 ms · 1.2 ms · 32 µs | +19 % | −16 % | 73K (+44 %) | 842 µs (−31 %) | 842 µs (−31 %) | 25 µs (−24 %) |
| YARP 2.3, 13 bytes, 1 | 9.7K · 94 µs · 534 µs · 139 µs | | | 10.9K (+13 %) | 85 µs (−10 %) | 584 µs (+10 %) | 54 µs (−61 %) |
| YARP 2.3, 13 bytes, 16 | 37K · 402 µs · 4.4 ms · 40 µs | | | 55K (+48 %) | 236 µs (−41 %) | 4.5 ms (+2 %) | 32 µs (−21 %) |
| YARP 2.3, 13 bytes, 64 | 48K · 1.2 ms · 4.5 ms · 37 µs | | | 97K (+101 %) | 519 µs (−56 %) | 3.9 ms (−12 %) | 19 µs (−48 %) |

**WebSockets**, messages of 64 bytes: what the rings change, from the least to the most of four campaigns (two of them after a warm-up
of 2 s, two after 8 s), for the machine gave from one to another up to three times fewer messages. *Everyone in a room* gets what
one of them sends, from a loop that writes to one after the other; the next message goes once all have it, and the latency is that
of the last.

| | Messages/s, sockets | Messages/s | p50 | p99 | CPU per message |
|---|---|---|---|---|---|
| each its own message back, 64 connections | 113K to 148K | +109 to +137 % | −50 to −53 % | −65 to −80 % | −45 to −52 % |
| everyone in a room of 20 | 136K to 224K | −17 to +6 % | −6 to +25 % | −30 to +13 % | −43 to −47 % |
| of 50 | 183K to 299K | +15 to +41 % | −12 to −21 % | −36 to −54 % | −39 to −42 % |
| of 200 | 205K to 336K | +29 to +39 % | −15 to −21 % | −20 to −54 % | −31 to −37 % |
| of 1,000 | 107K to 307K | +20 to +168 % | −10 to −63 % | −56 to +18 % | −26 to −63 % |

**At a rate the server can hold**, latency is no longer the inverse of the throughput. 13 bytes, 64 connections, sockets → rings:

| Requests/s | p50 | p99 | p99.9 | CPU per request |
|---|---|---|---|---|
| 5,000 | 530 → 334 µs | 939 → 531 µs | 2.7 → 0.6 ms | 22 → 19 µs |
| 20,000 | 291 → 234 µs | 701 → 591 µs | 2.3 → 0.8 ms | 17 → 8.3 µs |
| 60,000 | 318 → 266 µs | 909 → 560 µs | 2.1 → 0.7 ms | 14 → 7.9 µs |

**On one processor**, as in a small container, the server warm, requests per second: 13 bytes, 64 connections +115 %; JSON +131 %; 64 KiB
+76 %; 1 MiB +62 %; a file of 4 KiB +200 %; receiving 4 KiB +179 %; `Task.Yield` +88 %; TLS +78 %; a connection per request +36 %; 100 µs of
computing +10 %.

Except where Reno is named, all this was measured with BBR. These figures come from a virtual machine (4 processors of a Xeon at 2.3 GHz, kernel 6.18), the server on two of them and the
load on the two others, through the loopback: they measure the software, without a network card, its interrupts or its
distance. The server is saturated in most rows: its latency is then the inverse of its throughput. Differences below 10 % come and
go from one run to the next, more for a p99. Nothing was measured on arm64, nor on a machine of many processors.

## Where it does not win

- **HTTP/2 with many streams on few connections**: level. The work is in Kestrel's streams, on the thread pool.
- **Code that other threads resume again and again** (events, the tokens of a model, several calls to a database): level to 8 % more requests,
  for the request then runs on the thread pool, as on the sockets. The median is 10 to 39 % shorter, the p99 up to 43 % longer.
- **Large responses from memory that is copied** (over HTTP/2, without a `Content-Length` or without `UseRingFiles`) gain the
  least of all sizes: 28 % at 1 MiB with BBR, 72 % without.
- **1 MiB sent to another server on the same machine, with BBR**: 27 % fewer requests than on the sockets. BBR takes the rings' connections
  for slower ones (87 to 130 Gbit/s, and not 175 to 262), and spaces their packets with a timer, a fifth of the CPU there. 12 to 17 %
  more requests without BBR. Before large pieces were sent from where they are, it was 48 % fewer.
- **Code that computes** (100 µs per request) gains what the transport cost: 10 %.
- **A timer, or a server that is waited for**: the wait decides the rate. What is gained is CPU: 41 % less with `Task.Delay(1)`.
- **Memory while serving**: up to 26 MB more, the buffers the rings lend (16 MiB per ring at most, kept once allocated); less in most rows.
- **Allocations of a request that waits** (`Task.Delay(1)`): 0.7 KB, against 0.55. Coming back to the ring costs an object per wait.
- **The first answer of a process** comes about 70 ms later (.NET 10: 407 ms after the start, against 335), for the library is compiled
  as it first runs; 30 ms later with its two assemblies compiled beforehand, as `PublishReadyToRun` does for an application. The rings
  are ahead from the first second on.
- **Calls to other servers from a server on Kestrel's sockets**, with one connection or answers of 64 KiB: level.
- **A message to everyone in a small room**: with 20 connections, from 17 % fewer to 6 % more, for about half the CPU. Kestrel's sockets
  write and send on two processors at once; here the round is over before a ring could be woken to help.
- **The p99 of SignalR with few connections**: 2.2 to 2.6 ms with 16, against 1 to 1.4, on two processors; the median is half.
  SignalR answers from the thread pool, so that both processors are always busy, and the kernel leaves the two rings on the same one
  for a while: one waits for the other, until the next tick (4 ms at 250 Hz). A ring that sees another one wait behind it for
  0.2 ms [sends it to a processor that has none](performance-details.md#linux-a-real-nvme-drive-bare-metal); without that, 4.1 ms. With one ring for the two processors, the p99
  is 0.5 to 0.7 ms and the median doubles.
- **`ResumeOnThreadPool` with few connections**: 16 connections cost 10 % more CPU per request than on the sockets, for 34 % more
  requests.

## Measured and dropped

| Idea | Result |
|---|---|
| Resuming requests on their ring with the context of the code that lives there (`RingPool.Run`) | A request that blocks on an asynchronous method then waits for the thread it blocks: a deadlock, in code that is correct everywhere else in ASP.NET Core. Hence [a context of their own](#where-a-request-runs), under which the ring goes on. |
| The application's code always on the thread pool, to share the processors better | 16 processors: 24 % fewer short requests with 16 connections and 31 % with 64. At 100K requests per second, 2.5 processors at work and not 0.8. That is `ResumeOnThreadPool`, for an application that computes a lot. |
| The application's code on threads of the library, one beside each ring | 28 % fewer short requests with 64 connections, on the same processor as the ring or not. |
| Two or four rings for each processor, that the kernel shares between them | 11 to 15 % and 29 % fewer short requests with 64 connections; crowded connections: 19K and 37K requests, and not 64K. |
| Taking what waits on a busy ring without [its connection](#where-a-connection-lives) | 36K requests, and not 64K: what follows still arrives on the busy ring, which sees it once its code returns. |
| Choosing by the route, or by what a connection carried last | A ring sees bytes: the route is known too late. Behind a proxy a connection carries requests of all kinds, and the same one would run here or there by chance. |
| Bringing a request back to its ring after each `await` | A response in fifty pieces that come from other threads: 60 to 74 % fewer requests than on the sockets, and 2 to 10 % more with [the rule](#where-a-request-runs). |
| A number of returns for each request, without the memory of what the last ones of the connection did | The same response: 16 to 18 % fewer requests than on the sockets with one return, 28 % with two, 37 with four. |
| Never bringing it back | One piece of work elsewhere: 2 % fewer requests than on the sockets, and not 15 % more. 256 requests that wait for a timer: 18 % less CPU, and not 32. |
| Beginning the next requests of a connection on the thread pool after a single one that came back too often | Where one request in fifty does, 58 % more requests than on the sockets, and not 118. |
| Giving the context of the request to all the code of a call, .NET's too | .NET hands each `await` that wants none to the thread pool: 46 % fewer calls to another server with 16 connections, 29 % with 64. Hence [the mark of a call](#calls-to-other-servers). |
| Recognizing .NET's code in a call from what waits for its tasks | It takes a private field of `Task`, and .NET 11 made its own libraries another way: they were not recognized any more. The chain of handlers is known when a client is made. |
| Learning of the end of a wait through an `eventfd` registered on the ring, rather than with a second thread | The kernel (6.18) signals it up to 20 ms late: 50 requests per second served during a wait, not 11,000. |
| Waking a ring with a message (`IORING_REGISTER_SEND_MSG_RING`, Linux 6.13) rather than an `eventfd` | Level: 7 µs for the thread that wakes, 11 µs until the ring runs. The cost is the processor's, that has to be woken. |
| Sending large pieces of memory [from where they are](#large-pieces-of-memory) in every application, without `UseRingFiles` | Whoever answers shortly pays for the look at each response: 1 to 3 % fewer requests of 13 bytes and of JSON. |
| Lending a ring's connections 8 receive buffers at most, so that they stay in the processor's cache | 12 to 16 % fewer bodies of 1 MiB received, 14 to 17 % more CPU: the kernel ran out all the time. The number that follows the need settles at 32. |
| Naming a connection's socket by its place in a table of the ring (`IOSQE_FIXED_FILE`) when sending, so that the kernel does not look its descriptor up | Nothing certain, with 64, 1,024 or 4,096 connections: from 4 % less CPU to 2 % more. It takes two calls more for each connection. |
| Handling 64 or 256 completions at a time rather than 32 | Nothing, with 64, 1,024 or 4,096 connections (from 3 % less CPU to 4 % more). |
| [Asking ahead](#receiving) for the bytes received, the objects of a request's headers, or what the waiting task refers to, too | Nothing more than what the connection's objects give. |
| Large pages for the whole process (`transparent_hugepage=always`) | Nothing, with 64 or 1,024 connections. |
| Receive buffers in pages of 2 MiB | 2 to 6 % fewer bodies of 1 MiB received, and 10 to 14 MB more. |
| Sending small files from the cache without a copy | 7 % more CPU than reading them, up to 32 KiB. |
| Mapping files into memory, or `splice`, rather than `sendfile` | A mapping costs what reading does; `splice` is level with `sendfile`. |
| Asking the kernel which pages of a file are cached (`cachestat`) | Refused to who does not own the file, as most services do not own what they serve. |
| Resuming HTTP/2 connections on the thread pool, where Kestrel runs their requests | No rule holds. In the clear with one stream per connection, 76 % more requests than on the sockets and not 55; over TLS, 12 % and not 30; level with many streams. |
| Calls that come from the thread pool over the rings that serve requests, rather than over a ring apart | At most as fast, and code that holds such a ring could wait for an answer that this ring has to receive. Two rings apart, on two processors: 20 % more requests than on the sockets with HTTP/2, against 60 with one. |
| Waking the rings for any 16 flushes that follow each other on a thread | The tasks of a busy thread pool follow each other as closely, each with its own connection: 9 to 42 % fewer messages with SignalR, 8 to 10 % fewer requests with HTTP/2. The pool's count of what it completed tells them apart. |
| Long answers in turns where nothing short leaves, too | Nobody gains by it, and answers of 16 to 64 KiB lose about a tenth of their throughput, most likely because what was just written has left the processor's cache by the time it is sent. |
| A larger share for files than for memory [beside short answers](#sending), as nobody copies them | The short ones wait twice as long, and the files come no faster that one could tell. |
| Always sending from the ring | Twice the latency with one connection whose requests end on the thread pool (81 to 93 µs, not 41 to 47): the ring has to be woken for each response. |
| Letting the ring sleep until several packets came (`min_wait_usec`, Linux 6.12), for HTTP/2 with many streams | 5 to 8 % fewer requests per second, 11 to 22 % more CPU, for waits of 20, 50 and 100 µs. |
| Having a ring that has not slept for a while give its processor up (`sched_yield`), when code waits on the thread pool | With SignalR it helped for a wrong reason: 88 % of the time a ring waits for a processor, it waits behind another ring. Once the rings are [sent apart](performance-details.md#linux-a-real-nvme-drive-bare-metal), nothing more. After 0.2 ms, 11 % fewer requests for those that end on the thread pool; after 0.8 ms, 13 %. |
| Having a ring give its processor up (`sched_yield`) when another ring waits behind it | Nothing: a p99 of 4.1 ms still. The two go on sharing the processor. |
| Sending from the ring with a system call per connection rather than with its next submission | Level. The submission is kept: one system call, whatever the number of connections. |
| Sending what is ready before the end of a batch that takes long | Level for short requests; a tenth of the throughput lost for those that compute for 100 µs, one system call each. |
| A block of its own for each flush that comes from another thread | HTTP/2 with many streams took 10 % more CPU than Kestrel's sockets: the kernel walked through a list of small pieces. Written on in the same block, 1 %. |
| Reading files by plain calls on a ring that carries several connections, as a ring does for [a single flow](design.md#single-flows-direct-calls) | Dropped without a measure of speed: what the other connections had written waited for the device. |

## Comparing it with Kestrel's sockets

`bench/Evariops.IO.Rings.Kestrel.Bench` is a server that runs on either transport, and `compare.py` measures them in turn on
one Linux machine: requests per second, latency, CPU and allocation per request. It needs `wrk`, `h2load` for HTTP/2, and a C
compiler for WebSockets.

```sh
dotnet build bench/Evariops.IO.Rings.Kestrel.Bench -c Release -f net11.0
bench/Evariops.IO.Rings.Kestrel.Bench/compare.py plain1 plain64 b64k h2 idle
```
