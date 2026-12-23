# Evariops.IO.Rings.Kestrel

ASP.NET Core on io_uring: the connections of Kestrel are accepted, received and sent by the rings of
[Evariops.IO.Rings](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings/README.md), and each
request is served on the ring where its bytes arrive.

> **Status: preview.** The API can still change before 1.0.

```sh
dotnet add package Evariops.IO.Rings.Kestrel
```

```csharp
var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseRings();
```

That is all. HTTP/1.1, HTTP/2, TLS, limits, middleware and logging are Kestrel's, unchanged. Where io_uring is not
available (another system, a container that refuses it, an old kernel), and for the addresses that are not of TCP/IP
(a Unix socket, a named pipe), Kestrel's own sockets serve as before: the same program runs everywhere. On Linux, the log
says so when it happens, and why.

## What you get

Against Kestrel's sockets with their defaults, on two processors (.NET 11, Linux 6.18, a virtual machine, loopback):

| Response, connections | Requests/s | Median latency | CPU per request |
|---|---|---|---|
| 13 bytes, 1 | +44 % | −29 % | −78 % |
| 13 bytes, 64 | +178 % | −65 % | −54 % |
| JSON, 256 | +109 % | −50 % | −51 % |
| 64 KiB, 32 | +227 % | −78 % | −68 % |
| receive 1 MiB, 16 | +137 % | −55 % | −55 % |
| 13 bytes over TLS, 64 | +92 % | −47 % | −39 % |
| 13 bytes, the request ends on the thread pool, 64 | +21 % | −25 % | −16 % |
| HTTP/2, 16 connections of 16 streams | level | level | +5 % |

A connection that waits costs 2.9 KB, against 6.4 KB.
[docs/rings/kestrel.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/kestrel.md) has every scenario, the
sockets tuned for this load, where the rings do not win, how they work, and how to measure them on your machine.

## Is it for you?

It pays off for a server of many short requests, of large bodies in either direction, or over TLS, and for one that reads
files with Evariops.IO.Rings: given the same pool, a request, its connection and its files stay on one ring.

It changes little when a request spends its time elsewhere (a database call, 100 µs of computation): what the transport
costs is then a small part of it. HTTP/3 is not concerned: it does not go through these sockets.

## Your code on a ring

By default a request begins on the thread of a ring, which serves other connections too. Code that blocks there
(`Thread.Sleep`, `.Result`, a synchronous database call) or computes for long holds them, once: the ring then hands its
requests to the thread pool for a hundred times as long as it was held. An `await` in a request goes on where any `await`
of ASP.NET Core does, without a synchronization context, so blocking on an async method ends as it does elsewhere.

**With one exception, which freezes the connections of the ring for good**: blocking (`.Result`, `.Wait()`) on code that reads or
writes a file through the *same* `RingPool`. Only the ring that is held could complete it. Always await such code, as
Evariops.IO.Rings asks everywhere, or set the option below, with which this cannot happen.

An application that blocks in most of its requests, or whose code you do not control, should say so:

```csharp
builder.WebHost.UseRings(rings => rings.ResumeOnThreadPool = true);
```

## Settings

| `RingTransportOptions` | Default | |
|---|---|---|
| `Pool` | `RingPool.Shared` | The pool whose rings carry the connections. Share it with the files a request reads. |
| `ResumeOnThreadPool` | `false` | Whether requests always begin on the thread pool, rather than on the ring. |
| `MaxReadBufferSize` | 1 MiB | Received and not read yet by the application: past it, the connection stops receiving. |
| `MaxWriteBufferSize` | 64 KiB | Written and not sent yet: past it, `FlushAsync` waits. |
| `Backlog` | 512 | Connections the kernel keeps until they are accepted. |
| `NoDelay` | `true` | `TCP_NODELAY`. |

The last four are those of Kestrel's sockets, with the same defaults. `IRingConnectionFeature`, among the features of a
connection on the rings, counts its bytes and tells when it ended.

## Requirements

- .NET 10 or 11, 64-bit.
- To run on io_uring: Linux 6.1 or later; 6.12 or later is recommended, whose receives share their buffers. Docker's and
  Podman's default seccomp profiles refuse io_uring: allow its three system calls (`io_uring_setup`, `io_uring_enter`,
  `io_uring_register`) in a profile of your own.

The package depends on the version of Evariops.IO.Rings released with it, and on no other.

## License

[MIT](https://github.com/Evariops/Evariops.IO/blob/main/LICENSE).
