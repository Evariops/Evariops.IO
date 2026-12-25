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
| 13 bytes, 1 | +32 % | −24 % | −77 % |
| 13 bytes, 64 | +182 % | −68 % | −59 % |
| 13 bytes after an `await` that suspends, 64 | +100 % | −56 % | −44 % |
| JSON, 256 | +110 % | −50 % | −51 % |
| 50 small pieces, each flushed, 64 | +66 % | −39 % | −37 % |
| the same, each from the thread pool, 64 | level | −10 % | level |
| 64 KiB, 32 | +231 % | −76 % | −66 % |
| a file of 64 KiB, 32 | +303 % | −74 % | −74 % |
| receive 1 MiB, 16 | +281 % | −76 % | −74 % |
| receive 1 MiB and keep it in a file, 16 | +472 % | −83 % | −77 % |
| 13 bytes over TLS, 64 | +85 % | −48 % | −39 % |
| 1 MiB over TLS, 16 | +105 % | −56 % | −51 % |
| HTTP/2, 16 connections of 16 streams | level | level | level |

A connection that waits costs 7 KB of the process, against 10.7 KB.
[docs/rings/kestrel.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/kestrel.md) has every scenario, the
sockets tuned for this load, where the rings do not win, how they work, and how to measure them on your machine.

## Is it for you?

It pays off for a server of many short requests, of large bodies in either direction, or over TLS, and for one that reads
files with Evariops.IO.Rings: given the same pool, a request, its connection and its files stay on one ring.

It changes little when a request spends its time elsewhere (a database call, 100 µs of computation): what the transport
costs is then a small part of it. HTTP/3 is not concerned: it does not go through these sockets.

## Your code on a ring

By default a request begins on the thread of a ring, which serves other connections too, and comes back there after what it
awaits. One that other threads resume again and again (events, the tokens of a model) stays on the thread pool, and the next ones of
its connection begin there. Write it as for any ASP.NET Core application. What the ring does with code that keeps its thread:

- **Code that waits for a lock or a task** (`.Result`, `.Wait()`, a contended `lock`, a `SemaphoreSlim`): the ring goes on serving
  the others from inside the wait, and what the request waits for runs elsewhere. Blocking on an async method ends, as in any
  ASP.NET Core application, even when that method reads a file through the same `RingPool`.
- **Code that computes for long, or blocks without the runtime knowing** (`Thread.Sleep`, a synchronous call to a database):
  the connections of that ring wait, once, and new ones go to the other rings.

After either, the ring hands its requests to the thread pool for a hundred times as long as its thread was kept. Code that only keeps it for
a few milliseconds once in a while (10 ms per second at most) stays on the ring.

**One wait does not end**: a loop that only spins or sleeps (`SpinWait`, `Thread.Sleep`) until another piece of the *same request*,
started just before, has run. That piece waits for the thread the loop holds. Await it, or block on it with `.Wait()`.

An application that blocks in most of its requests, or whose code you do not control, should say so:

```csharp
builder.WebHost.UseRings(rings => rings.ResumeOnThreadPool = true);
```

## Files

```csharp
app.UseRingFiles();     // before UseStaticFiles, and before what changes the responses (compression)
app.UseStaticFiles();
```

Static files, `Results.File` and `SendFileAsync` then leave from the system's cache without a copy, or are read by a ring into the
very memory that is sent. On Linux, against Kestrel's sockets: 2.7 times the requests per second at 4 KiB, 4 times at 64 KiB, 2.2
times at 1 MiB, and 55 to 74 % less CPU per request.

For a file that many requests read, keep it open, and spare each of them the opening:

```csharp
RingFile video = RingFile.Open("video.mp4", buffered: true);

app.MapGet("/video", context =>
{
    context.Response.ContentLength = video.Length;
    return context.Response.SendFileAsync(video);
});
```

**Large responses from memory leave without a copy too**: a piece of 128 KiB or more written to `Response.Body`, as `Results.Bytes` does,
in clear over HTTP/1.1 and with a `Content-Length`. The write ends once the kernel took it all, and the memory is yours again then.

A large file is sent as it is when it leaves: one that is modified in place during a response arrives as a mix of both contents,
as with any server that sends without copying. Replace files by renaming, as deployments do.

**A body goes straight to a file**, from the memory it was received in:

```csharp
app.MapPut("/videos/{id:guid}", async (Guid id, HttpRequest request) =>
{
    string path = Path.Combine(videos, $"{id}.mp4");
    using (RingFile file = RingFile.Open(path + ".part", FileMode.Create, FileAccess.Write, buffered: true))
        await request.ReceiveFileAsync(file);
    File.Move(path + ".part", path, overwrite: true);
});
```

Against `request.Body.CopyToAsync` to a `FileStream` on Kestrel's sockets: 3 to 6 times the requests per second from 4 KiB to 16 MiB,
and 48 to 77 % less CPU per request, as long as the disk follows. A client that leaves before the end makes it fail. For bytes that
must survive a power cut, `await file.FlushAsync()` before the file is closed. Forms with files (`IFormFile`) are read by ASP.NET Core as ever.

## Calls to other servers

`RingHttpHandler` is `HttpClient`'s own handler, with the same HTTP/1.1, HTTP/2 and TLS, over connections that rings carry:

```csharp
builder.Services.AddHttpClient("catalog", http => http.BaseAddress = new Uri("http://catalog/"))
    .ConfigurePrimaryHttpMessageHandler(() => new RingHttpHandler());
```

For its settings, `new RingHttpHandler(handler => handler.PooledConnectionLifetime = TimeSpan.FromMinutes(5))`. Without
IHttpClientFactory, `new HttpClient(new RingHttpHandler())`, one for the life of the application; for YARP,
`new HttpMessageInvoker(new RingHttpHandler(…))` from an `IForwarderHttpClientFactory`.

Requests per second of a gateway that asks another server for each answer, against sockets on both sides:

| | Calls on the rings, server on Kestrel's sockets | Both on the rings |
|---|---|---|
| 1 connection | level | +24 %, −70 % CPU |
| 16 connections | +42 %, −12 % CPU | +88 %, −35 % CPU |
| 64 connections | +36 %, −26 % CPU | +91 %, −43 % CPU |
| 64 connections, YARP | | +101 %, −48 % CPU |

- **It gains the most in the code of a request that its ring serves**: the answer arrives there. After `ConfigureAwait(false)`, or from the
  thread pool, the call goes over a ring apart, and the code goes on on the thread pool.
- **It works anywhere**: with Kestrel's sockets, in a program without a server, and over .NET's sockets where io_uring is not available.
- **Limits count per ring.** `MaxConnectionsPerServer` and the idle connections are those of each ring that serves requests, plus those of
  all other code. With `MaxConnectionsPerServer = 10` and 8 rings, the other server can see 90.

## In your application

Three things that this transport does not decide, and that pay with it:

- **Read a body that is not for a file with `Request.BodyReader`** rather than `Request.Body`: the bytes are read where the kernel wrote them. On bodies of
  1 MiB, 16 % more requests per second and 32 % less CPU.
- **Call `await Response.StartAsync()` before you write with `Response.BodyWriter`.** Until the response has started, Kestrel lends
  memory of its own by 4 KiB, and copies it. For 64 KiB, at least a third more requests per second, and 37 % less CPU.
- **Give the garbage collector a larger first generation**, if your requests allocate: the environment variable
  `DOTNET_GCgen0size=0x4000000` (64 MB, in hexadecimal). On short JSON responses, 2 to 15 % more requests per second and a p99 lower
  by 20 to 50 %, for 60 MB of memory.

## Settings

| `RingTransportOptions` | Default | |
|---|---|---|
| `Pool` | `RingPool.Shared` | The pool whose rings carry the connections. Share it with the files a request reads. |
| `ResumeOnThreadPool` | `false` | Whether requests always begin on the thread pool, rather than on the ring where that is faster. |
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
