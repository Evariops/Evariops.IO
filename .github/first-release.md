Evariops.IO.Rings brings Linux's io_uring to .NET 10 and 11, for network connections and for files. This is its first public release.

On Linux, .NET runs each asynchronous file read as a blocking call on a thread-pool thread, and serves sockets through epoll. With io_uring, an application hands its work to the kernel in batches and collects the results the same way, so less CPU goes into system calls and thread switches. You don't need to know how io_uring works to use this library.

## Your ASP.NET Core app: one line

```sh
dotnet add package Evariops.IO.Rings.Kestrel
```

```csharp
var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseRings(); // the only change
```

Routing, middleware, TLS, HTTP/2 and logging are still Kestrel's. Where io_uring isn't available, Kestrel keeps its usual sockets and your app runs as before. On Linux, the log tells you when that happens, and why.

Compared with Kestrel's own sockets:

| Workload | Requests per second | CPU per request |
|:--|:--|:--|
| 13-byte response, 64 connections | 2.8× | −59% |
| JSON, 256 connections | 2.1× | −51% |
| Receiving 1 MiB, 16 connections | 3.8× | −74% |
| 13-byte response over TLS, 64 connections | 1.85× | −39% |
| 100 µs of computing per request, 64 connections | 1.1× | −7% |
| HTTP/2, 16 connections with 16 streams each | about the same | about the same |

These figures come from a server with two processors in a virtual machine, with the client on the same machine (.NET 11, Linux 6.18). Most of these requests do almost nothing, which shows the transport at its best. If your requests spend their time in a database or in your own code, expect a smaller gain. [All the results, including where it doesn't win](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/kestrel.md#what-it-brings).

## Files

```sh
dotnet add package Evariops.IO.Rings
```

```csharp
using Evariops.IO.Rings;

using RingFile file = RingFile.Open("data.bin");
using IoLease block = await file.ReadAsync(offset: 0, length: 4096);
Console.WriteLine($"{block.Span.Length} bytes, read by {RingPool.Shared.Backend}");
```

There are also scans with read-ahead, streams, and durable writes.

It is built for programs that do a lot of disk I/O, such as a storage engine, an index or a file server. On a PCIe 5 NVMe drive with 256 concurrent callers, it read as fast as the best tuned .NET code for 40% less CPU, and wrote 1.7 times as much for a little over a third of the CPU per write. With only a few callers, or for data that is already in the system's cache, .NET's own file API does as well or better. [All the results](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/performance.md).

## Servers without ASP.NET Core

[Evariops.IO.Rings.Network](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Network/README.md) gives you TCP connections as pipes, the files they send, and UDP datagrams. Its page starts with a complete echo server. It runs on Linux only.

## Before you try it

- **Linux:** io_uring is used from Linux 6.18 (check with `uname -r`), on x64 and arm64, with glibc or musl. The tests run on arm64, but its performance hasn't been measured. On an older kernel, files go through worker threads and Kestrel keeps its sockets.
- **Containers:** Docker and Podman block io_uring by default. Your app still runs, but without the gain. [Here is how to allow it](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/guide.md#in-a-container).
- **Windows:** on Windows 11 24H2 and Windows Server 2025, files use the system's own I/O ring. Kestrel keeps its sockets. There are no published performance figures yet.
- **macOS:** for development only.
- **Code that blocks:** if many of your requests wait synchronously (`.Result`, a synchronous database call), keep them on the thread pool with `UseRings(rings => rings.ResumeOnThreadPool = true)`.

## What 0.1 means

The API can still change before 1.0. A breaking change will raise the minor version and be listed in the release notes. The three packages are always released together, with the same version.

Every change is tested on Linux (x64, arm64, Alpine and two kernel versions) and on Windows, and under a load test that checks every byte. It is still a first release: start with a service that you can roll back easily, and compare before and after.

## Tell us how it goes

If something breaks, or if your app gets slower, please [open an issue](https://github.com/Evariops/Evariops.IO/issues) with your kernel version, your .NET version and the value of `RingPool.Shared.Backend`. Please report security problems [privately](https://github.com/Evariops/Evariops.IO/blob/main/SECURITY.md).

To go further, read the [guide](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/guide.md) for files, and the [Kestrel page](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Kestrel/README.md) for static files, calls to other servers and settings.
