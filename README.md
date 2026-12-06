# Evariops.IO.Rings

Asynchronous disk I/O for .NET on the kernel's I/O ring: IoRing on Windows 11, io_uring on Linux.

In .NET, every asynchronous file operation ends on the thread pool: the completion is handed to a worker, and your
code resumes there. Evariops.IO.Rings runs each I/O ring on a thread of its own, and lets you choose where your code
resumes, in one of three modes:

- **Resume on the ring** (the default): your code resumes on the ring's thread while it is short, without a thread
  hop; code that blocks or computes for long goes to the thread pool, and the library says which code it was.
- **Resume on the thread pool** (`RingPoolOptions.Resume = ResumeMode.ThreadPool`): as with .NET's own file I/O, for
  code after its awaits that you do not control.
- **Ring code** (`pool.Run`): the code lives on a ring of its own, always resumes there, and must never block.

Operations allocate nothing, a ring that waits for the device does not use a processor, and I/O keeps going when the
thread pool is busy or starved.

> **Status: preview (0.3.0-preview).** The API can still change. The package is not on NuGet yet: build it from
> this repository.

```csharp
using Evariops.IO.Rings;

using RingFile file = RingFile.Open("data.bin", FileMode.Open, FileAccess.ReadWrite);

// Read 4 KiB into a buffer owned by the ring: no copy, no allocation. Dispose the lease when done.
using (IoLease page = await file.ReadAsync(offset: 0, length: 4096))
    Parse(page.Span);

// Write a record and make it durable in the same request.
using RingMemory record = RingMemory.Allocate(4096);   // unbuffered I/O needs aligned memory
Fill(record.Memory.Span);
await file.WriteAsync(offset: 8192, record.Memory, writeThrough: true);

// Read a whole file in order, with a read-ahead that adapts to how fast you consume it.
await foreach (IoBlock chunk in file.ScanAsync())
    Hash(chunk.Span);
```

## What you get

Called from ordinary thread-pool code, with every option at its default, against the fastest code we could write
with the .NET file APIs (`RandomAccess` on an unbuffered handle). .NET 10, throughput per second.

| Scenario | Windows: .NET | Windows: Evariops.IO.Rings | Linux: .NET | Linux: Evariops.IO.Rings |
|---|---:|---:|---:|---:|
| Hundreds of callers reading 4 KiB blocks | 931K | **1.07M** | 251K | **1.21M** |
| One caller reading block after block (CPU per read) | 61 µs | **20 µs** | 102 µs | **16 µs** |
| Sequential read | 11.6 GB/s (3.3 with `FileStream`) | **13.7 GB/s** | 2.4 GB/s (`FileStream`) | **15.6 GB/s** |
| 256 writers, 4 KiB | 373K | **486K** | 267K | **1.17M** |
| 64 readers next to a thread pool busy with CPU work | 46K | **673K** | 281K | **663K** |
| 64 readers next to a starved thread pool | 20K (0 on .NET 11) | **626K** | 226K | **714K** |

Windows: an NVMe drive (PCIe 5.0). Linux: WSL 2 on the same machine, with a RAM-backed device that has a 50 µs
latency, so those numbers show the software path rather than a drive. Evariops.IO.Rings does not win everywhere: sequential
writes and durable commits are level with .NET, for less CPU. [docs/performance.md](docs/performance.md) has the
details and the method.

> **These figures predate the code rings**, and were measured with the resumption of ordinary code on the rings that
> completed its operations, which is the default again ([docs/spec-ring-code.md](docs/spec-ring-code.md)); they will be
> measured again. Since then, on Linux, a device that answers at once reads 7M blocks per second from 16 callers and
> more than 10M from 256, and ordinary code that blocks after an await costs its neighbours one hold every few seconds
> instead of several per second. [docs/guide.md](docs/guide.md#where-your-code-runs) says where your code runs.

## Is it for you?

Evariops.IO.Rings pays off for code that does a lot of disk I/O: a database or a storage engine, an index, a log, a file
server, a pipeline that reads large files. It also helps any service whose thread pool is under pressure, since its
I/O no longer waits for a pool worker.

It is not for you if:

- **Your code is synchronous.** Evariops.IO.Rings is asynchronous only, and blocking on one of its operations (`.Result`,
  `.Wait()`) is not supported. Use .NET's synchronous file API on that path.
- **You open a file now and then.** `FileStream` and `File.ReadAllBytesAsync` are simpler, and fast enough.
- **You run on Windows 10, Windows Server 2022 or a Windows 11 release before 24H2.** Their I/O ring lacks what
  Evariops.IO.Rings needs, or they have none.

## Requirements

- .NET 8, 10 or 11, 64-bit.
- Windows 11 24H2 or later, or Windows Server 2025 (I/O ring version 4).
- Linux 6.1 or later, on x64 or arm64; 6.18 or later is recommended. Where io_uring is not available (RHEL's default sysctl, the
  seccomp profiles of Docker and Podman, an old kernel), the same API runs on worker threads, with the throughput of
  .NET's own file I/O. `RingPool.Backend` tells which engine runs and why.

## Four rules

1. **Always await.** The package includes an analyzer that reports blocking waits on an Evariops.IO.Rings operation
   (`EVA1001`) and synchronous use of a `RingStream` (`EVA1002`) as compile errors.
2. **Dispose every `IoLease` once, and soon.** A lease holds one of its ring's buffers.
3. **Unbuffered files need aligned I/O.** Files open unbuffered by default: offsets, lengths and memory must be
   multiples of `file.Alignment`. Leases and `RingMemory` are aligned.
4. **Know where your code resumes.** By default, on a `Evariops.IO ring N` thread: code that is correct on any thread
   is correct there, but do not block or compute for long right after an await (the library moves such code to the
   thread pool and reports it, the first time after it held a ring that other callers share). With
   `ResumeMode.ThreadPool`, on the thread pool, always. Ring code (`pool.Run`) stays on its ring: it must never block.
   [docs/guide.md](docs/guide.md#where-your-code-runs) compares the three modes.

## Documentation

- [docs/guide.md](docs/guide.md): using Evariops.IO.Rings in an application. Reading, writing, where your code runs,
  behavior under load, options, monitoring.
- [docs/design.md](docs/design.md): how it works and why, with the measurements behind each choice.
- [docs/performance.md](docs/performance.md): the numbers, where Evariops.IO.Rings does not win, how they were measured.
- [docs/benchmarks.md](docs/benchmarks.md): running the benchmarks and the measurement tools.

## Build and test

```sh
dotnet build -c Release                       # library, analyzer, tests, benchmark, tools
dotnet test tests/Evariops.IO.Rings.Tests -c Release   # net8.0, net10.0 and net11.0
```

On Linux, `EVARIOPS_IO_RINGS_DISABLEIOURING=1 dotnet test ...` runs the whole suite on the worker-thread engine.
`tools\test.ps1` (Windows) and `tools/linux/test.sh` (Linux, both engines) run every target framework and fail unless
each run accounted for every test: `dotnet test` prints "Passed!" even when the test host died and took a class with
it.

## License

[MIT](LICENSE).
