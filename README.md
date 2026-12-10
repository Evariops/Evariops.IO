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

Called from ordinary thread-pool code, with every option at its default, against a tuned .NET (`RandomAccess` on an
unbuffered handle, aligned memory, several operations in flight) and, for a single caller, the synchronous
`RandomAccess.Read`, the fastest .NET code there. .NET 10, 6 December 2026; throughput per second, then CPU per
operation.

| Scenario | Windows: .NET | Windows: Evariops.IO.Rings | Linux: .NET | Linux: Evariops.IO.Rings |
|---|---:|---:|---:|---:|
| One caller reading block after block | 10.2K · 33 µs · p50 92 µs | **11.4K · 25 µs · p50 82 µs** | 12.7K · 17 µs | **12.7K · 16 µs** |
| 16 callers reading 4 KiB blocks | 167K · 30 µs | **177K · 16 µs** | 170K · 32 µs | **177K · 4.8 µs** |
| 256 callers | 846K · 23 µs | **1.04M · 21 µs** | 249K · 24 µs | **1.27M · 11 µs** |
| 100,000 callers | 708K · 141 B/op | **873K · 36 B/op** | 273K | **1.05M** |
| Sequential read | 13.3 GB/s · 112 µs/MiB | **13.3 GB/s · 65 µs/MiB** | 14.3 GB/s · 554 µs/MiB | **16.2 GB/s · 87 µs/MiB** |
| 256 writers, 4 KiB | 224K · 74 µs | **497K · 39 µs** | 187K · 27 µs | **1.32M · 5.3 µs** |

Windows: an NVMe drive (PCIe 5.0) with BitLocker and an endpoint security agent. Linux: WSL 2 on the same machine,
with a RAM-backed device that has a 50 µs latency, so those numbers show the software path rather than a drive.
Against DiskSpd, the native tool, on the same file: the same CPU per read within a few µs, and as much throughput or
more. At one and sixteen callers the CPU saved comes mostly from not taking .NET's asynchronous path (the library makes
a synchronous call for a caller alone on its ring), not from the ring itself. Evariops.IO.Rings does not win everywhere:
its latency tail on Windows (p99 at 100,000 callers 609 ms against 298 ms, and some of those callers wait seconds;
ring code serves them evenly), durable commits on Windows (1 to 11 % below a tuned .NET), several deep flows of
ordinary code (start them with `pool.Run`), a pool limited to a few rings with code that computes after its awaits. [docs/performance.md](docs/performance.md) has every method, both tables per system, the losses and the
method; [docs/guide.md](docs/guide.md#where-your-code-runs) says where your code runs.

## Is it for you?

Evariops.IO.Rings pays off for code that does a lot of disk I/O: a database or a storage engine, an index, a log, a file
server, a pipeline that reads large files. It also helps any service whose thread pool is under pressure, since its
I/O no longer waits for a pool worker.

Which mode for which load: many light flows, the default; a flow that keeps many operations in flight, or a device that
answers at once, ring code (`pool.Run`); code after its awaits that you do not control, `ResumeMode.ThreadPool`. It is
built for unbuffered I/O into aligned memory: data that is already in the system cache is off target.

It is not for you if:

- **Your code is synchronous.** Evariops.IO.Rings is asynchronous only, and blocking on one of its operations (`.Result`,
  `.Wait()`) is not supported. Use .NET's synchronous file API on that path.
- **You open a file now and then.** `FileStream` and `File.ReadAllBytesAsync` are simpler, and fast enough.
- **You run on Windows 10, Windows Server 2022 or a Windows 11 release before 24H2.** Their I/O ring lacks what
  Evariops.IO.Rings needs, or they have none.

## Requirements

- .NET 8, 10 or 11, 64-bit.
- Windows 11 24H2 or later, or Windows Server 2025 (I/O ring version 4).
- Linux 6.1 or later, on x64 (arm64 builds but has not run yet); 6.18 or later is recommended. Where io_uring is not available (RHEL's default sysctl, the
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
