# Evariops.IO.Rings

The kernel's I/O rings for .NET, and files on them: asynchronous disk I/O on io_uring (Linux) and IoRing (Windows 11).

The network runs on the same rings, in two packages of its own: [Evariops.IO.Rings.Kestrel](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Kestrel/README.md)
for ASP.NET Core, and [Evariops.IO.Rings.Network](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Network/README.md) for a server of one's own.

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

> **Status: preview.** The API can still change before 1.0.

```sh
dotnet add package Evariops.IO.Rings
```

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

On a fast NVMe drive, with every option at its default: how much each one does in a second, and **how many cores it takes** for that. Blocks of 4 KiB at random places, unless the line says otherwise.

| | Ordinary .NET | cores | Tuned .NET | cores | Evariops.IO.Rings | cores | Δ speed | Δ CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Reads** | | | | | | | | |
| 1 caller | 27.3K | 0.18 | 28.1K | 0.15 | 28.0K | 0.17 | −1 % | +15 % |
| 16 callers | 406K | 2.4 | 420K | 1.9 | 409K | 1.7 | −3 % | −9 % |
| 256 callers | 1.84M | 31 | 2.23M | 19 | 2.33M | 13 | +4 % | **−38 %** |
| 100,000 callers | 777K | 5.4 | 2.33M ᵃ | 27 | 2.28M | 16 | −2 % | **−37 %** |
| A file in sequence, GB | 10.4 | 1.2 | 15.0 | 1.4 | 14.9 | 0.70 | 0 % | **−50 %** |
| **Writes** | | | | | | | | |
| 16 callers | – | – | 1.13M ᵃ | 5.7 | 1.05M ᵃ | 4.5 | −7 % | **−14 %** |
| 256 callers | – | – | 1.53M ᵃ | 18 | 2.64M ᵃ | 12 | **+73 %** | **−63 %** |
| 256 callers, durable | 9.3K | 1.0 | 190K | 1.0 | 193K | 1.2 | +2 % | +16 % |
| A new file in sequence, GB | 6.7 | 1.2 | 8.1 | 1.7 | 11.7 | 2.0 | **+44 %** | **−19 %** |

**Δ speed** and **Δ CPU** compare the library with tuned .NET, the harder of the two to beat. Δ CPU is for the same work: a way that reads twice as much may take twice the cores. In bold, better by more than 10 %.

*Ordinary .NET* is what one writes: `FileStream`, or `RandomAccess` on `File.OpenHandle`. *Tuned .NET* opens the file without the system's cache, for which .NET has no option. Each figure is that of the fastest way; with 1 or 16
callers, a synchronous call on a thread per caller. **The same read with `await` takes 1.3 cores for 1 caller, and 7.1 for 16.** With 100,000 callers, .NET serves as many as its thread pool has threads, and Evariops.IO.Rings all of them.

ᵃ Measured a few hours before the rest. – Ordinary writes go to memory first: not the same work.

Bare-metal Linux 7.3, a Samsung 9100 PRO (PCIe 5) and a Ryzen 9 7950X (16 cores, 32 logical processors, which are the cores counted here), .NET 11, 2 January 2027. For 256
readers, and in sequence, the drive sets the pace, and what is left to gain is CPU. Evariops.IO.Rings does not win everywhere: 16 writers
write 7 % less than with a synchronous thread for each, for 14 % less CPU, and one caller that keeps 32 writes in flight writes 543K blocks per
second on 1 core, where the tuned .NET writes 968K on 14. [docs/rings/performance.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/performance.md)
says what to expect, where it does not win and which mode to choose; [docs/rings/guide.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/guide.md#where-your-code-runs)
says where your code runs. The library runs on Windows too; its figures there are not published.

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

- .NET 10 or 11, 64-bit.
- Windows 11 24H2 or later, or Windows Server 2025 (I/O ring version 4).
- Linux 6.18 or later, with glibc 2.28 or later or musl (Alpine), on x64 (arm64 runs the test suite in CI, and has not been measured). On an older kernel, or where io_uring is not available (RHEL's default sysctl, the
  seccomp profiles of Docker and Podman, an old kernel), the same API runs on worker threads, with the throughput of
  .NET's own file I/O. `RingPool.Backend` tells which engine runs and why.

**macOS is not a target: it has a compatibility mode, and no more.** Code written for Linux or Windows builds and runs on a Mac
with Apple silicon (macOS 14.4 or later), to develop and test there. The system has no I/O ring: the same API runs on worker
threads, with about the throughput of .NET's own file I/O, for more CPU under load. CI does not test it, and it is not meant
for production. `RingPool.Backend` says "compatibility mode" there.

## Four rules

1. **Always await.** The package includes an analyzer that reports blocking waits on an Evariops.IO.Rings operation
   (`EVA1001`) and synchronous use of a `RingStream` (`EVA1002`) as compile errors.
2. **Dispose every `IoLease` once, and soon.** A lease holds one of its ring's buffers. Used after that, it throws: it never shows the bytes of
   whoever has the buffer next.
3. **Unbuffered files need aligned I/O.** Files open unbuffered by default: offsets, lengths and memory must be
   multiples of `file.Alignment`. Leases and `RingMemory` are aligned.
4. **Know where your code resumes.** By default, on a `Evariops.IO ring N` thread: code that is correct on any thread
   is correct there, but do not block or compute for long right after an await (the library moves such code to the
   thread pool and reports it, the first time after it held a ring that other callers share). With
   `ResumeMode.ThreadPool`, on the thread pool, always. Ring code (`pool.Run`) stays on its ring: it must never block.
   [docs/rings/guide.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/guide.md#where-your-code-runs) compares the three modes.

## Documentation

- [docs/rings/guide.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/guide.md): using Evariops.IO.Rings in an application. Reading, writing, where your code runs,
  behavior under load, options, monitoring.
- [docs/rings/design.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/design.md): how it works and why, with the measurements behind each choice.
- [docs/rings/performance.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/performance.md): what to expect, where Evariops.IO.Rings does not win, which mode to choose. Every table is in [performance-details.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/performance-details.md).
- [docs/rings/benchmarks.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/benchmarks.md): running the benchmarks and the measurement tools.

## License

[MIT](https://github.com/Evariops/Evariops.IO/blob/main/LICENSE).
