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

On a fast NVMe drive, called from ordinary code with every option at its default, against .NET as one writes it and .NET tuned for the drive, each time the fastest way of several:

- **ordinary .NET**: `FileStream`, `File.OpenHandle` with `RandomAccess`, synchronous with a thread per caller or asynchronous, or a mapped file. It goes through the system's cache, which was emptied before, and no block is
  read twice: it reads the drive as the others do;
- **tuned .NET**: `RandomAccess` on a handle opened without the cache, for which .NET has no option, and aligned memory: asynchronous on a shared handle, or on one per caller, or with the thread pool's minimum raised to the
  number of callers, or synchronous with a thread per caller.

Throughput per second, then the **cores** it takes, interrupts included. **Bold**: ahead of the tuned .NET by more than 10 % in throughput or in CPU per operation, and not behind by more than that in the other.

| Scenario | Ordinary .NET | Tuned .NET | Evariops.IO.Rings |
|---|---:|---:|---:|
| One caller reading 4 KiB block after block | 27.3K · 0.2 cores ¹ | 28.1K · 0.2 cores ¹ | 28.0K · 0.2 cores |
| 16 callers | 406K · 2.4 cores ¹ | 420K · 1.9 cores ¹ | 409K · 1.7 cores |
| 256 callers | 1.84M · 31 cores ² | 2.24M · 21 cores | **2.33M · 13 cores** |
| 100,000 callers | 0.78M · 5.4 cores ³ | 2.33M · 27 cores ³ | **2.28M · 16 cores** |
| 16 writers, 4 KiB | ⁴ | 1.13M · 5.7 cores ¹ | **1.05M · 4.5 cores** |
| 256 writers | ⁴ | 1.53M · 18 cores | **2.64M · 12 cores** |
| 256 writers of durable blocks | 9.3K · 1.0 core ¹ | 190K · 1.1 cores ¹ | 193K · 1.2 cores |
| Sequential read | 10.4 GB/s · 1.2 cores ¹ | 15.0 GB/s · 1.4 cores | **14.9 GB/s · 0.7 core** |
| A new file, written in sequence | 6.7 GB/s · 1.2 cores | 8.1 GB/s · 1.7 cores | **11.7 GB/s · 2.0 cores** |

¹ A synchronous call, with a thread per caller. Ordinary code that awaits `RandomAccess.ReadAsync` takes 1.3 cores for one caller, and 7.1 for 16.

² A mapped file, with a thread per caller. Code that awaits `RandomAccess.ReadAsync` reads 0.91M on 6.7 cores: its pool has some 35 threads, and each read holds one.

³ For as many callers as its pool has threads, about 35 for the ordinary .NET and 275 for the tuned one, which had begun with more: the others read nothing during the 2 seconds of the measurement. Evariops.IO.Rings served them all.

⁴ These writes go to memory, and reach the drive together at the end: not the same work.

Bare-metal Linux 7.3, a Samsung 9100 PRO (PCIe 5) and a Ryzen 9 7950X (16 cores, 32 logical processors, which are the cores counted here), .NET 11, 2 January 2027; the writers of ordinary blocks, and the tuned .NET of 100,000 callers, a few hours before the rest. For 256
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
