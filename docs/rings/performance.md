# Performance

On a fast NVMe drive, the drive sets the pace: from 256 callers on, Evariops.IO.Rings reads as fast as the best .NET code, and leaves cores free for the rest of your
application. It writes faster when there are many writers. With a few callers, it is level with a synchronous call on a thread of its own, and takes far fewer cores than an `await` of .NET.

- [Against .NET](#against-net) · [Where it does not win](#where-it-does-not-win) · [Which mode to choose](#which-mode-to-choose)
- [What is compared](#what-is-compared) · [How it was measured](#how-it-was-measured)

Every table, the other machines, fio, and what we tried: [performance-details.md](performance-details.md).

## Against .NET

How much each one does in a second, and **how many cores it takes** for that. Blocks of 4 KiB at random places, unless the line says otherwise.

| | Ordinary .NET | cores | Tuned .NET | cores | Evariops.IO.Rings | cores | Δ speed | Δ CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Reads** | | | | | | | | |
| 1 caller | 27.3K | 0.18 | 28.1K | 0.15 | 28.0K | 0.17 | −1 % | +15 % |
| 16 callers | 406K | 2.4 | 420K | 1.9 | 409K | 1.7 | −3 % | −9 % |
| 256 callers | 1.84M | 31 | 2.23M | 19 | 2.33M | 13 | +4 % | **−38 %** |
| 100,000 callers | 777K | 5.4 | 2.33M ᵃ | 27 | 2.28M | 16 | −2 % | **−37 %** |
| 1 caller, 32 at once | – | – | 568K ᵃ | 8.2 | 522K ᵃ | 1.0 | −8 % | **−86 %** |
| A file in sequence, GB | 10.4 | 1.2 | 15.0 | 1.4 | 14.9 | 0.70 | 0 % | **−50 %** |
| **Writes** | | | | | | | | |
| 16 callers | – | – | 1.13M ᵃ | 5.7 | 1.05M ᵃ | 4.5 | −7 % | **−14 %** |
| 256 callers | – | – | 1.53M ᵃ | 18 | 2.64M ᵃ | 12 | **+73 %** | **−63 %** |
| 1 caller, 32 at once | – | – | 968K ᵃ | 14 | 543K ᵃ | 1.1 | −44 % | **−86 %** |
| 256 callers, durable | 9.3K | 1.0 | 190K | 1.0 | 193K | 1.2 | +2 % | +16 % |
| A new file in sequence, GB | 6.7 | 1.2 | 8.1 | 1.7 | 11.7 | 2.0 | **+44 %** | **−19 %** |
| **Small files**, 64 KiB | | | | | | | | |
| 16 callers | – | – | 200K ᵃ | 5.4 | 173K ᵃ | 2.0 | −14 % | **−58 %** |
| 64 callers | – | – | 212K ᵃ | 2.5 | 206K ᵃ | 2.7 | −3 % | +14 % |

**Δ speed** and **Δ CPU** compare the library with tuned .NET, the harder of the two to beat. Δ CPU is for the same work: a way that reads twice as much may take twice the cores. In bold, better by more than 10 %.

Each .NET figure is that of the fastest way that was measured. With 1 or 16 callers, it is a synchronous call on a thread per caller. **The same read with `await` takes 1.3 cores for 1 caller, and 7.1 for 16.**

With 100,000 callers, .NET serves as many as its thread pool has threads, 35 for the ordinary one here and 275 for the tuned one. The others read nothing for as long as those go on.

ᵃ Measured a few hours before the rest. – Not measured, or not the same work: ordinary writes go to memory first.

## Where it does not win

- **One caller that keeps many operations at once.** It lives on one ring, which is one core. The tuned .NET goes further, with 8 to 14 cores. Share the work between several callers.
- **16 callers** that write, or that open small files: 7 and 14 % slower than the tuned .NET, for fewer cores.
- **Durable writes**: the drive sets the pace, and a synchronous write on a thread per caller does as well. With 64 callers, the library writes 12 % less.
- **Data already in the system's cache**: the library goes to the drive, unless the file is opened with `buffered: true`. Even then, `FileStream` reads up to 1.4 times as fast, and a mapped file more. ᵇ
- **Code that waits synchronously** for an operation: not supported. Use .NET's synchronous calls there.
- **Few rings, and code that computes after each read**: 64 callers on 4 rings that compute for 20 to 100 µs read 16 to 26 % less than with the tuned .NET. Choose another mode, below. ᵇ

ᵇ Measured in December, in a virtual machine.

## Which mode to choose

| Mode | How | Choose it when |
|---|---|---|
| On the ring (default) | nothing to do | your code is short after each `await` |
| On the thread pool | `new RingPoolOptions { Resume = ResumeMode.ThreadPool }` | it computes or blocks, or you do not control it |
| Ring code | `pool.Run(async () => ...)` | the code is yours, never blocks, and does a lot of I/O |

What each one costs, on the same drive ᵃ:

| | On the ring | cores | On the thread pool | cores | Ring code | cores |
|---|---:|---:|---:|---:|---:|---:|
| 1 caller reading | 28.1K | 0.15 | 25.0K | 1.6 | 28.1K | 0.14 |
| 16 callers reading | 411K | 1.6 | 365K | 9.9 | 420K | 1.9 |
| 256 callers reading | 2.33M | 13 | 1.98M | 26 | 2.33M | 13 |
| 256 callers writing | 2.64M | 12 | 1.89M | 26 | 2.68M | 10 |

The thread pool costs the most cores: each operation wakes two threads. It is the price of code that cannot hold up anybody else. What happens when your code computes for longer is
measured [there](performance-details.md#linux-work-after-each-read).

## What is compared

```csharp
// Ordinary .NET. Also measured: FileStream, a mapped file, and the synchronous calls on a thread per caller
using SafeFileHandle handle = File.OpenHandle(path, options: FileOptions.Asynchronous);
await RandomAccess.ReadAsync(handle, buffer, offset);

// Tuned .NET: the same call on a file opened without the system's cache, for which .NET has no option, and aligned memory
using var direct = new SafeFileHandle(open(path, O_RDONLY | O_DIRECT | O_CLOEXEC), ownsHandle: true); // P/Invoke
await RandomAccess.ReadAsync(direct, aligned, offset);

// Evariops.IO.Rings, every option at its default
using RingFile file = RingFile.Open(path);
using RingMemory memory = RingMemory.Allocate(4096);
await file.ReadAsync(offset, memory.Memory);
```

On Linux, .NET has no asynchronous file I/O: each `ReadAsync` is a blocking call that holds a thread of the pool. That is what the cores go to.

**Ordinary .NET is what you have today; tuned .NET tells what is ours.** Without the second one, part of the gain would only be that of avoiding the system's cache.

## How it was measured

- **Machine**: Ryzen 9 7950X (16 cores, counted here as 32 logical processors), Samsung 9100 PRO (PCIe 5), XFS, Linux 7.3, .NET 11, 2 January 2027.
- **Cores**: all that the process uses, and the machine's interrupts.
- **Reads come from the drive**: the cache is emptied before each case and no block is read twice. The kernel's count confirms it.
- **Figures**: the median of 3 passes of 1 or 2 seconds, begun on a quiet machine. Every block read is checked.
- **Reproduce it**: [benchmarks.md](benchmarks.md).

The library runs on Windows too. Its figures there are not published.
