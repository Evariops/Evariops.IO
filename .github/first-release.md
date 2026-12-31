The first release of Evariops.IO.Rings: I/O for .NET 10 and 11 on the kernel's I/O rings, io_uring on Linux and IoRing on Windows 11.

| Package | What it does |
|:--|:--|
| [Evariops.IO.Rings](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings/README.md) | Asynchronous disk I/O: reads, writes, scans, streams and durable commits, without a thread hop nor an allocation for each |
| [Evariops.IO.Rings.Kestrel](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Kestrel/README.md) | Kestrel on io_uring, in one line: `builder.WebHost.UseRings()` |
| [Evariops.IO.Rings.Transport](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Transport/README.md) | The same connections, the files they send, and datagrams of UDP, without ASP.NET Core |

```sh
dotnet add package Evariops.IO.Rings
dotnet add package Evariops.IO.Rings.Kestrel
```

**It needs** Linux 6.18 or later (glibc or musl, x64 or arm64), or Windows 11 24H2 or Windows Server 2025. Where io_uring is refused, as in a container by default, the
files are read by worker threads and Kestrel keeps its own sockets: the same program runs, and says why.

**This is a preview.** The API may change before 1.0: a change that breaks is told in the notes, and moves the minor version. Windows runs the test suite, and its performance is not
published. macOS is for development only.

The [guide](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/guide.md) says how to use it, and
[performance.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/performance.md) where it does not win. A vulnerability is reported
[privately](https://github.com/Evariops/Evariops.IO/blob/main/SECURITY.md).
