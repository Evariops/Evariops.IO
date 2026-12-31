The first release of Evariops.IO.Rings: files and network for .NET 10 and 11 on the kernel's I/O rings: io_uring on Linux, and IoRing on Windows 11 for the files.

| For | Package | What it does |
|:--|:--|:--|
| Files | [Evariops.IO.Rings](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings/README.md) | The rings, and files on them: reads, writes, scans, streams and durable commits, without a thread hop nor an allocation for each |
| The network, with ASP.NET Core | [Evariops.IO.Rings.Kestrel](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Kestrel/README.md) | Kestrel's connections on io_uring, in one line: `builder.WebHost.UseRings()` |
| The network, for a server of one's own | [Evariops.IO.Rings.Network](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Network/README.md) | TCP connections, the files they send, and UDP datagrams on io_uring, without ASP.NET Core |

```sh
dotnet add package Evariops.IO.Rings
dotnet add package Evariops.IO.Rings.Kestrel
dotnet add package Evariops.IO.Rings.Network
```

**It needs** Linux 6.18 or later (glibc or musl, x64 or arm64), or Windows 11 24H2 or Windows Server 2025. Where io_uring is refused, as in a container by default, the
files are read by worker threads and Kestrel keeps its own sockets: the same program runs, and says why.

**This is a preview.** The API may change before 1.0: a change that breaks is told in the notes, and moves the minor version. Windows runs the test suite, and its performance is not
published. macOS is for development only.

The [guide](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/guide.md) says how to use it, and
[performance.md](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/performance.md) where it does not win. A vulnerability is reported
[privately](https://github.com/Evariops/Evariops.IO/blob/main/SECURITY.md).
