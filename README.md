# Evariops.IO

[![CI](https://github.com/Evariops/Evariops.IO/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Evariops/Evariops.IO/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![.NET 10 | 11](https://img.shields.io/badge/.NET-10%20%7C%2011-512BD4.svg)](https://dotnet.microsoft.com/download)

I/O libraries for .NET.

**Rings** puts files and the network on the kernel's I/O rings: io_uring on Linux, and IoRing on Windows for the files.

| For | Package | What it does |
|:--|:--|:--|
| Files | [Evariops.IO.Rings](src/Evariops.IO.Rings/README.md) | The rings, and files on them: asynchronous disk I/O on io_uring and on IoRing (macOS: compatibility mode only) |
| The network, with ASP.NET Core | [Evariops.IO.Rings.Kestrel](src/Evariops.IO.Rings.Kestrel/README.md) | Kestrel's connections on io_uring, in one line |
| The network, for a server of one's own | [Evariops.IO.Rings.Network](src/Evariops.IO.Rings.Network/README.md) | TCP connections as pipes, the files they send, and UDP datagrams on io_uring, without ASP.NET Core |

The network runs on the same rings as the files: the two packages for it bring Evariops.IO.Rings with them.

Each library has its own README, documentation and releases; the packages of one library are released together.

[CONTRIBUTING.md](CONTRIBUTING.md) covers building, testing, pull requests and releases; [SECURITY.md](SECURITY.md)
says how to report a vulnerability.

## License

[MIT](LICENSE).
