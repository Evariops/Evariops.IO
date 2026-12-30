# Evariops.IO

[![CI](https://github.com/Evariops/Evariops.IO/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Evariops/Evariops.IO/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![.NET 10 | 11](https://img.shields.io/badge/.NET-10%20%7C%2011-512BD4.svg)](https://dotnet.microsoft.com/download)

I/O libraries for .NET.

| Library | Package | What it does |
|:--|:--|:--|
| [Rings](src/Evariops.IO.Rings/README.md) | Evariops.IO.Rings | Asynchronous disk I/O on the kernel's I/O rings: io_uring on Linux, IoRing on Windows (macOS: compatibility mode only) |
| [Rings, for Kestrel](src/Evariops.IO.Rings.Kestrel/README.md) | Evariops.IO.Rings.Kestrel | ASP.NET Core's connections on the same rings: Kestrel on io_uring, in one line |
| [Rings, for a server of one's own](src/Evariops.IO.Rings.Transport/README.md) | Evariops.IO.Rings.Transport | The same connections as pipes, the files they send, and datagrams of UDP, without ASP.NET Core |

Each library has its own README, documentation and releases; the packages of one library are released together.

[CONTRIBUTING.md](CONTRIBUTING.md) covers building, testing, pull requests and releases; [SECURITY.md](SECURITY.md)
says how to report a vulnerability.

## License

[MIT](LICENSE).
