# Contributing

## Building and testing

You need the .NET 11 SDK (see `global.json`) and the .NET 10 runtime, since the library targets both. The tests run the
rings for real, so they need a system that has them: Linux 6.18 or later, or Windows 11 24H2 or Windows Server 2025.

macOS is not a target. The library runs there in a compatibility mode (worker threads, no I/O ring), which lets you build and
test on a Mac with Apple silicon, from macOS 14.4: `tools/linux/test.sh` runs the suites, and skips what concerns io_uring,
IoRing and Kestrel on the rings. CI does not cover it. Run the script on a Mac when you change `Interop/MacOS.cs` or
`Interop/Posix.cs`.

```sh
dotnet build Evariops.IO.slnx -c Release
tools/linux/test.sh                           # Linux: net10.0 and net11.0, io_uring and worker threads
RUNTIME_ASYNC=1 tools/linux/test.sh net11.0   # Linux: net11.0 compiled with runtime async
```

On Windows, `tools\test.ps1` runs Rings' suite on the I/O ring, for net10.0 and net11.0, and checks that Network says that it is not
available there, and that Kestrel keeps its own sockets.

Prefer these scripts to a bare `dotnet test`: they count the tests first, then fail unless each run accounted for every
one of them. `dotnet test` prints "Passed!" even when the test host died and took a class with it. On Linux the suite
runs twice, on io_uring and on the worker-thread engine that takes over where io_uring is not available
(`EVARIOPS_IO_RINGS_DISABLEIOURING=1` selects it by hand; Kestrel keeps its own sockets then, and most of its tests are
skipped).

[docs/rings/benchmarks.md](docs/rings/benchmarks.md) says how to measure a change, and [docs/rings/design.md](docs/rings/design.md#how-the-code-is-checked)
how the code is checked.

## Pull requests

The repository's hooks run with [prek](https://github.com/j178/prek): betterleaks for secrets and zizmor for the
workflows. Run `prek install` once to have them run before each commit; CI runs them too.

The diagnostics of Rings' analyzer are listed in `src/Evariops.IO.Rings.Analyzers/AnalyzerReleases.Unshipped.md`: a change to them fails the build
until the file says it. From the first release on, so does a change to the public API of a library, until its `PublicAPI.Unshipped.txt` says it.

Give the pull request a [Conventional Commits](https://www.conventionalcommits.org/) title, such as `fix(engine): ...` or
`perf(scan): ...`. The title files the change in the release notes and decides the next version: a feature moves the
minor version, and so does a breaking change until 1.0; anything else moves the patch. The `skip-changelog` label leaves
a pull request out of the notes.

CI builds everything and runs the tests on Linux x64 and arm64 (on io_uring, on the worker-thread engine, and with runtime async), on Alpine, on Linux 6.18
and on the last stable one in a virtual machine (`tools/ci/kernel.sh`), and on Windows (on the I/O ring). It puts Kestrel on the rings under a load whose every byte is checked (`tools/ci/load.sh`), then packs the
libraries and checks the packages. It does not run the benchmarks, whose figures mean nothing on a shared runner.

## Releases

Each library has its own releases, with its own version and tags: `rings/v0.1.0` for the first release of
Evariops.IO.Rings, for instance. A library's first release is 0.1.0.

A library's packages share its releases: every package of a library is published with the version of its release, so
that each depends on the others at the version it was released with.

Each merged pull request updates the draft of the next release. Publishing it creates its tag and runs every check again
on it. Once they all pass, and the release is approved, the packages go to nuget.org, through Trusted Publishing: the
repository stores no key. The notes of the first release are not made of pull requests: they are in `.github/first-release.md`.

What a release published is a contract. Once it is on nuget.org, run `tools/after-release.sh 0.1.0`, with its version, and open a pull request
with the result: the public API (whose files the first release makes) and the analyzer's rules go to the shipped files, and from then on a change that breaks the published packages fails `dotnet pack`
until it is declared (`-p:ApiCompatGenerateSuppressionFile=true`).

## Repository layout

| Path | Contents |
|:--|:--|
| `src/Evariops.IO.Rings` | the rings, which the other packages run on, and files on them (`Files/`), with its README |
| `src/Evariops.IO.Rings.Analyzers` | the analyzer that reports blocking on an operation, shipped in the library's package |
| `src/Evariops.IO.Rings.Network` | the network: TCP connections, the files they send, and UDP datagrams on the rings for a server without ASP.NET Core, with its README: a package of its own, released with Rings. Kestrel's library is made of it |
| `src/Evariops.IO.Rings.Kestrel` | Kestrel's connections on the rings, with its README: a package of its own, released with Rings |
| `tests/Evariops.IO.Rings.Tests` | the library's tests (both engines on Linux, the I/O ring on Windows) and the analyzer's |
| `tests/Evariops.IO.Rings.Network.Tests` | the tests of the connections, files and datagrams without Kestrel |
| `tests/Evariops.IO.Rings.Kestrel.Tests` | the tests of Kestrel on the rings, and of its return to its own sockets |
| `bench/Evariops.IO.Rings.Bench` | the benchmark: the library against tuned .NET, by scenario, with its CPU |
| `bench/Evariops.IO.Rings.Kestrel.Bench` | a server and a script that compares it on the rings and on Kestrel's sockets |
| `docs/rings` | the guide, how Rings works, its performance, its benchmarks, and the specification of ring code |
| `tests/Package` | an application that installs the packages, which CI runs |
| `tools/` | the test runners, `linux/test.sh` (both engines) and `test.ps1` (Windows), what CI runs (`ci/`), and what follows a release (`after-release.sh`) |
