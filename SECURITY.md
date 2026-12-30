# Security policy

## Reporting a vulnerability

Report it privately: open the repository's **Security** tab and choose **Report a vulnerability**. This creates an advisory that only you and the maintainers can see. Please do not open a public issue, which cannot be taken back.

Include the code that reproduces the problem, the system it ran on (Linux kernel, Windows build or macOS version), and the engine that ran it (`RingPool.Backend`).

## What counts as a vulnerability

Evariops.IO.Rings calls the kernel directly and shares memory with it: the buffers of an operation stay the kernel's until it completes. Any of these is a bug, and is treated as one:

- a read or a write of memory that the library does not own or was not given: a buffer the kernel still reads or writes after its operation returned, was cancelled, or its file was disposed; a lease's buffer handed to another caller before the lease was disposed;
- the data of one operation or file delivered to another;
- a crashed process, or a ring that stops serving its callers, from a sequence of calls that the documentation allows.

Blocking on an operation (`.Result`, `.Wait()`) is not supported, and the analyzer that comes with the package reports it at compile time (`EVA1001`, `EVA1002`): what follows from it is not a vulnerability.
