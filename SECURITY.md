# Security policy

## Supported versions

The last release gets the fixes. Until 1.0 there is no other branch that does: update to it.

## Reporting a vulnerability

Report it privately: open the repository's **Security** tab and choose **Report a vulnerability**. This creates an advisory that only you and the maintainers can see. Please do not open a public issue, which cannot be taken back.

Include the code that reproduces the problem, the system it ran on (Linux kernel or Windows build), and the engine that ran it (`RingPool.Backend`).

## What counts as a vulnerability

These libraries call the kernel directly and share memory with it: the buffers of an operation stay the kernel's until it completes. Two of them, Evariops.IO.Rings.Transport and Evariops.IO.Rings.Kestrel, face the network. Any of these is a bug, and is treated as one:

- **the data of one client, connection, operation or file delivered to another**, whatever the application did with what the library lent it: memory that is kept too long is to be refused, and never to show what came after;
- a read or a write of memory that the library does not own or was not given: a buffer the kernel still reads or writes after its operation returned, was cancelled, or its file was disposed;
- **a remote client that stops the process, a ring, or a server**: by what it sends, by what it does not read, by leaving, or by coming in numbers. Memory, descriptors or threads that it can make a server take without a bound count too;
- a crashed process, or a ring that stops serving its callers, from a sequence of calls that the documentation allows.

What Kestrel, TLS and HTTP do above the connections is ASP.NET Core's, and is reported [to Microsoft](https://github.com/dotnet/aspnetcore/security/policy). In doubt, report it here.

Two contracts are .NET's own, and are not checked: the memory that a `PipeReader` gave is not to be read after `AdvanceTo`, and a `PipeWriter` is not to be told of more bytes than were written.

Blocking on an operation (`.Result`, `.Wait()`) is not supported, and the analyzer that comes with the package reports it at compile time (`EVA1001`, `EVA1002`): what follows from it is not a vulnerability.
