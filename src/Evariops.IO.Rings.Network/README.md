# Evariops.IO.Rings.Network

The network on io_uring, for a server of one's own: TCP connections, the files that they send, and UDP datagrams, accepted, received and sent by the rings of
[Evariops.IO.Rings](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings/README.md), the connections given as pipes.
[Evariops.IO.Rings.Kestrel](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Kestrel/README.md) gives the same ones to Kestrel; here
there is neither Kestrel nor ASP.NET Core.

> **Status: preview.** The API can still change before 1.0.

```sh
dotnet add package Evariops.IO.Rings.Network
```

```csharp
var transport = new RingTransport();
await using IRingListener listener = transport.Listen(new IPEndPoint(IPAddress.Loopback, 8080));
while (await listener.AcceptAsync() is { } connection)
    ThreadPool.UnsafeQueueUserWorkItem(static c => _ = Echo(c), connection, preferLocal: false);

static async Task Echo(IRingConnection connection)
{
    await using (connection)
    {
        while (true)
        {
            ReadResult read = await connection.Input.ReadAsync();
            foreach (ReadOnlyMemory<byte> piece in read.Buffer)
                connection.Output.Write(piece.Span);
            connection.Input.AdvanceTo(read.Buffer.End);
            await connection.Output.FlushAsync();
            if (read.IsCompleted)
                return;
        }
    }
}
```

- **The code that reads a connection goes on on its ring**, which serves others too: it never blocks there. For code that may,
  `RingTransportOptions.ResumeOnThreadPool`.
- **A client that resets its connection is read as one that closes it**: no exception is thrown for it.
- **A server that stops accepting is not flooded.** What it did not take waits, as many as `Backlog` on the rings and as many in the kernel, and nothing is received from a connection before
  `AcceptAsync` gives it. How many it serves at once is its own to bound: call `AcceptAsync` again once there is room.
- **`DisposeAsync` always ends.** It sends what was written, for as long as the client goes on taking it. One that takes nothing any more is cut after `RingTransportOptions.CloseTimeout`, 60 s by
  default; `Abort` cuts it at once.
- **A client gets the whole of an answer, whatever it still sends.** The server does not wait for it: the socket stays on the ring until the client has finished, or has had the answer for a second. `EndSending` is for
  a server that wants to read what comes after its answer.
- **A client that vanishes is found.** One that lost its power, or its network, never says so: its connection ends as one that was reset, two minutes after it was heard last (`RingTransportOptions.KeepAlive`, 60 s by
  default, then three questions).
- **A slow client is not a silent one**: while a flush waits, `BytesAcknowledged` grows for the first, and not for the second. A server that looks at it once a second knows
  which of them to cut.
- **io_uring may be refused**, by the default profile of a container for one: `RingTransport.IsAvailable()` says so, and the server falls back on
  sockets of its own.

## Watching it

The meter `Evariops.IO.Rings` (`AddMeter` in OpenTelemetry, or `dotnet-counters`) tells how many connections live on the rings, how those that ended did (closed, reset by the client, cut by the server, or lost), how
often accepting failed, and how many datagrams were received and lost, those that the kernel dropped included. [The guide](https://github.com/Evariops/Evariops.IO/blob/main/docs/rings/guide.md#monitoring) lists
them all. Nothing is counted at each read or write, and nothing is summed unless someone collects them.

`RingTransportOptions.Failed` is told of what goes wrong and is no client's doing, code that holds a ring for a second included.

## Nothing is copied

The library copies nothing of what it is given, whatever its length:

| | Where the bytes are |
|---|---|
| `Output.GetMemory`, `Output.GetSpan` | In the memory that is sent: make the answer there |
| `WriteLentAsync` | In your memory, from where they are sent |
| `Input.ReadAsync` | Where the kernel wrote them: read them there |
| `ReadIntoAsync` | In your memory, where the kernel writes them |
| `RingDatagramPort.Send` | In your memory, from where they leave |
| `IRingDatagramReceiver.Receive`, `RingDatagramPort.TryKeep` | Where the kernel wrote them: read them there, then or later |

Two things do copy, for that is what they are asked for: `Output.WriteAsync(memory)`, which is over before the bytes have left, and a `ReadIntoAsync` for bytes that have come before it is called. The kernel copies
on its side, between your memory and its packets.

### Sending from your memory

```csharp
connection.Output.Write(head);
await connection.WriteLentAsync(body); // the head and the body leave together. The body is yours again here
await connection.WriteLentAsync([frame1, data1, frame2, data2]); // or several pieces, one behind the other
```

- **It ends once nobody reads that memory any more, and never before**, however the connection ends meanwhile. Until then, leave it alone, as for any write that is awaited.
- **Giving it up cuts the connection**: its client has a part of the answer by then, and would take what comes next for the rest.
- **Cut it as you like**: one call to the kernel takes a thousand pieces.
- **It makes no object**, however many the pieces are.
- **For many short answers in one batch, `Output.GetSpan` costs less**: they leave together, and nobody waits for the kernel to have taken them.

Against an application that copies its answers into `Output`, eight clients, two rings (.NET 11, Linux 7.3, loopback):

| An answer of | Processor time | Answers a second |
|---|--:|--:|
| 1 KiB | +7 % (0.3 µs) | −4 % |
| 4 to 32 KiB | −4 % to level | level to +4 % |
| 64 KiB | −13 % | +10 % |
| 256 KiB | −25 % | +36 % |
| 1 MiB | −37 % | +63 % |
| 256 KiB, in frames of 16 KiB, each behind its head of 9 bytes | −30 % | +43 % |

Pieces of a kilobyte or less are the exception, since the kernel looks at each: 64 KiB in such frames took 15 % more.

### Receiving where you want it

A body whose length is known goes straight to your memory with `ReadIntoAsync`: the kernel writes there what comes from then on. What had come already, with the head most often, is copied.

```csharp
int count = await connection.ReadIntoAsync(body); // all of it, or less if the client ended its side before
ReadResult next = await connection.Input.ReadAsync(); // and what follows is read as before
```

- **It ends once nobody writes there any more, and never before**, however the connection ends meanwhile.
- **Giving it up loses nothing**: what had come is read again, by the next read. That costs a copy.
- **A slow client is not a silent one**: while it waits, `BytesReceived` grows for the first, and not for the second.
- **It is a read**: let go of what the last one gave (`AdvanceTo`) before, and read nothing else until it ends.
- **It makes no object**, once a connection has made its first, for a reader that follows its client.

Against an application that copies its bodies out of `Input`, which come once they are asked for: level up to 16 KB, 5 % less processor time at 64 KiB, 12 to 20 % at 256 KiB, 22 % at 1 MB, and 11 to 15 % for 16 KB that come in
eight pieces (.NET 11, Linux 7.3, loopback).

## Sending files

A server often answers with a file. `RingFileSource` streams one to a client, by pieces of 1 MiB at the most: a large one is never whole in the server's memory.
A piece leaves from the system's cache without a copy when it can: that takes the connection's socket, which is why this is here. To read and write files for anything else, see `RingFile` in
[Evariops.IO.Rings](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings/README.md).

```csharp
static async Task Send(IRingConnection connection, string path)
{
    using RingFileSource? file = RingFileSource.TryOpen(path);
    long length = file?.Length ?? 0;
    for (long at = 0; at < length;)
    {
        at += await file!.WriteAsync(connection, at, length - at); // a piece of it, after what was written before
        if ((await connection.Output.FlushAsync()).IsCompleted)
            return; // the client is gone
    }
}
```

io_uring is there for what must be waited for, a disk or a client. The rest is done at once, by plain system calls that do not wait:

| | What happens |
|---|---|
| The piece is cached, 48 KiB or more of it | `sendfile`: it goes from the cache to the socket, and the server neither reads nor copies it |
| The piece is cached, and smaller | It is read into the server's memory at once, then sent |
| The piece is not cached | **io_uring** reads it from the disk, then it is sent |
| The client is slower than the server | **io_uring** tells when the socket has room again, and the sending goes on |

- **A thread that serves connections never waits for a disk**: it serves the others while a ring reads.
- **A slow client costs little memory**: a piece that leaves by `sendfile` holds none of the server's while it waits.
- **Below 48 KiB, a copy costs less** than the kernel's work to send the pages themselves.
- **`WriteAsync` is for bytes that leave as they are in the file.** A server that encrypts them, or cuts them in frames, reads them (`ReadAsync`) and writes what it made of them.
- **`TryRead` never waits**: it says -1 when a disk would have to be waited for, for a server that has something else to do then.
- **Replace files by renaming another.** One that is written to while it is sent arrives as a mix of both contents, and one that becomes shorter has its client's connection reset.

## Datagrams

```csharp
await using IRingDatagramEndpoint endpoint = new RingTransport().Bind(new IPEndPoint(IPAddress.Any, 8443), new Echo());

sealed class Echo : IRingDatagramReceiver
{
    public void Receive(RingDatagramPort port, Span<byte> datagrams, int size, RingDatagramMark mark, in RingDatagramPath from)
    {
        port.Send(datagrams, size, from);
    }

    public void EndReceive(RingDatagramPort port) { }
}
```

```csharp
// From memory that is given: the port waits for the socket in your place, and disposes the memory once nobody reads it any more
IMemoryOwner<byte> memory = MemoryPool<byte>.Shared.Rent(64 * 1024);
int length = Encrypt(memory.Memory.Span);
port.Send(memory, length, 1200, from, RingDatagramMark.None);
```

- **Each ring has a port of its own at the address**, and the kernel shares the clients among them: what one sends always comes to the same ring.
- **Several datagrams travel as one**, both ways, where the kernel can (`UDP_SEGMENT`, `UDP_GRO`): they lie one behind the other, each of `size` bytes but for the
  last. Where it cannot, they leave one by one.
- **What comes is yours until `Receive` returns, or for as long as you keep it.** When another thread is to read it, `TryKeep` has it stay where the kernel wrote it, and the ring goes on with other memory. Dispose of
  what it gives once it is read, from any thread. Each takes 64 KB until then, however few bytes came, and each port keeps 256 at the most, so 16 MB for each ring that receives: `TryKeep` gives null past that.
- **An answer leaves from the address that the client sent to**, on a machine that has several: `RingDatagramPath` has both.
- **`Send` is for any thread, and copies nothing.** From a span, the datagrams leave before it returns, and the bytes are yours again. It gives how many left: fewer than all if the socket is full, and the rest is
  yours to send again or to forget.
- **Memory that is given (`IMemoryOwner<byte>`) leaves with the batch of the ring**, which costs less there for short datagrams, and waits for room when the socket is full. It is disposed once, when nobody reads it
  any more, whether the datagrams left or not. Do not touch it after that call, nor dispose it.
- **Nothing of one client gets to another.** The library has no memory of its own for what you send: it is yours, and nothing leaves past the length that you say.
- **Each ring that receives has its thread**, from the time that the address is bound: `RingTransportOptions.MaxDatagramPorts` bounds them.
- **A protocol of your own has its times, and its requests.** `TrySetAlarm` has the ring of the port call you back later (keep the alarm: `TrySetAgain` puts it off without allocating), and `Serve` has it run code behind what it has at hand, as it runs that of TCP connections: no other
  thread is woken for either. `CameBefore` says by when what you are given had come, so that one answer of the system, as whether a file has changed, does for all that waited then.
- **What routers say of a datagram comes with it** (ECN), and what is said to them leaves with those that are sent.
- **None is ever cut in pieces on its way**: one that is too large for the path is lost, and it is for the protocol to find out.

Requirements: Linux 6.18 or later (glibc or musl), .NET 10 or 11. The package depends on the version of Evariops.IO.Rings released with it, and on no other.
