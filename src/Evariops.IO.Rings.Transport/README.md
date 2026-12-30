# Evariops.IO.Rings.Transport

Connections of TCP, the files that they send, and datagrams of UDP on io_uring, for a server of one's own: accepted, received and sent by the rings of
[Evariops.IO.Rings](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings/README.md), the connections given as pipes.
[Evariops.IO.Rings.Kestrel](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Kestrel/README.md) gives the same ones to Kestrel; here
there is neither Kestrel nor ASP.NET Core.

> **Status: preview.** The API can still change before 1.0.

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
- **`EndSending` ends one side only**: a server that refuses a body says so, then reads what its client still sends. Closed at once, the
  connection would be reset, and the client could lose the response.
- **A slow client is not a silent one**: while a flush waits, `BytesAcknowledged` grows for the first, and not for the second. A server that looks at it once a second knows
  which of them to cut.
- **io_uring may be refused**, by the default profile of a container for one: `RingTransport.IsAvailable()` says so, and the server falls back on
  sockets of its own.

## Files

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

- **Nobody waits for a disk on a ring.** What the system has in its cache is taken at once, and a ring reads the rest while its thread serves the others.
- **A piece of 48 KiB or more that is cached leaves from there**, by `sendfile`: nobody reads it, and nobody copies it. A client that takes its time holds none of the server's memory.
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
        RingDatagrams answer = port.Rent();
        datagrams.CopyTo(answer.Memory.Span);
        port.Send(answer, datagrams.Length, size, from);
    }

    public void EndReceive(RingDatagramPort port) { }
}
```

- **Each ring has a port of its own at the address**, and the kernel shares the clients among them: what one sends always comes to the same ring.
- **Several datagrams travel as one**, both ways, where the kernel can (`UDP_SEGMENT`, `UDP_GRO`): they lie one behind the other, each of `size` bytes but for the
  last. Where it cannot, they leave one by one.
- **An answer leaves from the address that the client sent to**, on a machine that has several: `RingDatagramPath` has both.
- **`Send` is for any thread.** On the ring it leaves with what else the ring has to say, elsewhere at once.
- **What routers say of a datagram comes with it** (ECN), and what is said to them leaves with those that are sent.
- **None is ever cut in pieces on its way**: one that is too large for the path is lost, and it is for the protocol to find out.

Requirements: Linux 6.1 or later, .NET 10 or 11. The package depends on the version of Evariops.IO.Rings released with it, and on no other.
