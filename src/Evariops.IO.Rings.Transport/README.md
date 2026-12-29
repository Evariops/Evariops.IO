# Evariops.IO.Rings.Transport

Connections of TCP on io_uring, for a server of one's own: accepted, received and sent by the rings of
[Evariops.IO.Rings](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings/README.md), and given as pipes. They are those of
[Evariops.IO.Rings.Kestrel](https://github.com/Evariops/Evariops.IO/blob/main/src/Evariops.IO.Rings.Kestrel/README.md), made of the same files, without
Kestrel nor ASP.NET Core.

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
- **io_uring may be refused**, by the default profile of a container for one: `RingTransport.IsAvailable()` says so, and the server falls back on
  sockets of its own.

Requirements: Linux 6.1 or later, .NET 10 or 11. The package depends on the version of Evariops.IO.Rings released with it, and on no other.
