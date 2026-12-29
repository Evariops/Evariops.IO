using System.Buffers;
using System.Collections;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Http.Features;
using static Evariops.IO.Rings.Interop.Linux;

namespace Evariops.IO.Rings.Transport;

// What Kestrel and the application find on a connection. The connection is its own collection of features: a handful of
// them, which it implements, and the few that Kestrel adds, in a small array.
internal sealed partial class RingConnection : ConnectionContext, IFeatureCollection, IConnectionIdFeature, IConnectionTransportFeature, IConnectionItemsFeature,
    IMemoryPoolFeature, IConnectionLifetimeFeature, IConnectionEndPointFeature, IConnectionSocketFeature, IRingConnectionFeature
{
    private KeyValuePair<Type, object?>[] _added = []; // null: taken away, though the connection implements it
    private int _addedCount;
    private int _revision;
    private IDictionary<object, object?>? _items;

    private static long s_lastId = DateTime.UtcNow.Ticks;
    private string? _id;

    /// <summary>The kernel forgets the peer's address once the peer is gone, and whoever logs the connection asks later.</summary>
    partial void Taken() => _ = RemoteEndPoint;

    partial void Made()
    {
        Transport = this;
        ConnectionClosed = _closed.Token;
    }

    public override IDuplexPipe Transport { get; set; } = null!; // set as it is made

    public override CancellationToken ConnectionClosed { get; set; }

    [AllowNull]
    public override string ConnectionId
    {
        get => _id ??= Interlocked.Increment(ref s_lastId).ToString("X16", CultureInfo.InvariantCulture);
        set => _id = value;
    }

    public override void Abort(ConnectionAbortedException? abortReason) => CutFor(abortReason);

    public override void Abort() => Abort(new ConnectionAbortedException("The connection was aborted by the application."));

    public override ValueTask DisposeAsync() => EndAsync();

    public override IFeatureCollection Features => this;

    public override IDictionary<object, object?> Items
    {
        get => _items ??= new ConnectionItems();
        set => _items = value;
    }

    private RecordMemory? _records;

    /// <summary>
    /// TLS asks for this, then says that it is there (<see cref="ITlsConnectionFeature"/>); the server asks for it afterwards.
    /// The first gets memory for its records, the other the pool it gave the transport.
    /// </summary>
    public MemoryPool<byte> MemoryPool
    {
        get
        {
            MemoryPool<byte> pool = _listener?.Host.Memory ?? MemoryPool<byte>.Shared;
            return _records is null ? _records = new RecordMemory(this, pool) : _records.ForRecords ? pool : _records;
        }
    }

    /// <summary>What is received and sent are records of TLS.</summary>
    internal bool HasRecords => _records is { ForRecords: true };

    public long BytesSent => _output.Sent;

    // Once it ended, nothing waits that would go on on the ring: no task need be made
    Task IRingConnectionFeature.Ended => Volatile.Read(ref _endedForOthers)?.Task ?? (_ended.Task.IsCompleted ? Task.CompletedTask : EndedForOthers());

    /// <summary>Said by the reader on any thread, and read as the reset comes: one that came first throws.</summary>
    public bool EndsOnReset
    {
        get => Volatile.Read(ref field);
        set => Volatile.Write(ref field, value);
    }

    /// <summary>The end as Kestrel waits for it (<see cref="DisposeAsync"/>): who waits for it goes on where the connection ended.</summary>
    internal Task EndedForServer => _ended.Task;

    // ---- The collection -----------------------------------------------------------------------------------

    bool IFeatureCollection.IsReadOnly => false;

    int IFeatureCollection.Revision => _revision;

    object? IFeatureCollection.this[Type key]
    {
        get
        {
            foreach (KeyValuePair<Type, object?> added in _added.AsSpan(0, _addedCount))
            {
                if (added.Key == key)
                    return added.Value;
            }

            return IsOwn(key) ? this : null;
        }

        set
        {
            _revision++;
            if (key == typeof(ITlsConnectionFeature) && _records is { } records)
                records.ForRecords = true;
            foreach (ref KeyValuePair<Type, object?> added in _added.AsSpan(0, _addedCount))
            {
                if (added.Key != key)
                    continue;
                added = new(key, value);
                return;
            }

            if (_addedCount == _added.Length)
                Array.Resize(ref _added, Math.Max(4, _addedCount * 2));
            _added[_addedCount++] = new(key, value);
        }
    }

    private static bool IsOwn(Type key) =>
        key == typeof(IConnectionIdFeature) || key == typeof(IConnectionTransportFeature) || key == typeof(IConnectionItemsFeature)
        || key == typeof(IMemoryPoolFeature) || key == typeof(IConnectionLifetimeFeature) || key == typeof(IConnectionEndPointFeature)
        || key == typeof(IConnectionSocketFeature) || key == typeof(IRingConnectionFeature);

    TFeature? IFeatureCollection.Get<TFeature>() where TFeature : default => (TFeature?)((IFeatureCollection)this)[typeof(TFeature)];

    void IFeatureCollection.Set<TFeature>(TFeature? instance) where TFeature : default => ((IFeatureCollection)this)[typeof(TFeature)] = instance;

    IEnumerator<KeyValuePair<Type, object>> IEnumerable<KeyValuePair<Type, object>>.GetEnumerator()
    {
        for (int i = 0; i < _addedCount; i++)
        {
            if (_added[i].Value is { } value)
                yield return new(_added[i].Key, value);
        }

        Type[] own =
        [
            typeof(IConnectionIdFeature), typeof(IConnectionTransportFeature), typeof(IConnectionItemsFeature), typeof(IMemoryPoolFeature),
            typeof(IConnectionLifetimeFeature), typeof(IConnectionEndPointFeature), typeof(IConnectionSocketFeature), typeof(IRingConnectionFeature),
        ];
        foreach (Type key in own)
        {
            if (!Array.Exists(_added, a => a.Key == key))
                yield return new(key, this);
        }
    }

    IEnumerator IEnumerable.GetEnumerator() => ((IEnumerable<KeyValuePair<Type, object>>)this).GetEnumerator();

    // ---- Its addresses -------------------------------------------------------------------------------------

    private EndPoint? _local, _remote;
    private bool _localRead, _remoteRead;

    public override EndPoint? LocalEndPoint
    {
        get
        {
            if (!_localRead)
            {
                _local = _listener?.SharedLocalEndPoint ?? ReadEndPoint(remote: false);
                _localRead = true;
            }

            return _local;
        }
        set => (_local, _localRead) = (value, true);
    }

    public override EndPoint? RemoteEndPoint
    {
        get
        {
            if (!_remoteRead)
            {
                _remote = ReadEndPoint(remote: true);
                _remoteRead = true;
            }

            return _remote;
        }
        set => (_remote, _remoteRead) = (value, true);
    }

    // ---- Its socket ----------------------------------------------------------------------------------------

    private Socket? _socket;
    private int _socketClosed;

    /// <summary>
    /// The connection's socket, for its options: over a descriptor of its own, made for whoever asks, closed with the
    /// connection. What is received or sent through it is taken from the transport.
    /// </summary>
    Socket IConnectionSocketFeature.Socket
    {
        get
        {
            if (Volatile.Read(ref _socket) is { } known)
                return known;
            ObjectDisposedException.ThrowIf(!TryHold(), this);
            int descriptor = dup(Descriptor);
            int errno = System.Runtime.InteropServices.Marshal.GetLastPInvokeError();
            DirectionOver();
            if (descriptor < 0)
                throw new IOException(ErrorMessage(errno), StatusFromErrno(errno));
            var socket = new Socket(new SafeSocketHandle(descriptor, ownsHandle: true));
            if (Interlocked.CompareExchange(ref _socket, socket, null) is { } first)
            {
                socket.Dispose();
                return first;
            }

            if (Volatile.Read(ref _socketClosed) != 0) // set before the socket is looked for (full fences on both sides)
                socket.Dispose();
            return socket;
        }
    }

    partial void Closing()
    {
        Interlocked.Exchange(ref _socketClosed, 1);
        Volatile.Read(ref _socket)?.Dispose();
    }
}
