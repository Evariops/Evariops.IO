using System.Buffers;
using System.Collections;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Runtime.Versioning;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Http.Features;

namespace Evariops.IO.Rings.Kestrel;

/// <summary>
/// What Kestrel and the application find on a connection of the rings: there is one of these for each, and Kestrel reads and writes past it, by the connection's own <see cref="RingConnection.Input"/> and
/// <see cref="RingConnection.Output"/>. It is its own collection of features: a handful of them, which it implements, and the few that Kestrel adds, in a small array.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class KestrelConnection : ConnectionContext, IFeatureCollection, IConnectionIdFeature, IConnectionTransportFeature, IConnectionItemsFeature,
    IMemoryPoolFeature, IConnectionLifetimeFeature, IConnectionEndPointFeature, IConnectionSocketFeature, IRingConnectionFeature
{
    private KeyValuePair<Type, object?>[] _added = []; // null: taken away, though the connection implements it
    private int _addedCount;
    private int _revision;
    private IDictionary<object, object?>? _items;

    private static long s_lastId = DateTime.UtcNow.Ticks;
    private string? _id;

    private readonly MemoryPool<byte> _memory;

    /// <summary>Kestrel's loop takes the connection.</summary>
    public KestrelConnection(RingConnection connection, MemoryPool<byte> memory)
    {
        Connection = connection;
        _memory = memory;
        Transport = connection;
        ConnectionClosed = connection.Closed;
        _ = RemoteEndPoint; // the kernel forgets it once the peer is gone, and whoever logs the connection asks later
    }

    /// <summary>What receives and sends.</summary>
    public RingConnection Connection { get; }

    public override IDuplexPipe Transport { get; set; }

    public override CancellationToken ConnectionClosed { get; set; }

    [AllowNull]
    public override string ConnectionId
    {
        get => _id ??= Interlocked.Increment(ref s_lastId).ToString("X16", CultureInfo.InvariantCulture);
        set => _id = value;
    }

    public override void Abort(ConnectionAbortedException? abortReason) => Connection.CutFor(abortReason);

    public override void Abort() => Abort(new ConnectionAbortedException("The connection was aborted by the application."));

    public override ValueTask DisposeAsync() => Connection.DisposeAsync();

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
            return _records is null ? _records = new RecordMemory(Connection, _memory) : _records.ForRecords ? _memory : _records;
        }
    }

    public long BytesReceived => Connection.BytesReceived;

    public long BytesSent => Connection.BytesSent;

    public Task Ended => Connection.Ended;

    public bool EndsOnReset
    {
        get => Connection.EndsOnReset;
        set => Connection.EndsOnReset = value;
    }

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
                records.ForRecords = Connection.HasRecords = true;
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
                _local = Connection.SharedLocalAddress ?? Connection.LocalAddress;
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
                _remote = Connection.RemoteAddress;
                _remoteRead = true;
            }

            return _remote;
        }
        set => (_remote, _remoteRead) = (value, true);
    }

    // ---- Its socket ----------------------------------------------------------------------------------------

    private Socket? _socket;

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
            var socket = new Socket(new SafeSocketHandle(Connection.Duplicate(), ownsHandle: true));
            if (Interlocked.CompareExchange(ref _socket, socket, null) is { } first)
            {
                socket.Dispose();
                return first;
            }

            if (!Connection.TryCloseWith(socket))
                socket.Dispose(); // the connection ended meanwhile
            return socket;
        }
    }
}
