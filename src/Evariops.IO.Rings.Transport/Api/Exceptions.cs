namespace Evariops.IO.Rings.Transport;

// Those that ASP.NET Core has for its transports, by the same names: the code of the connections is the same here and there.

/// <summary>The connection was cut from this side.</summary>
internal sealed class ConnectionAbortedException(string message) : OperationCanceledException(message);

/// <summary>The peer reset the connection.</summary>
internal sealed class ConnectionResetException(string message, Exception inner) : IOException(message, inner);
