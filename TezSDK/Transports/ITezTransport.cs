namespace Cloudfort.Tez.Transports;

/// <summary>
/// A datagram transport the Tez client can run over. The default
/// <see cref="TezUdpTransport"/> uses System.Net.Sockets UDP;
/// <see cref="TezWebSocketTransport"/> tunnels datagrams through a
/// server-side TezBridge for environments that cannot open raw sockets.
///
/// All members are called from the client's network thread only, except
/// <see cref="Send"/> and <see cref="IDisposable.Dispose"/>, which may be
/// called from any thread and must be thread-safe.
/// </summary>
public interface ITezTransport : IDisposable
{
    /// <summary>Open (or re-open) the transport toward the given server. Blocking.</summary>
    void Open(string host, int port);

    /// <summary>
    /// Receive one datagram into the buffer. Returns the number of bytes
    /// read, or 0 when nothing arrived within the transport's receive
    /// timeout (used to wake the network loop for periodic work). Throws
    /// when the transport is no longer usable; the client then calls
    /// <see cref="Open"/> again, with backoff.
    /// </summary>
    int Receive(byte[] buffer);

    /// <summary>Send one datagram. Blocking; must be thread-safe.</summary>
    void Send(byte[] data, int length);
}

/// <summary>
/// Optional capability: the transport can follow a RoomRedirect without
/// dropping the client's own connection — a bridge re-binds its remote
/// datagram leg while the client-side link stays up. Transports without
/// this capability are rebound by calling <see cref="ITezTransport.Open"/>
/// with the new target.
/// </summary>
public interface ITezRepointableTransport
{
    /// <summary>
    /// Ask the far side to re-point its datagram leg to "host:port".
    /// Returns false when the request could not be issued.
    /// </summary>
    bool Repoint(string addr);
}
