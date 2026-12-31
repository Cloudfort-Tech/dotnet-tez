using System.Net;
using System.Net.Sockets;

namespace Cloudfort.Tez.Transports;

/// <summary>
/// Plain UDP transport over <see cref="UdpClient"/> — the native path,
/// carrying the exact socket logic the client used inline before the
/// transport abstraction. Re-<see cref="Open"/> replaces the socket, which
/// is how the client follows a RoomRedirect on the UDP path.
/// </summary>
public sealed class TezUdpTransport : ITezTransport
{
    /// <summary>Receive timeout; a 0-byte return wakes the client loop.</summary>
    public TimeSpan ReceiveTimeout { get; set; } = TimeSpan.FromMilliseconds(50);

    UdpClient? _udp;
    bool _disposed;
    readonly object _gate = new();

    /// <summary>Resolve <paramref name="host"/> and connect a fresh UDP socket.</summary>
    public void Open(string host, int port)
    {
        var addresses = Dns.GetHostAddresses(host);
        if (addresses.Length == 0)
            throw new SocketException((int)SocketError.HostNotFound);

        // The engine listens on IPv4 by default, while "localhost" and dual-stack
        // names often resolve to IPv6 first.
        var address = Array.Find(addresses, a => a.AddressFamily == AddressFamily.InterNetwork) ?? addresses[0];

        var udp = new UdpClient(address.AddressFamily);
        udp.Client.ReceiveTimeout = (int)ReceiveTimeout.TotalMilliseconds;
        udp.Client.SendTimeout = 1000;
        try
        {
            udp.Connect(new IPEndPoint(address, port));
        }
        catch
        {
            udp.Dispose();
            throw;
        }

        lock (_gate)
        {
            if (_disposed)
            {
                udp.Dispose();
                throw new ObjectDisposedException(nameof(TezUdpTransport));
            }
            _udp?.Dispose();
            _udp = udp;
        }
    }

    /// <summary>
    /// Blocking receive converted to the 0-on-timeout contract. Other socket
    /// errors propagate so the client can rebind, as before.
    /// </summary>
    public int Receive(byte[] buffer)
    {
        UdpClient? udp;
        lock (_gate) udp = _udp;
        if (udp is null) return 0;

        try
        {
            IPEndPoint? remote = null;
            var data = udp.Receive(ref remote);
            var n = Math.Min(data.Length, buffer.Length);
            Buffer.BlockCopy(data, 0, buffer, 0, n);
            return n;
        }
        catch (SocketException e) when (
            e.SocketErrorCode == SocketError.TimedOut ||
            e.SocketErrorCode == SocketError.WouldBlock ||
            // ICMP "port unreachable" for an earlier send: the server is down
            // for now. The socket stays good; the driver's timers handle it.
            e.SocketErrorCode == SocketError.ConnectionReset ||
            e.SocketErrorCode == SocketError.ConnectionRefused)
        {
            return 0;
        }
    }

    /// <summary>Send one datagram on the connected socket. Thread-safe.</summary>
    public void Send(byte[] data, int length)
    {
        lock (_gate)
        {
            _udp?.Send(data, length);
        }
    }

    /// <summary>Close the socket.</summary>
    public void Dispose()
    {
        lock (_gate)
        {
            _disposed = true;
            _udp?.Dispose();
            _udp = null;
        }
    }
}
