using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Net.WebSockets;
using Cloudfort.Tez.Transports;

namespace Cloudfort.Tez;

/// <summary>
/// High-level Tez client over a pluggable <see cref="ITezTransport"/>
/// (UDP by default, WebSocket tunnel through a TezBridge on request —
/// see <see cref="TezConfig.Protocol"/>). Runs the IO loop on a
/// background thread and delivers events through a concurrent queue that
/// the caller drains (e.g. once per frame in a game loop, or via the
/// <see cref="OnEvent"/> callback on a timer).
/// </summary>
public sealed class TezClient : IDisposable
{
    /// <summary>Receive buffer size: one datagram, capped by the bridge contract.</summary>
    const int MaxDatagram = TezWebSocketTransport.MaxDatagram;

    readonly Driver _driver;
    readonly TezConfig _cfg;
    readonly string _addr;
    readonly ITezTransport _transport;
    readonly ConcurrentQueue<ClientEvent> _eventQueue = new();
    readonly object _sendLock = new();

    string _host = "";
    int _port;
    Thread? _ioThread;
    volatile bool _running;

    // ── Public state ────────────────────────────────────────────────────

    /// <summary>Current connection phase.</summary>
    public ClientPhase Phase => _driver.Phase;

    /// <summary>Own peer id (null while not connected).</summary>
    public PeerId? PeerId => _driver.PeerId;

    /// <summary>Whether the client is fully connected and in a room.</summary>
    public bool IsConnected => _driver.Phase == ClientPhase.Connected;

    /// <summary>Current snapshot mirror of all players.</summary>
    public IReadOnlyDictionary<PeerId, PlayerState> World => _driver.World;

    /// <summary>Monotonic counter bumped on every world change.</summary>
    public ulong WorldVersion => _driver.WorldVersion;

    /// <summary>
    /// Optional callback for events. If set, events are delivered here
    /// immediately from the IO thread. Otherwise, drain with
    /// <see cref="PollEvents"/>.
    /// </summary>
    public Action<ClientEvent>? OnEvent { get; set; }

    /// <summary>
    /// Optional callback for log messages. Useful for debugging.
    /// </summary>
    public Action<string>? OnLog { get; set; }

    private TezClient(string addr, TezConfig cfg, ITezTransport transport)
    {
        _addr = addr;
        _cfg = cfg;
        _transport = transport;
        _driver = new Driver(cfg);
    }

    /// <summary>
    /// Create a client and start connecting to <paramref name="addr"/>
    /// ("host:port"). Optionally joins <paramref name="room"/> once the
    /// handshake completes. Non-blocking. The transport is picked from
    /// <paramref name="cfg"/> (<see cref="TezConfig.Protocol"/>).
    /// </summary>
    public static TezClient Connect(string addr, TezConfig? cfg = null, string? room = null, byte[]? token = null)
    {
        cfg ??= new TezConfig();
        return Connect(addr, CreateTransport(cfg), cfg, room, token);
    }

    /// <summary>
    /// Connect with an explicitly injected transport (advanced/testing)
    /// instead of the one implied by <see cref="TezConfig.Protocol"/>.
    /// </summary>
    public static TezClient Connect(string addr, ITezTransport transport, TezConfig? cfg = null, string? room = null, byte[]? token = null)
    {
        if (string.IsNullOrEmpty(addr))
            throw new ArgumentException("addr must be non-empty", nameof(addr));
        ArgumentNullException.ThrowIfNull(transport);

        cfg ??= new TezConfig();
        if (room != null) cfg.Room = room;
        if (token != null) cfg.Token = token;

        var client = new TezClient(addr, cfg, transport);
        client.Start();
        return client;
    }

    /// <summary>Build the transport implied by the config's protocol choice.</summary>
    static ITezTransport CreateTransport(TezConfig cfg) => cfg.Protocol switch
    {
        TezProtocol.WebSocket => new TezWebSocketTransport(cfg.WsUrl),
        _ => new TezUdpTransport(),
    };

    void Start()
    {
        if (!TryParseAddr(_addr, out _host, out _port))
            throw new ArgumentException("addr must be in 'host:port' format", nameof(_addr));

        _transport.Open(_host, _port);

        _running = true;
        var step = _driver.Connect();
        DispatchEvents(step.Events);
        SendDatagrams(step.Send);

        _ioThread = new Thread(IoLoop) { Name = "tez-client-io", IsBackground = true };
        _ioThread.Start();
    }

    static bool TryParseAddr(string addr, out string host, out int port)
    {
        var parts = addr.Split(':');
        if (parts.Length == 2 && parts[0].Length > 0 && int.TryParse(parts[1], out port))
        {
            host = parts[0];
            return true;
        }
        host = "";
        port = 0;
        return false;
    }

    void IoLoop()
    {
        var buffer = new byte[MaxDatagram];
        while (_running)
        {
            // Process commands from the driver
            var pollStep = _driver.Poll();
            SendDatagrams(pollStep.Send);
            DispatchEvents(pollStep.Events);

            // Handle redirect
            if (_driver.Phase == ClientPhase.Redirecting)
            {
                var redirectAddr = _driver.RedirectAddr;
                if (redirectAddr != null)
                {
                    try
                    {
                        if (_transport is ITezRepointableTransport repointable)
                        {
                            // Tunnel transports (WebSocket) keep their own
                            // connection up and ask the far side to re-bind
                            // its engine leg — mirrors the socket rebind the
                            // UDP path performs below.
                            repointable.Repoint(redirectAddr);
                        }
                        else if (TryParseAddr(redirectAddr, out string rHost, out int rPort))
                        {
                            // UDP: Open() replaces the socket toward the new node.
                            _transport.Open(rHost, rPort);
                        }
                        var readyStep = _driver.TransportReady();
                        SendDatagrams(readyStep.Send);
                        DispatchEvents(readyStep.Events);
                    }
                    catch
                    {
                        var discStep = _driver.Disconnect();
                        DispatchEvents(discStep.Events);
                        return;
                    }
                }
                else
                {
                    var discStep = _driver.Disconnect();
                    DispatchEvents(discStep.Events);
                    return;
                }
            }

            // Receive datagrams (transport wakes the loop with 0 on timeout)
            try
            {
                while (_running)
                {
                    int n = _transport.Receive(buffer);
                    if (n <= 0) break;
                    var recvStep = _driver.Receive(n == buffer.Length ? buffer : buffer[..n]);
                    SendDatagrams(recvStep.Send);
                    DispatchEvents(recvStep.Events);
                }
            }
            catch (Exception ex) when (ex is SocketException or WebSocketException)
            {
                if (!_running) break;
                // Transport error, try to re-open toward the original target
                try
                {
                    _transport.Open(_host, _port);
                }
                catch
                {
                    return;
                }
            }
            catch (ObjectDisposedException)
            {
                return;
            }
        }
    }

    // ── Commands ────────────────────────────────────────────────────────

    /// <summary>Join (or switch to) a named room.</summary>
    public void JoinRoom(string name)
    {
        var data = _driver.JoinRoom(name);
        if (data != null) SendDatagram(data);
    }

    /// <summary>Leave the current room.</summary>
    public void LeaveRoom()
    {
        var data = _driver.LeaveRoom();
        if (data != null) SendDatagram(data);
    }

    /// <summary>Send unreliable movement input (velocity + facing angle).</summary>
    public void SendInput(float vx, float vy, float facing)
    {
        var data = _driver.SendInput(new Vec2(vx, vy), facing);
        if (data != null) SendDatagram(data);
    }

    /// <summary>Send a reliable action; target 0 broadcasts to the room.</summary>
    public void SendAction(ushort kind, PeerId target = default)
    {
        var data = _driver.SendAction(kind, target);
        if (data != null) SendDatagram(data);
    }

    /// <summary>Send a reliable chat message to the room.</summary>
    public void SendChat(string text)
    {
        var data = _driver.SendChat(text);
        if (data != null) SendDatagram(data);
    }

    /// <summary>Send a reliable host-defined event (max 256 payload bytes).</summary>
    public void SendCustom(ushort kind, byte[] data)
    {
        var capped = data.Length <= 256 ? data : data[..256];
        var pkt = _driver.SendCustom(kind, capped);
        if (pkt != null) SendDatagram(pkt);
    }

    // ── Queries ─────────────────────────────────────────────────────────

    /// <summary>
    /// Drain pending events. Call periodically from your main thread
    /// (e.g. once per frame in a game loop).
    /// </summary>
    public List<ClientEvent> PollEvents()
    {
        var events = new List<ClientEvent>();
        while (_eventQueue.TryDequeue(out var ev))
        {
            events.Add(ev);
        }
        return events;
    }

    // ── Internals ───────────────────────────────────────────────────────

    void DispatchEvents(List<ClientEvent> events)
    {
        foreach (var ev in events)
        {
            if (OnEvent != null)
            {
                try { OnEvent(ev); }
                catch { /* swallow callback exceptions */ }
            }
            _eventQueue.Enqueue(ev);
        }
    }

    void SendDatagrams(List<byte[]> datagrams)
    {
        foreach (var d in datagrams)
        {
            SendDatagram(d);
        }
    }

    void SendDatagram(byte[] data)
    {
        lock (_sendLock)
        {
            try
            {
                _transport.Send(data, data.Length);
            }
            catch (Exception ex) when (ex is SocketException or WebSocketException or InvalidOperationException)
            {
                OnLog?.Invoke($"[Cloudfort.Tez] Send error: {ex.Message}");
            }
            catch (ObjectDisposedException)
            {
                // Transport was closed, ignore
            }
        }
    }

    /// <summary>Stop the client and free resources.</summary>
    public void Dispose()
    {
        _running = false;
        var step = _driver.Disconnect();
        DispatchEvents(step.Events);
        _transport.Dispose();
        _ioThread?.Join(TimeSpan.FromSeconds(2));
    }
}
