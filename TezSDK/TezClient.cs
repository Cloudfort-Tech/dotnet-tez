using System.Collections.Concurrent;
using System.Globalization;
using System.Net.Sockets;
using System.Net.WebSockets;
using Cloudfort.Tez.Transports;

namespace Cloudfort.Tez;

/// <summary>
/// High-level Tez client over a pluggable <see cref="ITezTransport"/>
/// (UDP by default, WebSocket tunnel through a TezBridge on request —
/// see <see cref="TezConfig.Protocol"/>). Runs the IO loop on a
/// background thread and delivers events either to <see cref="OnEvent"/>
/// or, while no callback is set, through a queue that the caller drains
/// with <see cref="PollEvents"/> (e.g. once per frame in a game loop).
/// All members may be called from any thread.
/// </summary>
public sealed class TezClient : IDisposable
{
    /// <summary>Receive buffer size: one datagram, capped by the bridge contract.</summary>
    const int MaxDatagram = TezWebSocketTransport.MaxDatagram;

    /// <summary>Events kept for a caller that neither polls nor sets <see cref="OnEvent"/>.</summary>
    const int MaxQueuedEvents = 8192;

    readonly Driver _driver;         // guarded by _driverLock
    readonly object _driverLock = new();
    readonly TezConfig _cfg;
    readonly string _addr;
    readonly ITezTransport _transport;
    readonly ConcurrentQueue<ClientEvent> _eventQueue = new();
    readonly object _sendLock = new();

    string _host = "";
    int _port;
    Thread? _ioThread;
    volatile bool _running;
    readonly ManualResetEventSlim _stop = new();
    volatile Action<ClientEvent>? _onEvent;
    IReadOnlyDictionary<PeerId, PlayerState> _worldCopy = new Dictionary<PeerId, PlayerState>();
    ulong _worldCopyVersion;

    // ── Public state ────────────────────────────────────────────────────

    /// <summary>Current connection phase.</summary>
    public ClientPhase Phase { get { lock (_driverLock) return _driver.Phase; } }

    /// <summary>Own peer id (null while not connected).</summary>
    public PeerId? PeerId { get { lock (_driverLock) return _driver.PeerId; } }

    /// <summary>Whether the handshake is done and no room join is pending.</summary>
    public bool IsConnected => Phase == ClientPhase.Connected;

    /// <summary>
    /// Mirror of all players as of now. The returned dictionary is a copy
    /// that no longer changes, so it is safe to enumerate on any thread;
    /// read the property again for newer state.
    /// </summary>
    public IReadOnlyDictionary<PeerId, PlayerState> World
    {
        get
        {
            lock (_driverLock)
            {
                if (_worldCopyVersion != _driver.WorldVersion)
                {
                    _worldCopy = new Dictionary<PeerId, PlayerState>(_driver.World);
                    _worldCopyVersion = _driver.WorldVersion;
                }
                return _worldCopy;
            }
        }
    }

    /// <summary>Monotonic counter bumped on every world change.</summary>
    public ulong WorldVersion { get { lock (_driverLock) return _driver.WorldVersion; } }

    /// <summary>
    /// Optional callback for events. If set, events are delivered here from
    /// the IO thread and are not queued; events that arrived before it was
    /// set are handed over first. Otherwise, drain with
    /// <see cref="PollEvents"/>.
    /// </summary>
    public Action<ClientEvent>? OnEvent
    {
        get => _onEvent;
        set => _onEvent = value;
    }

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
    /// handshake completes. Non-blocking: name lookup and the tunnel dial
    /// happen on the IO thread, and a failure there is reported as
    /// <see cref="ClientEvent.Disconnected"/> (TransportError) and retried.
    /// The transport is picked from <paramref name="cfg"/>
    /// (<see cref="TezConfig.Protocol"/>).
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

        _running = true;
        lock (_driverLock) _driver.Connect();

        _ioThread = new Thread(IoLoop) { Name = "tez-client-io", IsBackground = true };
        _ioThread.Start();
    }

    /// <summary>Split "host:port" or "[ipv6]:port".</summary>
    static bool TryParseAddr(string addr, out string host, out int port)
    {
        host = "";
        port = 0;
        int colon = addr.LastIndexOf(':');
        if (colon <= 0) return false;
        var name = addr[..colon];
        if (name.StartsWith('[') && name.EndsWith(']')) name = name[1..^1];
        else if (name.Contains(':')) return false; // bare IPv6 is ambiguous

        if (name.Length == 0 ||
            !ushort.TryParse(addr.AsSpan(colon + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var p) ||
            p == 0) return false;
        host = name;
        port = p;
        return true;
    }

    void IoLoop()
    {
        var buffer = new byte[MaxDatagram];
        bool open = TryOpen(); // on failure the driver enters Reconnecting
        bool redirected = false;

        while (_running)
        {
            var poll = Run(d => d.Poll(), send: open);

            // A session lost after a redirect restarts from the configured
            // address: the node it was moved to may be gone for good.
            if (open && redirected && Phase == ClientPhase.Reconnecting) open = false;

            if (!open)
            {
                // The driver's backoff paces the attempts.
                if (poll.Events.Any(e => e is ClientEvent.Reconnecting) && TryOpen())
                {
                    open = true;
                    redirected = false;
                    Run(d => d.TransportReady());
                }
                else _stop.Wait(50);
                continue;
            }

            // Transport wakes the loop with 0 on timeout.
            try
            {
                int n;
                while (_running && Phase != ClientPhase.Redirecting && (n = _transport.Receive(buffer)) > 0)
                {
                    var datagram = buffer[..n];
                    Run(d => d.Receive(datagram));
                }
            }
            catch (Exception ex)
            {
                if (!_running) break;
                OnLog?.Invoke($"[TezSDK] Transport error: {ex.Message}");
                Run(d => d.TransportLost());
                open = false;
                continue;
            }

            switch (Phase)
            {
                case ClientPhase.Redirecting:
                    if (TryRedirect())
                    {
                        redirected = true;
                        Run(d => d.TransportReady());
                    }
                    else
                    {
                        Run(d => d.TransportLost());
                        open = false;
                    }
                    break;

                case ClientPhase.Disconnected:
                    return; // gave up (redirect loop)
            }
        }
    }

    bool TryOpen()
    {
        try
        {
            _transport.Open(_host, _port);
            return true;
        }
        catch (Exception ex)
        {
            if (!_running) return false;
            OnLog?.Invoke($"[TezSDK] Open failed: {ex.Message}");
            Run(d => d.TransportLost());
            return false;
        }
    }

    /// <summary>Move the transport to the node the server redirected us to.</summary>
    bool TryRedirect()
    {
        string? addr;
        lock (_driverLock) addr = _driver.RedirectAddr;
        try
        {
            // Tunnel transports (WebSocket) keep their own connection up and
            // ask the far side to re-bind its engine leg.
            if (addr != null && _transport is ITezRepointableTransport tunnel)
            {
                if (tunnel.Repoint(addr)) return true;
            }
            else if (addr != null && TryParseAddr(addr, out var host, out var port))
            {
                _transport.Open(host, port); // UDP: replaces the socket
                return true;
            }
            OnLog?.Invoke($"[TezSDK] Redirect to '{addr}' was refused");
        }
        catch (Exception ex)
        {
            if (_running) OnLog?.Invoke($"[TezSDK] Redirect to '{addr}' failed: {ex.Message}");
        }
        return false;
    }

    /// <summary>Step the driver, then send and dispatch outside its lock.</summary>
    Step Run(Func<Driver, Step> action, bool send = true)
    {
        Step step;
        lock (_driverLock) step = action(_driver);
        if (send) SendDatagrams(step.Send);
        DispatchEvents(step.Events);
        return step;
    }

    // ── Commands ────────────────────────────────────────────────────────

    /// <summary>
    /// Join (or switch to) a named room. Answered by
    /// <see cref="ClientEvent.RoomJoined"/> or <see cref="ClientEvent.JoinFailed"/>.
    /// </summary>
    public void JoinRoom(string name) => Command(d => d.JoinRoom(name));

    /// <summary>Leave the current room.</summary>
    public void LeaveRoom() => Command(d => d.LeaveRoom());

    /// <summary>Send unreliable movement input (velocity + facing angle).</summary>
    public void SendInput(float vx, float vy, float facing) =>
        Command(d => d.SendInput(new Vec2(vx, vy), facing));

    /// <summary>Send a reliable action; target 0 broadcasts to the room.</summary>
    public void SendAction(ushort kind, PeerId target = default) =>
        Command(d => d.SendAction(kind, target));

    /// <summary>
    /// Send a reliable chat message to the room (at most
    /// <see cref="Protocol.MaxChatBytes"/> UTF-8 bytes).
    /// </summary>
    /// <exception cref="ArgumentException">The text is too long.</exception>
    public void SendChat(string text) => Command(d => d.SendChat(text));

    /// <summary>
    /// Send a reliable host-defined event (at most
    /// <see cref="Protocol.MaxCustomBytes"/> bytes).
    /// </summary>
    /// <remarks>The Unreal plugin's receive buffer holds 256 bytes; stay below that in rooms it shares.</remarks>
    /// <exception cref="ArgumentException">The payload is too long.</exception>
    public void SendCustom(ushort kind, byte[] data) => Command(d => d.SendCustom(kind, data));

    void Command(Func<Driver, byte[]?> encode)
    {
        byte[]? data;
        lock (_driverLock) data = encode(_driver);
        if (data != null) SendDatagram(data);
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
        var callback = _onEvent;
        if (callback != null)
        {
            // Hand over what arrived before the callback was set.
            while (_eventQueue.TryDequeue(out var queued)) Invoke(callback, queued);
            foreach (var ev in events) Invoke(callback, ev);
            return;
        }
        foreach (var ev in events)
        {
            _eventQueue.Enqueue(ev);
            if (_eventQueue.Count > MaxQueuedEvents) _eventQueue.TryDequeue(out _);
        }
    }

    void Invoke(Action<ClientEvent> callback, ClientEvent ev)
    {
        try { callback(ev); }
        catch (Exception ex) { OnLog?.Invoke($"[TezSDK] OnEvent handler threw: {ex}"); }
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
        if (!_running) return;
        _running = false;
        _stop.Set();
        _transport.Dispose();
        // An OnEvent handler may dispose the client from the IO thread itself.
        if (_ioThread != Thread.CurrentThread) _ioThread?.Join(TimeSpan.FromSeconds(2));
        Run(d => d.Disconnect(), send: false);
    }
}
