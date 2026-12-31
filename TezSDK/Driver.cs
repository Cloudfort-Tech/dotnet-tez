using System.Diagnostics;

namespace Cloudfort.Tez;

/// <summary>Datagram wire protocol the client transport runs over.</summary>
public enum TezProtocol
{
    /// <summary>Direct UDP to the engine (default).</summary>
    Udp,

    /// <summary>WebSocket tunnel through a server-side TezBridge endpoint.</summary>
    WebSocket,
}

/// <summary>
/// Configuration for the Tez client state machine.
/// </summary>
public class TezConfig
{
    /// <summary>Auth token (48-byte HMAC for production; empty for dev servers).</summary>
    public byte[] Token { get; set; } = [];

    /// <summary>
    /// Wire protocol used by <see cref="TezClient.Connect"/> when no explicit
    /// transport was injected. Defaults to <see cref="TezProtocol.Udp"/>.
    /// </summary>
    public TezProtocol Protocol { get; set; } = TezProtocol.Udp;

    /// <summary>TezBridge tunnel URL used when <see cref="Protocol"/> is WebSocket.</summary>
    public string WsUrl { get; set; } = "wss://tez.cloudfort.ir/tez";

    /// <summary>Room to join after handshake.</summary>
    public string? Room { get; set; }

    /// <summary>Interval between Hello retries.</summary>
    public TimeSpan HelloRetry { get; set; } = TimeSpan.FromMilliseconds(400);

    /// <summary>No traffic from server for this long = connection lost.</summary>
    public TimeSpan IdleTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Heartbeat interval while connected.</summary>
    public TimeSpan Heartbeat { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>Backoff cap between reconnect attempts.</summary>
    public TimeSpan ReconnectMax { get; set; } = TimeSpan.FromSeconds(8);

    /// <summary>Max consecutive redirect hops before giving up.</summary>
    public uint MaxRedirects { get; set; } = 4;
}

/// <summary>Output of one driver step: datagrams to send plus emitted events.</summary>
public class Step
{
    public List<byte[]> Send { get; } = [];
    public List<ClientEvent> Events { get; } = [];
}

/// <summary>
/// Pure Tez client state machine: no IO, no threading. A transport feeds
/// received datagrams into <see cref="Receive"/> and sends everything in
/// <see cref="Step.Send"/>. Call <see cref="Poll"/> regularly (every few
/// milliseconds) to drive timers.
/// </summary>
public class Driver
{
    readonly TezConfig _cfg;
    ClientPhase _phase;
    long _epochTicks;
    PeerId _peerId;
    byte _tickRate;
    AckTracker _tracker;
    readonly Dictionary<PeerId, PlayerState> _world = new();
    ulong _worldVersion;
    string? _wantRoom;
    long _lastRecvTicks;
    long _nextHelloTicks;
    long _nextPingTicks;
    uint _attempt;
    uint _redirects;
    string? _redirectAddr;

    public Driver(TezConfig cfg)
    {
        _cfg = cfg;
        _wantRoom = cfg.Room;
        _phase = ClientPhase.Disconnected;
    }

    public ClientPhase Phase => _phase;
    public PeerId? PeerId => _phase != ClientPhase.Disconnected && _peerId != 0 ? _peerId : null;
    public byte TickRate => _tickRate;
    public IReadOnlyDictionary<PeerId, PlayerState> World => _world;
    public ulong WorldVersion => _worldVersion;
    public string? RedirectAddr => _redirectAddr;

    /// <summary>Start (or restart) the handshake.</summary>
    public Step Connect()
    {
        ResetSession();
        _epochTicks = Stopwatch.GetTimestamp();
        _lastRecvTicks = _epochTicks;
        _phase = ClientPhase.Handshaking;
        _nextHelloTicks = _epochTicks;
        _nextPingTicks = 0;
        _attempt = 0;
        _redirects = 0;
        _redirectAddr = null;
        return new Step();
    }

    /// <summary>Stop cleanly.</summary>
    public Step Disconnect()
    {
        var step = new Step();
        if (_phase != ClientPhase.Disconnected)
        {
            step.Events.Add(new ClientEvent.Disconnected(DisconnectReason.Stopped));
        }
        _phase = ClientPhase.Disconnected;
        ResetSession();
        _nextHelloTicks = 0;
        _nextPingTicks = 0;
        _redirectAddr = null;
        return step;
    }

    /// <summary>Transport rebound its socket (after redirect); resume handshake.</summary>
    public Step TransportReady()
    {
        ResetSession();
        _lastRecvTicks = Stopwatch.GetTimestamp();
        _redirectAddr = null;
        _phase = ClientPhase.Handshaking;
        _nextHelloTicks = _lastRecvTicks;
        return new Step();
    }

    /// <summary>Drive timers. Call frequently (every few milliseconds).</summary>
    public Step Poll()
    {
        var step = new Step();
        var now = Stopwatch.GetTimestamp();

        switch (_phase)
        {
            case ClientPhase.Disconnected or ClientPhase.Redirecting:
                return step;

            case ClientPhase.Handshaking or ClientPhase.Joining:
                if (IdleExpired(now))
                {
                    StartReconnect(now, step, DisconnectReason.Timeout);
                    return step;
                }
                if (now >= _nextHelloTicks && _phase == ClientPhase.Handshaking)
                {
                    step.Send.Add(EncodeMsg(new Protocol.Message.Hello(_cfg.Token), 0));
                    _nextHelloTicks = _nextHelloTicks + _cfg.HelloRetry.ToStopwatchTicks();
                }
                break;

            case ClientPhase.Connected:
                if (IdleExpired(now))
                {
                    StartReconnect(now, step, DisconnectReason.Timeout);
                    return step;
                }
                if (_nextPingTicks != 0 && now >= _nextPingTicks)
                {
                    var token = (ulong)(now - _epochTicks).ToMicroseconds();
                    step.Send.Add(EncodeMsg(new Protocol.Message.PingMsg(token), 0));
                    _nextPingTicks = _nextPingTicks + _cfg.Heartbeat.ToStopwatchTicks();
                }
                break;

            case ClientPhase.Reconnecting:
                if (now >= _nextHelloTicks)
                {
                    step.Send.Add(EncodeMsg(new Protocol.Message.Hello(_cfg.Token), 0));
                    _attempt++;
                    step.Events.Add(new ClientEvent.Reconnecting(_attempt));
                    _nextHelloTicks = _nextHelloTicks + Backoff(_cfg.HelloRetry, _attempt, _cfg.ReconnectMax).ToStopwatchTicks();
                }
                break;
        }
        return step;
    }

    /// <summary>Feed one received datagram. Returns packets to send (acks) plus events.</summary>
    public Step Receive(byte[] buf)
    {
        var step = new Step();
        if (_phase == ClientPhase.Disconnected) return step;

        Protocol.Decoded d;
        try { d = Protocol.Decode(buf); }
        catch { return step; }

        // Welcome resets the reliable sequence space
        if (d.Msg is Protocol.Message.Welcome)
        {
            _tracker = default;
        }

        if (d.Seq != 0)
        {
            _tracker.Observe(d.Seq);
            if (_tracker.Ack() is var (seq, bitmask))
            {
                step.Send.Add(EncodeMsg(new Protocol.Message.AckMsg(seq, bitmask), 0));
            }
        }

        _lastRecvTicks = Stopwatch.GetTimestamp();

        switch (d.Msg)
        {
            case Protocol.Message.Welcome { PeerId: var pid, TickRate: var tr }:
                _peerId = pid;
                _tickRate = tr;
                if (_world.Count > 0)
                {
                    _world.Clear();
                    _worldVersion++;
                }
                step.Events.Add(new ClientEvent.Connected(pid, tr));
                _redirects = 0;
                if (_wantRoom != null)
                {
                    step.Send.Add(EncodeMsg(new Protocol.Message.JoinRoom(_wantRoom), 0));
                    _phase = ClientPhase.Joining;
                }
                else
                {
                    _phase = ClientPhase.Connected;
                    _nextPingTicks = Stopwatch.GetTimestamp() + _cfg.Heartbeat.ToStopwatchTicks();
                }
                break;

            case Protocol.Message.RoomJoined { Room: var room }:
                if (_phase is ClientPhase.Joining or ClientPhase.Connected)
                {
                    _phase = ClientPhase.Connected;
                    if (_nextPingTicks == 0)
                        _nextPingTicks = Stopwatch.GetTimestamp() + _cfg.Heartbeat.ToStopwatchTicks();
                    step.Events.Add(new ClientEvent.RoomJoined(room));
                }
                break;

            case Protocol.Message.RoomRedirect { Addr: var addr }:
                _redirects++;
                if (_redirects > _cfg.MaxRedirects)
                {
                    _phase = ClientPhase.Disconnected;
                    ResetSession();
                    step.Events.Add(new ClientEvent.Disconnected(DisconnectReason.RedirectLoop));
                }
                else
                {
                    _redirectAddr = addr;
                    _phase = ClientPhase.Redirecting;
                    step.Events.Add(new ClientEvent.Redirected(addr));
                }
                break;

            case Protocol.Message.StateDelta { Snapshot: var snap }:
                foreach (var delta in snap.Deltas)
                {
                    if (!_world.TryGetValue(delta.Peer, out var state))
                    {
                        state = PlayerState.Spawn(delta.Peer);
                        _world[delta.Peer] = state;
                    }
                    ApplyDelta(ref state, delta);
                    _world[delta.Peer] = state;
                }
                _worldVersion++;
                break;

            case Protocol.Message.EventMsg { Event: var ev }:
                if (ev is GameEvent.Left { Peer: var lp })
                {
                    if (_world.Remove(lp))
                        _worldVersion++;
                }
                step.Events.Add(new ClientEvent.Game(ev));
                break;

            case Protocol.Message.PongMsg { Token: var token }:
                var nowUs = (ulong)(Stopwatch.GetTimestamp() - _epochTicks).ToMicroseconds();
                step.Events.Add(new ClientEvent.RttMicros(nowUs - token));
                break;
        }

        return step;
    }

    // ── User actions ────────────────────────────────────────────────────

    /// <summary>Unreliable movement input; only sent while fully connected.</summary>
    public byte[]? SendInput(Vec2 vel, float facing) =>
        _phase == ClientPhase.Connected ? EncodeMsg(new Protocol.Message.Input(vel, facing), 0) : null;

    /// <summary>Reliable gameplay action.</summary>
    public byte[]? SendAction(ushort kind, PeerId target = default) =>
        _phase == ClientPhase.Connected ? EncodeMsg(new Protocol.Message.ActionMsg(kind, target), 0) : null;

    /// <summary>Reliable chat message.</summary>
    public byte[]? SendChat(string text) =>
        _phase == ClientPhase.Connected ? EncodeMsg(new Protocol.Message.ChatMsg(text), 0) : null;

    /// <summary>Reliable host-defined event broadcast to the room.</summary>
    public byte[]? SendCustom(ushort kind, byte[] data) =>
        _phase == ClientPhase.Connected ? EncodeMsg(new Protocol.Message.CustomMsg(kind, data), 0) : null;

    /// <summary>Join (or switch to) a room while connected.</summary>
    public byte[]? JoinRoom(string name)
    {
        _wantRoom = name;
        if (_phase == ClientPhase.Connected)
        {
            _phase = ClientPhase.Joining;
            return EncodeMsg(new Protocol.Message.JoinRoom(name), 0);
        }
        return null;
    }

    /// <summary>Leave the current room.</summary>
    public byte[]? LeaveRoom()
    {
        _wantRoom = null;
        return _phase == ClientPhase.Connected ? EncodeMsg(new Protocol.Message.LeaveRoomMsg(), 0) : null;
    }

    // ── Internals ───────────────────────────────────────────────────────

    bool IdleExpired(long now)
    {
        var elapsed = (now - _lastRecvTicks).ToTimeSpan();
        return elapsed >= _cfg.IdleTimeout;
    }

    void StartReconnect(long now, Step step, DisconnectReason reason)
    {
        ResetSession();
        _phase = ClientPhase.Reconnecting;
        _attempt = 1;
        step.Events.Add(new ClientEvent.Disconnected(reason));
        step.Events.Add(new ClientEvent.Reconnecting(1));
        step.Send.Add(EncodeMsg(new Protocol.Message.Hello(_cfg.Token), 0));
        _nextHelloTicks = now + Backoff(_cfg.HelloRetry, 1, _cfg.ReconnectMax).ToStopwatchTicks();
    }

    void ResetSession()
    {
        _peerId = 0;
        _tickRate = 0;
        _tracker = default;
        if (_world.Count > 0)
        {
            _world.Clear();
            _worldVersion++;
        }
        _nextPingTicks = 0;
    }

    static void ApplyDelta(ref PlayerState state, Protocol.PlayerDelta d)
    {
        if (d.Pos is { } p) state.Pos = p;
        if (d.Vel is { } v) state.Vel = v;
        if (d.Facing is { } f) state.Facing = f;
        if (d.Pos3D is { } p3) state.Pos3D = p3;
        if (d.Vel3D is { } v3) state.Vel3D = v3;
        if (d.Rotation is { } r) state.Rotation = r;
        if (d.Scale is { } s) state.Scale = s;
    }

    static byte[] EncodeMsg(Protocol.Message msg, uint seq) => Protocol.Encode(msg, seq);

    static TimeSpan Backoff(TimeSpan baseInterval, uint attempt, TimeSpan max)
    {
        var mult = 1u << (int)(attempt - 1).Min(16);
        var result = baseInterval * mult;
        return result > max ? max : result;
    }
}

/// <summary>Extension helpers for stopwatch tick conversions.</summary>
internal static class TickExtensions
{
    /// <summary>Convert a TimeSpan to Stopwatch ticks.</summary>
    public static long ToStopwatchTicks(this TimeSpan ts)
    {
        return (long)(ts.TotalSeconds * Stopwatch.Frequency);
    }

    /// <summary>Convert Stopwatch ticks to a TimeSpan.</summary>
    public static TimeSpan ToTimeSpan(this long ticks)
    {
        return TimeSpan.FromSeconds((double)ticks / Stopwatch.Frequency);
    }

    /// <summary>Convert Stopwatch ticks to microseconds.</summary>
    public static long ToMicroseconds(this long ticks)
    {
        return (long)((double)ticks / Stopwatch.Frequency * 1_000_000);
    }

    /// <summary>Clamp a uint to a maximum value.</summary>
    public static uint Min(this uint value, uint max) => value <= max ? value : max;
}
