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

    /// <summary>Max consecutive redirect hops before giving up. Resets once a room is joined.</summary>
    public uint MaxRedirects { get; set; } = 4;

    /// <summary>How long to wait for a RoomJoined before asking again.</summary>
    public TimeSpan JoinTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Join attempts before <see cref="ClientEvent.JoinFailed"/> (the server silently rejects full rooms).</summary>
    public uint JoinAttempts { get; set; } = 3;

    /// <summary>Shortest resend delay for reliable messages the server has not acked; slow links wait two round trips.</summary>
    public TimeSpan RetransmitInterval { get; set; } = TimeSpan.FromMilliseconds(200);

    /// <summary>Resends per reliable message before it is dropped.</summary>
    public uint MaxRetransmits { get; set; } = 8;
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
/// <remarks>Not thread-safe: callers serialize access (see <see cref="TezClient"/>).</remarks>
public class Driver
{
    /// <summary>Ticks further back than this mean the server's counter restarted.</summary>
    const int MaxLateTicks = 300;

    sealed class PendingReliable(byte[] data, long sentTicks, bool roomRequest)
    {
        public readonly byte[] Data = data;
        /// <summary>JoinRoom/LeaveRoom: only the newest one may still be resent.</summary>
        public readonly bool RoomRequest = roomRequest;
        public long SentTicks = sentTicks;
        public uint Retries;
    }

    /// <summary>Tick that last wrote each field of a player, in mask-bit order.</summary>
    sealed class FieldTicks
    {
        public readonly uint[] Field = new uint[7];
        public uint Last;
    }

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
    uint _reliableSeq;
    readonly SortedDictionary<uint, PendingReliable> _pending = new();
    readonly Dictionary<PeerId, FieldTicks> _ticks = new();
    RoomId? _joinedRoom;
    string? _joinedRoomName;
    long _joinSentTicks; // 0 = no unanswered join
    uint _joinTries;
    long _firstHelloTicks; // 0 = no unanswered Hello
    long _resendRttTicks; // round trip that resends allow for; rises at once, falls slowly

    public Driver(TezConfig cfg)
    {
        if (cfg.Room != null && System.Text.Encoding.UTF8.GetByteCount(cfg.Room) > Protocol.MaxRoomNameBytes)
            throw new ArgumentException($"Room name is longer than {Protocol.MaxRoomNameBytes} UTF-8 bytes.", nameof(cfg));
        if (cfg.Token.Length > Protocol.MaxRoomNameBytes)
            throw new ArgumentException("Token does not fit into one datagram.", nameof(cfg));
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

    /// <summary>
    /// The transport failed: announce the loss and wait for
    /// <see cref="TransportReady"/>. The wanted room is kept and re-joined.
    /// </summary>
    public Step TransportLost()
    {
        var step = new Step();
        if (_phase is ClientPhase.Disconnected or ClientPhase.Reconnecting) return step;
        StartReconnect(Stopwatch.GetTimestamp(), step, DisconnectReason.TransportError);
        step.Send.Clear(); // nothing to send it over
        return step;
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

            case ClientPhase.Handshaking:
                if (IdleExpired(now))
                {
                    StartReconnect(now, step, DisconnectReason.Timeout);
                    return step;
                }
                if (now >= _nextHelloTicks)
                {
                    step.Send.Add(Hello(now));
                    _nextHelloTicks = now + _cfg.HelloRetry.ToStopwatchTicks();
                }
                break;

            case ClientPhase.Joining or ClientPhase.Connected:
                if (IdleExpired(now))
                {
                    StartReconnect(now, step, DisconnectReason.Timeout);
                    return step;
                }
                if (_nextPingTicks != 0 && now >= _nextPingTicks)
                {
                    var token = (ulong)(now - _epochTicks).ToMicroseconds();
                    step.Send.Add(EncodeMsg(new Protocol.Message.PingMsg(token), 0));
                    _nextPingTicks = now + _cfg.Heartbeat.ToStopwatchTicks();
                }
                PollJoin(now, step);
                PollRetransmits(now, step);
                break;

            case ClientPhase.Reconnecting:
                if (now >= _nextHelloTicks)
                {
                    step.Send.Add(Hello(now));
                    _attempt++;
                    step.Events.Add(new ClientEvent.Reconnecting(_attempt));
                    _nextHelloTicks = now + Backoff(_cfg.HelloRetry, _attempt, _cfg.ReconnectMax).ToStopwatchTicks();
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

        // A new session restarts the reliable sequence space; a repeated
        // Welcome for the current one does not.
        bool online = _phase is ClientPhase.Joining or ClientPhase.Connected;
        if (d.Msg is Protocol.Message.Welcome w && !(online && w.PeerId == _peerId))
        {
            _tracker = default;
        }

        bool fresh = true;
        if (d.Seq != 0)
        {
            fresh = _tracker.Observe(d.Seq);
            if (_tracker.Ack(d.Seq) is var (seq, bitmask))
            {
                step.Send.Add(EncodeMsg(new Protocol.Message.AckMsg(seq, bitmask), 0));
            }
        }

        _lastRecvTicks = Stopwatch.GetTimestamp();
        if (!fresh) return step; // retransmission of a packet already delivered

        switch (d.Msg)
        {
            case Protocol.Message.Welcome { PeerId: var pid, TickRate: var tr }:
                if (_phase == ClientPhase.Redirecting) break;
                if (online)
                {
                    // A retried Hello is answered twice; the echo changes nothing.
                    if (pid != _peerId) AdoptNewSession(pid, tr, step);
                    break;
                }

                // Includes any lost Hello, so it can be far too long: capped until the first Pong.
                if (_firstHelloTicks != 0)
                    _resendRttTicks = Math.Min(_lastRecvTicks - _firstHelloTicks, Stopwatch.Frequency);
                ResetSession();
                _attempt = 0;
                _peerId = pid;
                _tickRate = tr;
                _nextPingTicks = _lastRecvTicks + _cfg.Heartbeat.ToStopwatchTicks();
                step.Events.Add(new ClientEvent.Connected(pid, tr));
                if (_wantRoom != null)
                {
                    step.Send.Add(BeginJoin(_wantRoom));
                }
                else
                {
                    _redirects = 0;
                    _phase = ClientPhase.Connected;
                }
                break;

            case Protocol.Message.AckMsg { Seq: var ackSeq, Bitmask: var ackMask }:
                foreach (var pendingSeq in _pending.Keys.Where(s => AckTracker.IsAcked(ackSeq, ackMask, s)).ToArray())
                    _pending.Remove(pendingSeq);
                break;

            case Protocol.Message.RoomJoined { Room: var room }:
                if (_phase is ClientPhase.Joining or ClientPhase.Connected)
                {
                    // A retried JoinRoom is confirmed twice; ignore the echo.
                    if (_joinSentTicks == 0 && _joinedRoom == room) break;
                    _phase = ClientPhase.Connected;
                    _joinedRoom = room;
                    _joinedRoomName = _wantRoom;
                    _joinSentTicks = 0;
                    _redirects = 0; // only a confirmed join ends a redirect chain
                    ClearWorld(); // players of the previous room
                    step.Events.Add(new ClientEvent.RoomJoined(room));
                }
                break;

            case Protocol.Message.RoomRedirect { Addr: var addr }:
                if (_phase == ClientPhase.Redirecting) break; // already moving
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
                        _ticks[delta.Peer] = new FieldTicks();
                    }
                    ApplyDelta(ref state, delta, snap.Tick, _ticks[delta.Peer]);
                    _world[delta.Peer] = state;
                }
                _worldVersion++;
                break;

            case Protocol.Message.EventMsg { Event: var ev }:
                if (ev is GameEvent.Left { Peer: var lp })
                {
                    _ticks.Remove(lp);
                    if (_world.Remove(lp))
                        _worldVersion++;
                }
                step.Events.Add(new ClientEvent.Game(ev));
                break;

            case Protocol.Message.PongMsg { Token: var token }:
                var nowUs = (ulong)(Stopwatch.GetTimestamp() - _epochTicks).ToMicroseconds();
                var rttUs = nowUs - token;
                if (token <= nowUs)
                    _resendRttTicks = Math.Max((long)(rttUs / 1e6 * Stopwatch.Frequency), _resendRttTicks * 7 / 10);
                step.Events.Add(new ClientEvent.RttMicros(rttUs));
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
        _phase == ClientPhase.Connected ? Reliable(new Protocol.Message.ActionMsg(kind, target)) : null;

    /// <summary>Reliable chat message (at most <see cref="Protocol.MaxChatBytes"/> UTF-8 bytes).</summary>
    /// <exception cref="ArgumentException">The text does not fit into one datagram.</exception>
    public byte[]? SendChat(string text)
    {
        int size = System.Text.Encoding.UTF8.GetByteCount(text);
        if (size > Protocol.MaxChatBytes)
            throw new ArgumentException($"Chat text is {size} UTF-8 bytes; the limit is {Protocol.MaxChatBytes}.", nameof(text));
        return _phase == ClientPhase.Connected ? Reliable(new Protocol.Message.ChatMsg(text)) : null;
    }

    /// <summary>
    /// Reliable host-defined event broadcast to the room (at most
    /// <see cref="Protocol.MaxCustomBytes"/> bytes).
    /// </summary>
    /// <exception cref="ArgumentException">The payload does not fit into one datagram.</exception>
    public byte[]? SendCustom(ushort kind, byte[] data)
    {
        if (data.Length > Protocol.MaxCustomBytes)
            throw new ArgumentException($"Custom payload is {data.Length} bytes; the limit is {Protocol.MaxCustomBytes}.", nameof(data));
        return _phase == ClientPhase.Connected ? Reliable(new Protocol.Message.CustomMsg(kind, data)) : null;
    }

    /// <summary>Join (or switch to) a room while connected.</summary>
    public byte[]? JoinRoom(string name)
    {
        if (System.Text.Encoding.UTF8.GetByteCount(name) > Protocol.MaxRoomNameBytes)
            throw new ArgumentException($"Room name is longer than {Protocol.MaxRoomNameBytes} UTF-8 bytes.", nameof(name));
        _wantRoom = name;
        return _phase is ClientPhase.Connected or ClientPhase.Joining ? BeginJoin(name) : null;
    }

    /// <summary>Leave the current room.</summary>
    public byte[]? LeaveRoom()
    {
        _wantRoom = null;
        if (_phase is not (ClientPhase.Connected or ClientPhase.Joining)) return null;
        _phase = ClientPhase.Connected;
        _joinSentTicks = 0;
        _joinedRoom = null;
        _joinedRoomName = null;
        ClearWorld();
        return Reliable(new Protocol.Message.LeaveRoomMsg());
    }

    // ── Internals ───────────────────────────────────────────────────────

    byte[] Hello(long now)
    {
        if (_firstHelloTicks == 0) _firstHelloTicks = now;
        return EncodeMsg(new Protocol.Message.Hello(_cfg.Token), 0);
    }

    /// <summary>
    /// A retried Hello that reached the server late replaced our session: only
    /// the newest peer id is alive, and it is in no room unless a JoinRoom is
    /// still on its way.
    /// </summary>
    void AdoptNewSession(PeerId peer, byte tickRate, Step step)
    {
        _peerId = peer;
        _tickRate = tickRate;
        _joinedRoom = null;
        _joinedRoomName = null;
        ClearWorld();
        step.Events.Add(new ClientEvent.Connected(peer, tickRate));
        if (_joinSentTicks == 0 && _wantRoom != null) step.Send.Add(BeginJoin(_wantRoom));
    }

    byte[] BeginJoin(string name)
    {
        _phase = ClientPhase.Joining;
        _joinTries = 1;
        _joinSentTicks = Stopwatch.GetTimestamp();
        return Reliable(new Protocol.Message.JoinRoom(name));
    }

    void PollJoin(long now, Step step)
    {
        if (_joinSentTicks == 0 || _wantRoom == null ||
            now - _joinSentTicks < _cfg.JoinTimeout.ToStopwatchTicks()) return;

        if (_joinTries < _cfg.JoinAttempts)
        {
            _joinTries++;
            _joinSentTicks = now;
            step.Send.Add(Reliable(new Protocol.Message.JoinRoom(_wantRoom)));
            return;
        }
        step.Events.Add(new ClientEvent.JoinFailed(_wantRoom));
        _joinSentTicks = 0;
        _wantRoom = _joinedRoomName; // a failed switch leaves us where we were
        _phase = ClientPhase.Connected;
    }

    void PollRetransmits(long now, Step step)
    {
        // Resending before the ack can be back only sends the message twice.
        long delay = Math.Max(_cfg.RetransmitInterval.ToStopwatchTicks(), 2 * _resendRttTicks);
        List<uint>? expired = null;
        foreach (var (seq, pending) in _pending)
        {
            if (now - pending.SentTicks < delay) continue;
            if (pending.Retries >= _cfg.MaxRetransmits)
            {
                (expired ??= []).Add(seq);
                continue;
            }
            pending.Retries++;
            pending.SentTicks = now;
            step.Send.Add(pending.Data);
        }
        if (expired != null)
            foreach (var seq in expired) _pending.Remove(seq);
    }

    /// <summary>Encode on the reliable channel and keep a copy until the server acks it.</summary>
    byte[] Reliable(Protocol.Message msg)
    {
        if (++_reliableSeq == 0) _reliableSeq = 1; // 0 marks unreliable packets
        var data = EncodeMsg(msg, _reliableSeq);
        bool roomRequest = msg is Protocol.Message.JoinRoom or Protocol.Message.LeaveRoomMsg;
        if (roomRequest)
        {
            // A lost older room request resent after this one would undo it.
            foreach (var old in _pending.Where(p => p.Value.RoomRequest).Select(p => p.Key).ToArray())
                _pending.Remove(old);
        }
        _pending[_reliableSeq] = new PendingReliable(data, Stopwatch.GetTimestamp(), roomRequest);
        return data;
    }

    void ClearWorld()
    {
        _ticks.Clear();
        if (_world.Count == 0) return;
        _world.Clear();
        _worldVersion++;
    }

    bool IdleExpired(long now)
    {
        var elapsed = (now - _lastRecvTicks).ToTimeSpan();
        return elapsed >= _cfg.IdleTimeout;
    }

    void StartReconnect(long now, Step step, DisconnectReason reason)
    {
        ResetSession();
        // A session that timed out starts a new redirect chain; a failed
        // redirect hop does not, or MaxRedirects would never be reached.
        if (reason == DisconnectReason.Timeout) _redirects = 0;
        _redirectAddr = null;
        _phase = ClientPhase.Reconnecting;
        _attempt++;
        step.Events.Add(new ClientEvent.Disconnected(reason));
        step.Events.Add(new ClientEvent.Reconnecting(_attempt));
        step.Send.Add(Hello(now));
        _nextHelloTicks = now + Backoff(_cfg.HelloRetry, _attempt, _cfg.ReconnectMax).ToStopwatchTicks();
    }

    void ResetSession()
    {
        _peerId = 0;
        _tickRate = 0;
        _pending.Clear();
        _joinedRoom = null;
        _joinedRoomName = null;
        _joinSentTicks = 0;
        ClearWorld();
        _nextPingTicks = 0;
        _firstHelloTicks = 0;
    }

    /// <summary>
    /// UDP reorders: a late snapshot must not roll back newer state, but the
    /// fields nothing newer has touched are still worth taking.
    /// </summary>
    static void ApplyDelta(ref PlayerState state, Protocol.PlayerDelta d, uint tick, FieldTicks ticks)
    {
        bool late = IsOlderTick(tick, ticks.Last);
        if (!late) ticks.Last = tick;

        bool Take(int field)
        {
            if (late && IsOlderTick(tick, ticks.Field[field])) return false;
            ticks.Field[field] = tick;
            return true;
        }

        if (d.Pos is { } p && Take(0)) state.Pos = p;
        if (d.Vel is { } v && Take(1)) state.Vel = v;
        if (d.Facing is { } f && Take(2)) state.Facing = f;
        if (d.Pos3D is { } p3 && Take(3)) state.Pos3D = p3;
        if (d.Vel3D is { } v3 && Take(4)) state.Vel3D = v3;
        if (d.Rotation is { } r && Take(5)) state.Rotation = r;
        if (d.Scale is { } s && Take(6)) state.Scale = s;
    }

    static bool IsOlderTick(uint tick, uint reference)
    {
        int behind = unchecked((int)(reference - tick));
        return behind is > 0 and <= MaxLateTicks;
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
