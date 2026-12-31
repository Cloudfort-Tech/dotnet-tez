namespace Cloudfort.Tez;

/// <summary>Connection phase of the client.</summary>
public enum ClientPhase : byte
{
    Disconnected = 0,
    Handshaking = 1,
    Joining = 2,
    Connected = 3,
    Redirecting = 4,
    Reconnecting = 5,
}

/// <summary>Why a session ended.</summary>
public enum DisconnectReason : byte
{
    Stopped = 0,
    Timeout = 1,
    RedirectLoop = 2,

    /// <summary>The socket or tunnel failed; the client keeps reconnecting.</summary>
    TransportError = 3,
}

/// <summary>Why a player left a room.</summary>
public enum LeaveReason : byte
{
    Voluntary = 0,
    Timeout = 1,
}

/// <summary>A typed game event relayed from a room.</summary>
public abstract record GameEvent
{
    public record Joined(PeerId Peer, RoomId Room) : GameEvent;
    public record Left(PeerId Peer, RoomId Room, LeaveReason Reason) : GameEvent;
    public record Action(PeerId Peer, RoomId Room, ushort Kind, PeerId Target) : GameEvent;
    public record Chat(PeerId Peer, RoomId Room, string Text) : GameEvent;
    public record Custom(PeerId Peer, RoomId Room, ushort Kind, byte[] Data) : GameEvent;
}

/// <summary>Events produced by the client state machine.</summary>
public abstract record ClientEvent
{
    public record Connected(PeerId PeerId, byte TickRate) : ClientEvent;
    public record RoomJoined(RoomId Room) : ClientEvent;

    /// <summary>The server never confirmed the join (room full or unreachable).</summary>
    public record JoinFailed(string Room) : ClientEvent;
    public record Redirected(string Addr) : ClientEvent;
    public record Disconnected(DisconnectReason Reason) : ClientEvent;
    public record Reconnecting(uint Attempt) : ClientEvent;
    public record Game(GameEvent Event) : ClientEvent;
    public record RttMicros(ulong Micros) : ClientEvent;
}
