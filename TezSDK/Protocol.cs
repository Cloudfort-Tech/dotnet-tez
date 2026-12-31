using System.Buffers.Binary;
using System.Text;

namespace Cloudfort.Tez;

/// <summary>
/// Tez wire protocol v2: fixed 8-byte header followed by a binary payload.
/// <code>
/// +--------+---------+----------+----------+-------------+
/// | magic  | version | msg_type |   seq    |   payload   |
/// | u16 LE | u8      | u8       | u32 LE   | variable    |
/// +--------+---------+----------+----------+-------------+
/// </code>
/// </summary>
public static class Protocol
{
    public const ushort Magic = 0x07E2;
    public const byte Version = 2;
    public const byte MinVersion = 1;
    public const int HeaderLen = 8;
    public const int MaxPacket = 1200;

    /// <summary>
    /// Largest chat text in UTF-8 bytes. Bounded by the relayed form, whose
    /// event header is larger than the one the sender writes.
    /// </summary>
    public const int MaxChatBytes = MaxPacket - HeaderLen - 11;

    /// <summary>Largest custom payload that still fits the relayed event.</summary>
    public const int MaxCustomBytes = MaxPacket - HeaderLen - 13;

    /// <summary>Longest room name in UTF-8 bytes.</summary>
    public const int MaxRoomNameBytes = MaxPacket - HeaderLen - 2;

    // Message type tags
    const byte T_HELLO = 0;
    const byte T_WELCOME = 1;
    const byte T_JOIN_ROOM = 2;
    const byte T_ROOM_JOINED = 3;
    const byte T_LEAVE_ROOM = 4;
    const byte T_INPUT = 5;
    const byte T_ACTION = 6;
    const byte T_STATE_DELTA = 7;
    const byte T_EVENT = 8;
    const byte T_PING = 9;
    const byte T_PONG = 10;
    const byte T_ACK = 11;
    const byte T_CHAT = 12;
    const byte T_CUSTOM = 13;
    const byte T_ROOM_REDIRECT = 14;

    // Game event sub-kinds
    const byte EV_JOINED = 0;
    const byte EV_LEFT = 1;
    const byte EV_ACTION = 2;
    const byte EV_CHAT = 3;
    const byte EV_CUSTOM = 4;

    // Delta field masks
    public const byte F_POS = 0b0000_0001;
    public const byte F_VEL = 0b0000_0010;
    public const byte F_FACING = 0b0000_0100;
    public const byte F_POS3D = 0b0000_1000;
    public const byte F_VEL3D = 0b0001_0000;
    public const byte F_ROTATION = 0b0010_0000;
    public const byte F_SCALE = 0b0100_0000;
    public const byte F_ALL = F_POS | F_VEL | F_FACING | F_POS3D | F_VEL3D | F_ROTATION | F_SCALE;

    /// <summary>A successfully decoded packet.</summary>
    public record Decoded(uint Seq, Message Msg);

    /// <summary>Every message that can cross the wire.</summary>
    public abstract record Message
    {
        public record Hello(byte[] Token) : Message;
        public record Welcome(PeerId PeerId, byte TickRate) : Message;
        public record JoinRoom(string Name) : Message;
        public record RoomJoined(RoomId Room) : Message;
        public record RoomRedirect(string Addr) : Message;
        public record LeaveRoomMsg : Message;
        public record Input(Vec2 Vel, float Facing) : Message;
        public record ActionMsg(ushort Kind, PeerId Target) : Message;
        public record ChatMsg(string Text) : Message;
        public record CustomMsg(ushort Kind, byte[] Data) : Message;
        public record StateDelta(Snapshot Snapshot) : Message;
        public record EventMsg(GameEvent Event) : Message;
        public record PingMsg(ulong Token) : Message;
        public record PongMsg(ulong Token) : Message;
        public record AckMsg(uint Seq, uint Bitmask) : Message;
    }

    /// <summary>One broadcast unit: the tick plus every per-player change.</summary>
    public record Snapshot(uint Tick, List<PlayerDelta> Deltas);

    /// <summary>Per-player delta with a dirty mask.</summary>
    public record PlayerDelta(PeerId Peer, byte Mask,
        Vec2? Pos = null, Vec2? Vel = null, float? Facing = null,
        Vec3? Pos3D = null, Vec3? Vel3D = null, Quat? Rotation = null, Vec3? Scale = null);

    public enum CodecError
    {
        TooShort,
        BadMagic,
        UnsupportedVersion,
        UnknownMessageType,
        UnknownEventKind,
        Truncated,
        TrailingBytes,
        InvalidUtf8,
    }

    // ── Encode ──────────────────────────────────────────────────────────

    public static byte[] Encode(Message msg, uint seq)
    {
        var buf = new byte[MaxPacket];
        int pos = 0;

        WriteU16(buf, ref pos, Magic);
        WriteU8(buf, ref pos, Version);
        WriteU8(buf, ref pos, MsgTypeOf(msg));
        WriteU32(buf, ref pos, seq);

        switch (msg)
        {
            case Message.Hello { Token: var token }:
                WriteBytes16(buf, ref pos, token);
                break;
            case Message.Welcome { PeerId: var pid, TickRate: var tr }:
                WriteU32(buf, ref pos, pid.Value);
                WriteU8(buf, ref pos, tr);
                break;
            case Message.JoinRoom { Name: var name }:
                WriteStr16(buf, ref pos, name);
                break;
            case Message.RoomJoined { Room: var room }:
                WriteU32(buf, ref pos, room.Value);
                break;
            case Message.RoomRedirect { Addr: var addr }:
                WriteStr16(buf, ref pos, addr);
                break;
            case Message.LeaveRoomMsg:
                break;
            case Message.Input { Vel: var vel, Facing: var facing }:
                WriteVec2(buf, ref pos, vel);
                WriteF32(buf, ref pos, facing);
                break;
            case Message.ActionMsg { Kind: var kind, Target: var target }:
                WriteU16(buf, ref pos, kind);
                WriteU32(buf, ref pos, target.Value);
                break;
            case Message.ChatMsg { Text: var text }:
                WriteStr16(buf, ref pos, text);
                break;
            case Message.CustomMsg { Kind: var kind, Data: var data }:
                WriteU16(buf, ref pos, kind);
                WriteBytes16(buf, ref pos, data);
                break;
            case Message.StateDelta { Snapshot: var snap }:
                WriteU32(buf, ref pos, snap.Tick);
                WriteU16(buf, ref pos, (ushort)snap.Deltas.Count);
                foreach (var d in snap.Deltas)
                {
                    WriteU32(buf, ref pos, d.Peer.Value);
                    WriteU8(buf, ref pos, d.Mask);
                    if ((d.Mask & F_POS) != 0 && d.Pos is { } p) WriteVec2(buf, ref pos, p);
                    if ((d.Mask & F_VEL) != 0 && d.Vel is { } v) WriteVec2(buf, ref pos, v);
                    if ((d.Mask & F_FACING) != 0 && d.Facing is { } f) WriteF32(buf, ref pos, f);
                    if ((d.Mask & F_POS3D) != 0 && d.Pos3D is { } p3) WriteVec3(buf, ref pos, p3);
                    if ((d.Mask & F_VEL3D) != 0 && d.Vel3D is { } v3) WriteVec3(buf, ref pos, v3);
                    if ((d.Mask & F_ROTATION) != 0 && d.Rotation is { } r) WriteQuat(buf, ref pos, r);
                    if ((d.Mask & F_SCALE) != 0 && d.Scale is { } s) WriteVec3(buf, ref pos, s);
                }
                break;
            case Message.EventMsg { Event: var ev }:
                EncodeEvent(buf, ref pos, ev);
                break;
            case Message.PingMsg { Token: var token }:
                WriteU64(buf, ref pos, token);
                break;
            case Message.PongMsg { Token: var token }:
                WriteU64(buf, ref pos, token);
                break;
            case Message.AckMsg { Seq: var aseq, Bitmask: var bm }:
                WriteU32(buf, ref pos, aseq);
                WriteU32(buf, ref pos, bm);
                break;
        }

        return buf[..pos];
    }

    // ── Decode ──────────────────────────────────────────────────────────

    public static Decoded Decode(ReadOnlySpan<byte> buf)
    {
        if (buf.Length < HeaderLen) throw new CodecException(CodecError.TooShort);
        int pos = 0;

        var magic = ReadU16(buf, ref pos);
        if (magic != Magic) throw new CodecException(CodecError.BadMagic);

        var version = ReadU8(buf, ref pos);
        if (version < MinVersion || version > Version)
            throw new CodecException(CodecError.UnsupportedVersion);

        var msgType = ReadU8(buf, ref pos);
        var seq = ReadU32(buf, ref pos);

        Message msg = msgType switch
        {
            T_HELLO => new Message.Hello(ReadBytes16(buf, ref pos)),
            T_WELCOME => new Message.Welcome(new PeerId(ReadU32(buf, ref pos)), ReadU8(buf, ref pos)),
            T_JOIN_ROOM => new Message.JoinRoom(ReadStr16(buf, ref pos)),
            T_ROOM_JOINED => new Message.RoomJoined(new RoomId(ReadU32(buf, ref pos))),
            T_ROOM_REDIRECT => new Message.RoomRedirect(ReadStr16(buf, ref pos)),
            T_LEAVE_ROOM => new Message.LeaveRoomMsg(),
            T_INPUT => new Message.Input(ReadVec2(buf, ref pos), ReadF32(buf, ref pos)),
            T_ACTION => new Message.ActionMsg(ReadU16(buf, ref pos), new PeerId(ReadU32(buf, ref pos))),
            T_CHAT => new Message.ChatMsg(ReadStr16(buf, ref pos)),
            T_CUSTOM => new Message.CustomMsg(ReadU16(buf, ref pos), ReadBytes16(buf, ref pos)),
            T_STATE_DELTA => DecodeStateDelta(buf, ref pos),
            T_EVENT => new Message.EventMsg(DecodeEvent(buf, ref pos)),
            T_PING => new Message.PingMsg(ReadU64(buf, ref pos)),
            T_PONG => new Message.PongMsg(ReadU64(buf, ref pos)),
            T_ACK => new Message.AckMsg(ReadU32(buf, ref pos), ReadU32(buf, ref pos)),
            _ => throw new CodecException(CodecError.UnknownMessageType),
        };

        if (pos != buf.Length) throw new CodecException(CodecError.TrailingBytes);
        return new Decoded(seq, msg);
    }

    // ── State delta decode ──────────────────────────────────────────────

    static Message DecodeStateDelta(ReadOnlySpan<byte> buf, ref int pos)
    {
        var tick = ReadU32(buf, ref pos);
        var count = ReadU16(buf, ref pos);
        var deltas = new List<PlayerDelta>(count);
        for (int i = 0; i < count; i++)
        {
            var peer = new PeerId(ReadU32(buf, ref pos));
            var mask = ReadU8(buf, ref pos);
            Vec2? dPos = (mask & F_POS) != 0 ? ReadVec2(buf, ref pos) : null;
            Vec2? dVel = (mask & F_VEL) != 0 ? ReadVec2(buf, ref pos) : null;
            float? dFacing = (mask & F_FACING) != 0 ? ReadF32(buf, ref pos) : null;
            Vec3? dPos3D = (mask & F_POS3D) != 0 ? ReadVec3(buf, ref pos) : null;
            Vec3? dVel3D = (mask & F_VEL3D) != 0 ? ReadVec3(buf, ref pos) : null;
            Quat? dRot = (mask & F_ROTATION) != 0 ? ReadQuat(buf, ref pos) : null;
            Vec3? dScale = (mask & F_SCALE) != 0 ? ReadVec3(buf, ref pos) : null;
            deltas.Add(new PlayerDelta(peer, mask, dPos, dVel, dFacing, dPos3D, dVel3D, dRot, dScale));
        }
        return new Message.StateDelta(new Snapshot(tick, deltas));
    }

    // ── Event encode/decode ─────────────────────────────────────────────

    static void EncodeEvent(byte[] buf, ref int pos, GameEvent ev)
    {
        switch (ev)
        {
            case GameEvent.Joined j:
                WriteU8(buf, ref pos, EV_JOINED);
                WriteU32(buf, ref pos, j.Peer.Value);
                WriteU32(buf, ref pos, j.Room.Value);
                break;
            case GameEvent.Left l:
                WriteU8(buf, ref pos, EV_LEFT);
                WriteU32(buf, ref pos, l.Peer.Value);
                WriteU32(buf, ref pos, l.Room.Value);
                WriteU8(buf, ref pos, (byte)l.Reason);
                break;
            case GameEvent.Action a:
                WriteU8(buf, ref pos, EV_ACTION);
                WriteU32(buf, ref pos, a.Peer.Value);
                WriteU32(buf, ref pos, a.Room.Value);
                WriteU16(buf, ref pos, a.Kind);
                WriteU32(buf, ref pos, a.Target.Value);
                break;
            case GameEvent.Chat c:
                WriteU8(buf, ref pos, EV_CHAT);
                WriteU32(buf, ref pos, c.Peer.Value);
                WriteU32(buf, ref pos, c.Room.Value);
                WriteStr16(buf, ref pos, c.Text);
                break;
            case GameEvent.Custom cu:
                WriteU8(buf, ref pos, EV_CUSTOM);
                WriteU32(buf, ref pos, cu.Peer.Value);
                WriteU32(buf, ref pos, cu.Room.Value);
                WriteU16(buf, ref pos, cu.Kind);
                WriteBytes16(buf, ref pos, cu.Data);
                break;
        }
    }

    static GameEvent DecodeEvent(ReadOnlySpan<byte> buf, ref int pos)
    {
        var kind = ReadU8(buf, ref pos);
        return kind switch
        {
            EV_JOINED => new GameEvent.Joined(new PeerId(ReadU32(buf, ref pos)), new RoomId(ReadU32(buf, ref pos))),
            EV_LEFT => new GameEvent.Left(new PeerId(ReadU32(buf, ref pos)), new RoomId(ReadU32(buf, ref pos)),
                (LeaveReason)ReadU8(buf, ref pos)),
            EV_ACTION => new GameEvent.Action(new PeerId(ReadU32(buf, ref pos)), new RoomId(ReadU32(buf, ref pos)),
                ReadU16(buf, ref pos), new PeerId(ReadU32(buf, ref pos))),
            EV_CHAT => new GameEvent.Chat(new PeerId(ReadU32(buf, ref pos)), new RoomId(ReadU32(buf, ref pos)),
                ReadStr16(buf, ref pos)),
            EV_CUSTOM => new GameEvent.Custom(new PeerId(ReadU32(buf, ref pos)), new RoomId(ReadU32(buf, ref pos)),
                ReadU16(buf, ref pos), ReadBytes16(buf, ref pos)),
            _ => throw new CodecException(CodecError.UnknownEventKind),
        };
    }

    // ── Primitive writers ───────────────────────────────────────────────

    static void WriteU8(byte[] buf, ref int pos, byte v) => buf[pos++] = v;

    static void WriteU16(byte[] buf, ref int pos, ushort v)
    {
        BinaryPrimitives.WriteUInt16LittleEndian(buf.AsSpan(pos), v);
        pos += 2;
    }

    static void WriteU32(byte[] buf, ref int pos, uint v)
    {
        BinaryPrimitives.WriteUInt32LittleEndian(buf.AsSpan(pos), v);
        pos += 4;
    }

    static void WriteU64(byte[] buf, ref int pos, ulong v)
    {
        BinaryPrimitives.WriteUInt64LittleEndian(buf.AsSpan(pos), v);
        pos += 8;
    }

    static void WriteF32(byte[] buf, ref int pos, float v)
    {
        BinaryPrimitives.WriteSingleLittleEndian(buf.AsSpan(pos), v);
        pos += 4;
    }

    static void WriteVec2(byte[] buf, ref int pos, Vec2 v)
    {
        WriteF32(buf, ref pos, v.X);
        WriteF32(buf, ref pos, v.Y);
    }

    static void WriteVec3(byte[] buf, ref int pos, Vec3 v)
    {
        WriteF32(buf, ref pos, v.X);
        WriteF32(buf, ref pos, v.Y);
        WriteF32(buf, ref pos, v.Z);
    }

    static void WriteQuat(byte[] buf, ref int pos, Quat v)
    {
        WriteF32(buf, ref pos, v.X);
        WriteF32(buf, ref pos, v.Y);
        WriteF32(buf, ref pos, v.Z);
        WriteF32(buf, ref pos, v.W);
    }

    static void WriteBytes16(byte[] buf, ref int pos, byte[] data)
    {
        WriteU16(buf, ref pos, (ushort)data.Length);
        data.CopyTo(buf.AsSpan(pos));
        pos += data.Length;
    }

    static void WriteStr16(byte[] buf, ref int pos, string s)
    {
        var bytes = Encoding.UTF8.GetBytes(s);
        WriteBytes16(buf, ref pos, bytes);
    }

    // ── Primitive readers ───────────────────────────────────────────────

    static byte ReadU8(ReadOnlySpan<byte> buf, ref int pos) => buf[pos++];

    static ushort ReadU16(ReadOnlySpan<byte> buf, ref int pos)
    {
        var v = BinaryPrimitives.ReadUInt16LittleEndian(buf[pos..]);
        pos += 2;
        return v;
    }

    static uint ReadU32(ReadOnlySpan<byte> buf, ref int pos)
    {
        var v = BinaryPrimitives.ReadUInt32LittleEndian(buf[pos..]);
        pos += 4;
        return v;
    }

    static ulong ReadU64(ReadOnlySpan<byte> buf, ref int pos)
    {
        var v = BinaryPrimitives.ReadUInt64LittleEndian(buf[pos..]);
        pos += 8;
        return v;
    }

    static float ReadF32(ReadOnlySpan<byte> buf, ref int pos)
    {
        var v = BinaryPrimitives.ReadSingleLittleEndian(buf[pos..]);
        pos += 4;
        return v;
    }

    static Vec2 ReadVec2(ReadOnlySpan<byte> buf, ref int pos) =>
        new(ReadF32(buf, ref pos), ReadF32(buf, ref pos));

    static Vec3 ReadVec3(ReadOnlySpan<byte> buf, ref int pos) =>
        new(ReadF32(buf, ref pos), ReadF32(buf, ref pos), ReadF32(buf, ref pos));

    static Quat ReadQuat(ReadOnlySpan<byte> buf, ref int pos) =>
        new(ReadF32(buf, ref pos), ReadF32(buf, ref pos), ReadF32(buf, ref pos), ReadF32(buf, ref pos));

    static byte[] ReadBytes16(ReadOnlySpan<byte> buf, ref int pos)
    {
        var len = ReadU16(buf, ref pos);
        var data = buf.Slice(pos, len).ToArray();
        pos += len;
        return data;
    }

    static string ReadStr16(ReadOnlySpan<byte> buf, ref int pos)
    {
        var bytes = ReadBytes16(buf, ref pos);
        return Encoding.UTF8.GetString(bytes);
    }

    static byte MsgTypeOf(Message msg) => msg switch
    {
        Message.Hello => T_HELLO,
        Message.Welcome => T_WELCOME,
        Message.JoinRoom => T_JOIN_ROOM,
        Message.RoomJoined => T_ROOM_JOINED,
        Message.RoomRedirect => T_ROOM_REDIRECT,
        Message.LeaveRoomMsg => T_LEAVE_ROOM,
        Message.Input => T_INPUT,
        Message.ActionMsg => T_ACTION,
        Message.ChatMsg => T_CHAT,
        Message.CustomMsg => T_CUSTOM,
        Message.StateDelta => T_STATE_DELTA,
        Message.EventMsg => T_EVENT,
        Message.PingMsg => T_PING,
        Message.PongMsg => T_PONG,
        Message.AckMsg => T_ACK,
        _ => throw new InvalidOperationException("Unknown message type"),
    };
}

/// <summary>Thrown when a datagram cannot be decoded.</summary>
public class CodecException(Protocol.CodecError error) : Exception($"Tez codec error: {error}")
{
    public Protocol.CodecError Error { get; } = error;
}
