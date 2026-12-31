namespace Cloudfort.Tez;

/// <summary>Peer identity assigned by the server on handshake.</summary>
public readonly record struct PeerId(uint Value)
{
    public static readonly PeerId Zero = new(0);
    public static implicit operator uint(PeerId id) => id.Value;
    public static implicit operator PeerId(uint value) => new(value);
    public override string ToString() => Value.ToString();
}

/// <summary>Server-assigned room identifier.</summary>
public readonly record struct RoomId(uint Value)
{
    public static readonly RoomId Zero = new(0);
    public static implicit operator uint(RoomId id) => id.Value;
    public static implicit operator RoomId(uint value) => new(value);
    public override string ToString() => Value.ToString();
}

/// <summary>2D vector for positions and velocities.</summary>
public struct Vec2
{
    public float X;
    public float Y;

    public Vec2(float x, float y) { X = x; Y = y; }

    public static readonly Vec2 Zero = new(0, 0);

    public override readonly string ToString() => $"({X:F2}, {Y:F2})";
}

/// <summary>3D vector for positions, velocities, and scale.</summary>
public struct Vec3
{
    public float X;
    public float Y;
    public float Z;

    public Vec3(float x, float y, float z) { X = x; Y = y; Z = z; }

    public static readonly Vec3 Zero = new(0, 0, 0);
    public static readonly Vec3 One = new(1, 1, 1);

    public override readonly string ToString() => $"({X:F2}, {Y:F2}, {Z:F2})";
}

/// <summary>Quaternion for 3D rotation.</summary>
public struct Quat
{
    public float X;
    public float Y;
    public float Z;
    public float W;

    public Quat(float x, float y, float z, float w) { X = x; Y = y; Z = z; W = w; }

    public static readonly Quat Identity = new(0, 0, 0, 1);

    public override readonly string ToString() => $"({X:F2}, {Y:F2}, {Z:F2}, {W:F2})";
}

/// <summary>Authoritative per-player state held by the server.</summary>
public struct PlayerState
{
    public Vec2 Pos;
    public Vec2 Vel;
    public float Facing;
    public Vec3 Pos3D;
    public Vec3 Vel3D;
    public Quat Rotation;
    public Vec3 Scale;

    /// <summary>Deterministic spawn point derived from the peer id.</summary>
    public static PlayerState Spawn(PeerId peer)
    {
        var pos2D = new Vec2((peer.Value % 32) * 4f, ((peer.Value / 32) % 32) * 4f);
        return new PlayerState
        {
            Pos = pos2D,
            Vel = Vec2.Zero,
            Facing = 0f,
            Pos3D = new Vec3(pos2D.X, 0f, pos2D.Y),
            Vel3D = Vec3.Zero,
            Rotation = Quat.Identity,
            Scale = Vec3.One,
        };
    }
}
