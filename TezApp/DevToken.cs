using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace TezApp;

/// <summary>
/// DEV-ONLY handshake token minter. The shared secret must never ship in
/// released clients — in production the game backend mints the 48-byte token
/// (nonce | expires_at | HMAC-SHA256) and the app only receives the result.
/// </summary>
internal static class DevToken
{
    const string Secret = "60L4MR0hqzhqAAqjgTf7PVVNWpG4BTtABJ6yEAjjsnyYrxvqeD75kPdLSzjX17MiZG6Sv1whfpnTpwAoW0XWYT";

    public static byte[] Mint(int ttlSecs = 86400)
    {
        var head = new byte[16];
        RandomNumberGenerator.Fill(head.AsSpan(0, 8));
        long expiresAt = DateTimeOffset.UtcNow.ToUnixTimeSeconds() + ttlSecs;
        BinaryPrimitives.WriteUInt64LittleEndian(head.AsSpan(8), (ulong)expiresAt);

        var tag = HMACSHA256.HashData(Encoding.UTF8.GetBytes(Secret), head);
        var token = new byte[48];
        head.CopyTo(token, 0);
        tag.CopyTo(token, 16);
        return token;
    }
}
