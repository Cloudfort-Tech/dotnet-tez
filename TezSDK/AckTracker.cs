namespace Cloudfort.Tez;

/// <summary>
/// Client-side tracker for reliable server-to-peer packets. Accumulates what
/// has been received and produces cumulative acks: (highestSeq, bitmask)
/// where bit i covers highestSeq - i.
/// </summary>
public struct AckTracker
{
    public const uint AckWindow = 32;

    /// <summary>How many recent sequence numbers are remembered for dedupe.</summary>
    const uint SeenSlots = 1024;

    uint _highest;
    uint _mask;
    uint[]? _seen; // slot seq % SeenSlots holds the last seq seen there (0 = none)

    /// <summary>
    /// Record reception of a reliable packet with the given sequence number.
    /// Returns false when it was already received: the server resends until
    /// it sees our ack, so such a packet must be acked again but not
    /// delivered again.
    /// </summary>
    public bool Observe(uint seq)
    {
        _seen ??= new uint[SeenSlots];
        bool fresh = _seen[seq % SeenSlots] != seq;
        _seen[seq % SeenSlots] = seq;

        if (_mask == 0)
        {
            _highest = seq;
            _mask = 1;
        }
        else if (seq >= _highest)
        {
            uint d = seq - _highest;
            _mask = d < AckWindow ? (_mask << (int)d) | 1 : 1;
            _highest = seq;
        }
        else
        {
            uint d = _highest - seq;
            if (d >= 1 && d < AckWindow)
            {
                _mask |= 1u << (int)d;
            }
        }
        return fresh;
    }

    /// <summary>Whether <paramref name="seq"/> is covered by an ack of (ackSeq, bitmask).</summary>
    public static bool IsAcked(uint ackSeq, uint bitmask, uint seq)
    {
        uint bit = unchecked(ackSeq - seq);
        return bit < AckWindow && (bitmask & (1u << (int)bit)) != 0;
    }

    /// <summary>The ack to send, if any reliable packet has been observed.</summary>
    public (uint Seq, uint Bitmask)? Ack() =>
        _mask != 0 ? (_highest, _mask) : null;

    /// <summary>
    /// The ack to send for a packet just received. One too old for the bitmask
    /// is acked on its own, or the server would never see it acked.
    /// </summary>
    public (uint Seq, uint Bitmask)? Ack(uint received) =>
        received < _highest && _highest - received >= AckWindow ? (received, 1) : Ack();

    /// <summary>Reset the tracker.</summary>
    public void Reset()
    {
        _highest = 0;
        _mask = 0;
        _seen = null;
    }
}
