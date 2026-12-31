namespace Cloudfort.Tez;

/// <summary>
/// Client-side tracker for reliable server-to-peer packets. Accumulates what
/// has been received and produces cumulative acks: (highestSeq, bitmask)
/// where bit i covers highestSeq - i.
/// </summary>
public struct AckTracker
{
    public const uint AckWindow = 32;

    uint _highest;
    uint _mask;

    /// <summary>Record reception of a reliable packet with the given sequence number.</summary>
    public void Observe(uint seq)
    {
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
    }

    /// <summary>The ack to send, if any reliable packet has been observed.</summary>
    public (uint Seq, uint Bitmask)? Ack() =>
        _mask != 0 ? (_highest, _mask) : null;

    /// <summary>Reset the tracker.</summary>
    public void Reset()
    {
        _highest = 0;
        _mask = 0;
    }
}
