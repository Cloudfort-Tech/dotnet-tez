using System.Net.WebSockets;
using System.Text;
using System.Text.Json;

namespace Cloudfort.Tez.Transports;

/// <summary>
/// WebSocket tunnel transport over <see cref="ClientWebSocket"/> — the
/// browser/firewall-friendly path to a Tez engine through the server-side
/// TezBridge (maps <see cref="TezConfig.WsUrl"/>).
///
/// Framing contract with the bridge:
/// - one BINARY message = exactly one raw Tez datagram, unmodified (≤1400 B);
/// - TEXT JSON frames are a control channel — to follow a RoomRedirect the
///   client sends <c>{"type":"tez:repoint","addr":"host:port"}</c> and the
///   bridge re-binds its UDP leg and answers
///   <c>{"type":"tez:repoint","addr":"...","ok":true|false,"error":...}</c>.
///   Unknown text frames are ignored.
/// </summary>
public sealed class TezWebSocketTransport : ITezTransport, ITezRepointableTransport
{
    /// <summary>Bridge contract cap: one datagram per binary message.</summary>
    public const int MaxDatagram = 1400;

    const int ConnectTimeoutMs = 10_000;
    const int SendTimeoutMs = 5_000;
    const int RepointAckTimeoutMs = 3_000;
    const int ContinuationTimeoutMs = 1_000;

    readonly string _url;
    readonly SemaphoreSlim _sendLock = new(1, 1);
    readonly Queue<byte[]> _pending = new();

    ClientWebSocket? _ws;

    /// <summary>Blocking-receive timeout used by <see cref="Receive"/>.</summary>
    public TimeSpan ReceiveTimeout { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>Error reported by the bridge in the last repoint ack, if any.</summary>
    public string? LastRepointError { get; private set; }

    /// <summary>Create a tunnel transport dialing the given ws:// or wss:// bridge URL.</summary>
    public TezWebSocketTransport(string url)
    {
        _url = url;
    }

    /// <summary>
    /// Dial the configured bridge URL. <paramref name="host"/> and
    /// <paramref name="port"/> address the engine, not the tunnel: the
    /// bridge maps this connection to an engine session itself, so a
    /// redirect is followed via <see cref="Repoint"/> instead.
    /// </summary>
    public void Open(string host, int port)
    {
        var ws = new ClientWebSocket();
        try
        {
            using var cts = new CancellationTokenSource(ConnectTimeoutMs);
            ws.ConnectAsync(new Uri(_url), cts.Token).GetAwaiter().GetResult();
        }
        catch
        {
            ws.Dispose();
            throw;
        }
        var old = Interlocked.Exchange(ref _ws, ws);
        old?.Dispose();
    }

    /// <summary>
    /// Return the next datagram, or 0 on timeout. Interleaved TEXT control
    /// frames are handled here and skipped without consuming the timeout
    /// budget beyond their arrival.
    /// </summary>
    public int Receive(byte[] buffer)
    {
        var deadline = Environment.TickCount64 + (long)ReceiveTimeout.TotalMilliseconds;
        while (true)
        {
            lock (_pending)
            {
                if (_pending.Count > 0)
                {
                    var queued = _pending.Dequeue();
                    var m = Math.Min(queued.Length, buffer.Length);
                    Buffer.BlockCopy(queued, 0, buffer, 0, m);
                    return m;
                }
            }

            var remaining = deadline - Environment.TickCount64;
            if (remaining <= 0) return 0;

            var pkt = ReceivePacket((int)remaining);
            if (pkt.Control != null)
            {
                // Late/unexpected control frame (e.g. a delayed repoint ack):
                // record errors for diagnostics, otherwise ignore per contract.
                if (TryReadAck(pkt.Control, out _, out var error)) LastRepointError = error;
                continue;
            }
            if (pkt.Datagram == null) return 0;

            var n = Math.Min(pkt.Datagram.Length, buffer.Length);
            Buffer.BlockCopy(pkt.Datagram, 0, buffer, 0, n);
            return n;
        }
    }

    /// <summary>Send one datagram as a single binary message. Thread-safe.</summary>
    public void Send(byte[] data, int length)
    {
        var ws = _ws;
        if (ws is null || ws.State != WebSocketState.Open) return;
        _sendLock.Wait();
        try
        {
            using var cts = new CancellationTokenSource(SendTimeoutMs);
            ws.SendAsync(new ArraySegment<byte>(data, 0, length),
                    WebSocketMessageType.Binary, endOfMessage: true, cts.Token)
                .GetAwaiter().GetResult();
        }
        finally
        {
            _sendLock.Release();
        }
    }

    /// <summary>
    /// Ask the bridge to re-point its UDP leg to <paramref name="addr"/>
    /// ("host:port") over the control channel, keeping the WebSocket up.
    /// Waits for the matching ack; datagrams that arrive meanwhile are
    /// queued for the next <see cref="Receive"/>. Returns false on nack
    /// or timeout.
    /// </summary>
    public bool Repoint(string addr)
    {
        var ws = _ws;
        if (ws is null || ws.State != WebSocketState.Open) return false;

        var json = JsonSerializer.Serialize(new Dictionary<string, string>
        {
            ["type"] = "tez:repoint",
            ["addr"] = addr,
        });
        var frame = Encoding.UTF8.GetBytes(json);
        _sendLock.Wait();
        try
        {
            using var cts = new CancellationTokenSource(SendTimeoutMs);
            ws.SendAsync(frame, WebSocketMessageType.Text, endOfMessage: true, cts.Token)
                .GetAwaiter().GetResult();
        }
        finally
        {
            _sendLock.Release();
        }

        var deadline = Environment.TickCount64 + RepointAckTimeoutMs;
        while (Environment.TickCount64 < deadline)
        {
            var pkt = ReceivePacket(ContinuationTimeoutMs);
            if (pkt.Datagram != null)
            {
                lock (_pending) _pending.Enqueue(pkt.Datagram);
                continue;
            }
            if (pkt.Control == null) return false; // timeout or socket closed
            if (TryReadAck(pkt.Control, out var ok, out var error))
            {
                LastRepointError = error;
                return ok;
            }
        }
        return false;
    }

    /// <summary>Close the tunnel.</summary>
    public void Dispose()
    {
        var ws = Interlocked.Exchange(ref _ws, null);
        if (ws is null) return;
        try
        {
            if (ws.State == WebSocketState.Open)
            {
                using var cts = new CancellationTokenSource(1000);
                ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "client closed", cts.Token)
                    .GetAwaiter().GetResult();
            }
        }
        catch
        {
            // Tearing down a possibly-faulted socket must not throw.
        }
        ws.Dispose();
    }

    // ── Internals ───────────────────────────────────────────────────────

    readonly struct Packet
    {
        public byte[]? Datagram { get; }
        public string? Control { get; }
        public Packet(byte[]? datagram, string? control) { Datagram = datagram; Control = control; }
    }

    /// <summary>
    /// Read one complete WS message. Returns an empty packet on timeout or
    /// when the socket is no longer usable. Oversized messages are dropped.
    /// </summary>
    Packet ReceivePacket(int timeoutMs)
    {
        var ws = _ws;
        if (ws is null || ws.State != WebSocketState.Open) return default;

        var buf = new byte[MaxDatagram];
        int total = 0;
        WebSocketMessageType type = WebSocketMessageType.Binary;
        var remaining = timeoutMs;

        while (true)
        {
            using var cts = new CancellationTokenSource(remaining);
            WebSocketReceiveResult res;
            try
            {
                res = ws.ReceiveAsync(new ArraySegment<byte>(buf, total, buf.Length - total), cts.Token)
                    .GetAwaiter().GetResult();
            }
            catch (OperationCanceledException)
            {
                if (total == 0) return default;
                // Half a message arrived: finish it on a bounded continuation
                // budget so a slow split never strands the read.
                remaining = ContinuationTimeoutMs;
                continue;
            }
            catch (WebSocketException)
            {
                return default;
            }

            if (res.MessageType == WebSocketMessageType.Close) return default;
            if (total == 0) type = res.MessageType;
            total += res.Count;
            if (res.EndOfMessage) break;
            if (total >= buf.Length) return default; // oversized frame: drop
            remaining = ContinuationTimeoutMs;
        }

        if (type == WebSocketMessageType.Text)
            return new Packet(null, Encoding.UTF8.GetString(buf, 0, total));

        var datagram = new byte[total];
        Buffer.BlockCopy(buf, 0, datagram, 0, total);
        return new Packet(datagram, null);
    }

    static bool TryReadAck(string json, out bool ok, out string? error)
    {
        ok = false;
        error = null;
        try
        {
            using var doc = JsonDocument.Parse(json);
            if (!doc.RootElement.TryGetProperty("type", out var type) ||
                type.GetString() != "tez:repoint")
                return false;
            if (doc.RootElement.TryGetProperty("ok", out var okEl) && okEl.ValueKind == JsonValueKind.True)
                ok = true;
            if (doc.RootElement.TryGetProperty("error", out var errEl) && errEl.ValueKind == JsonValueKind.String)
                error = errEl.GetString();
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }
}
