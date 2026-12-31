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
/// - one BINARY message = exactly one raw Tez datagram, unmodified;
/// - TEXT JSON frames are a control channel — to follow a RoomRedirect the
///   client sends <c>{"type":"tez:repoint","addr":"host:port"}</c> and the
///   bridge re-binds its UDP leg and answers
///   <c>{"type":"tez:repoint","addr":"...","ok":true|false,"error":...}</c>.
///   Unknown text frames are ignored.
/// </summary>
public sealed class TezWebSocketTransport : ITezTransport, ITezRepointableTransport
{
    /// <summary>Bridge contract cap: one datagram per binary message.</summary>
    public const int MaxDatagram = 65507; // the engine's snapshots of large rooms exceed one MTU

    const int ConnectTimeoutMs = 10_000;
    const int SendTimeoutMs = 5_000;
    const int RepointAckTimeoutMs = 3_000;
    const int MaxQueuedDatagrams = 4096;

    /// <summary>
    /// One dialed socket with its reader. Cancelling a pending ReceiveAsync
    /// aborts a ClientWebSocket, so a background loop reads continuously and
    /// <see cref="Receive"/> only waits on the queue it fills.
    /// </summary>
    sealed class Link(ClientWebSocket socket)
    {
        public readonly ClientWebSocket Socket = socket;
        public readonly Queue<byte[]> Datagrams = new();
        public bool Closed;
        public Exception? Error;
        public string? RepointAddr; // set while an ack is awaited
        public bool? RepointOk;
    }

    readonly string _url;
    readonly SemaphoreSlim _sendLock = new(1, 1);
    readonly object _gate = new(); // guards _link, its fields and _disposed
    readonly CancellationTokenSource _dialCts = new();

    Link? _link;
    bool _disposed;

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
        // Notice a tunnel that died without a close (e.g. a network switch).
        ws.Options.KeepAliveInterval = TimeSpan.FromSeconds(10);
        ws.Options.KeepAliveTimeout = TimeSpan.FromSeconds(10);
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(_dialCts.Token);
            cts.CancelAfter(ConnectTimeoutMs);
            ws.ConnectAsync(new Uri(_url), cts.Token).GetAwaiter().GetResult();
        }
        catch
        {
            ws.Dispose();
            throw;
        }

        var link = new Link(ws);
        lock (_gate)
        {
            if (_disposed)
            {
                ws.Dispose();
                throw new ObjectDisposedException(nameof(TezWebSocketTransport));
            }
            _link?.Socket.Dispose();
            _link = link;
        }
        _ = Task.Run(() => ReadLoop(link));
    }

    /// <summary>
    /// Return the next datagram, or 0 on timeout. Throws
    /// <see cref="WebSocketException"/> once the tunnel is closed, so the
    /// client dials again.
    /// </summary>
    public int Receive(byte[] buffer)
    {
        var deadline = Environment.TickCount64 + (long)ReceiveTimeout.TotalMilliseconds;
        lock (_gate)
        {
            while (true)
            {
                if (_link is { } link)
                {
                    if (link.Datagrams.TryDequeue(out var datagram))
                    {
                        datagram.CopyTo(buffer, 0);
                        return datagram.Length;
                    }
                    if (link.Closed)
                        throw new WebSocketException(WebSocketError.ConnectionClosedPrematurely, link.Error);
                }
                var remaining = deadline - Environment.TickCount64;
                if (remaining <= 0 || _disposed) return 0;
                Monitor.Wait(_gate, (int)remaining);
            }
        }
    }

    /// <summary>Send one datagram as a single binary message. Thread-safe.</summary>
    public void Send(byte[] data, int length) =>
        SendFrame(CurrentLink(), new ArraySegment<byte>(data, 0, length), WebSocketMessageType.Binary);

    /// <summary>
    /// Ask the bridge to re-point its UDP leg to <paramref name="addr"/>
    /// ("host:port") over the control channel, keeping the WebSocket up.
    /// Waits for the ack; everything the old node sent before it is dropped.
    /// Returns false on nack or timeout.
    /// </summary>
    public bool Repoint(string addr)
    {
        var link = CurrentLink();
        lock (_gate)
        {
            link.RepointAddr = addr;
            link.RepointOk = null;
        }
        var json = JsonSerializer.Serialize(new Dictionary<string, string>
        {
            ["type"] = "tez:repoint",
            ["addr"] = addr,
        });
        SendFrame(link, Encoding.UTF8.GetBytes(json), WebSocketMessageType.Text);

        var deadline = Environment.TickCount64 + RepointAckTimeoutMs;
        lock (_gate)
        {
            while (link.RepointOk == null && !link.Closed && !_disposed)
            {
                var remaining = deadline - Environment.TickCount64;
                if (remaining <= 0) break;
                Monitor.Wait(_gate, (int)remaining);
            }
            link.RepointAddr = null;
            return link.RepointOk == true;
        }
    }

    /// <summary>Close the tunnel.</summary>
    public void Dispose()
    {
        Link? link;
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            link = _link;
            _link = null;
            Monitor.PulseAll(_gate);
        }
        _dialCts.Cancel();
        if (link is null) return;
        try
        {
            if (link.Socket.State == WebSocketState.Open)
            {
                using var cts = new CancellationTokenSource(1000);
                link.Socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "client closed", cts.Token)
                    .GetAwaiter().GetResult();
            }
        }
        catch
        {
            // Tearing down a possibly-faulted socket must not throw.
        }
        link.Socket.Dispose();
    }

    // ── Internals ───────────────────────────────────────────────────────

    Link CurrentLink()
    {
        lock (_gate)
            return _link ?? throw new ObjectDisposedException(nameof(TezWebSocketTransport), "The tunnel is not open.");
    }

    void SendFrame(Link link, ArraySegment<byte> frame, WebSocketMessageType type)
    {
        _sendLock.Wait();
        try
        {
            using var cts = new CancellationTokenSource(SendTimeoutMs);
            link.Socket.SendAsync(frame, type, endOfMessage: true, cts.Token).GetAwaiter().GetResult();
        }
        catch (OperationCanceledException e)
        {
            throw new WebSocketException("Send timed out", e); // the socket is aborted now
        }
        finally
        {
            _sendLock.Release();
        }
    }

    async Task ReadLoop(Link link)
    {
        var buf = new byte[MaxDatagram];
        try
        {
            while (true)
            {
                int total = 0;
                bool oversized = false;
                ValueWebSocketReceiveResult res;
                do
                {
                    // A full buffer with more to come: read the rest and drop it all.
                    if (total == buf.Length) { oversized = true; total = 0; }
                    res = await link.Socket.ReceiveAsync(buf.AsMemory(total), CancellationToken.None).ConfigureAwait(false);
                    if (res.MessageType == WebSocketMessageType.Close) return;
                    total += res.Count;
                } while (!res.EndOfMessage);

                if (oversized || total == 0) continue;
                if (res.MessageType == WebSocketMessageType.Text)
                    OnControl(link, Encoding.UTF8.GetString(buf, 0, total));
                else
                    OnDatagram(link, buf.AsSpan(0, total).ToArray());
            }
        }
        catch (Exception e)
        {
            lock (_gate) link.Error = e;
        }
        finally
        {
            lock (_gate)
            {
                link.Closed = true;
                Monitor.PulseAll(_gate);
            }
        }
    }

    void OnDatagram(Link link, byte[] datagram)
    {
        lock (_gate)
        {
            // Datagram semantics: a reader that stalls loses the oldest.
            if (link.Datagrams.Count >= MaxQueuedDatagrams) link.Datagrams.Dequeue();
            link.Datagrams.Enqueue(datagram);
            Monitor.PulseAll(_gate);
        }
    }

    void OnControl(Link link, string json)
    {
        if (!TryReadAck(json, out var addr, out var ok, out var error)) return;
        lock (_gate)
        {
            LastRepointError = error;
            if (link.RepointAddr == null || (addr != null && addr != link.RepointAddr)) return;
            link.RepointOk = ok;
            if (ok) link.Datagrams.Clear(); // leftovers of the old node
            Monitor.PulseAll(_gate);
        }
    }

    static bool TryReadAck(string json, out string? addr, out bool ok, out string? error)
    {
        addr = null;
        ok = false;
        error = null;
        try
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object || String(root, "type") != "tez:repoint") return false;
            addr = String(root, "addr");
            ok = root.TryGetProperty("ok", out var okEl) && okEl.ValueKind == JsonValueKind.True;
            error = String(root, "error");
            return true;
        }
        catch (JsonException)
        {
            return false;
        }

        static string? String(JsonElement obj, string name) =>
            obj.TryGetProperty(name, out var el) && el.ValueKind == JsonValueKind.String ? el.GetString() : null;
    }
}
