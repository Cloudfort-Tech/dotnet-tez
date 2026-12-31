using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using Cloudfort.Tez.Transports;

namespace TezSDK.Tests;

public class WebSocketTransportTests : IDisposable
{
    readonly HttpListener _listener = new();
    readonly TezWebSocketTransport _transport;
    readonly WebSocket _server;

    public WebSocketTransportTests()
    {
        var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        int port = ((IPEndPoint)probe.LocalEndpoint).Port;
        probe.Stop();
        _listener.Prefixes.Add($"http://127.0.0.1:{port}/");
        _listener.Start();
        var accept = Task.Run(async () => (await (await _listener.GetContextAsync()).AcceptWebSocketAsync(null)).WebSocket);
        _transport = new TezWebSocketTransport($"ws://127.0.0.1:{port}/") { ReceiveTimeout = TimeSpan.FromMilliseconds(20) };
        _transport.Open("ignored", 1);
        _server = accept.GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        _transport.Dispose();
        _server.Dispose();
        _listener.Close();
    }

    Task Send(byte[] data, WebSocketMessageType type = WebSocketMessageType.Binary) =>
        _server.SendAsync(data, type, true, CancellationToken.None);

    int ReceiveSoon(byte[] buffer)
    {
        int n = 0;
        SpinWait.SpinUntil(() => (n = _transport.Receive(buffer)) > 0, 5000);
        return n;
    }

    [Fact]
    public async Task Tunnel_survives_idle_receive_timeouts()
    {
        var buf = new byte[TezWebSocketTransport.MaxDatagram];
        for (int i = 0; i < 5; i++) Assert.Equal(0, _transport.Receive(buf));

        await Send([1, 2, 3]);
        Assert.Equal(3, ReceiveSoon(buf));

        _transport.Send([4, 5], 2);
        var got = await _server.ReceiveAsync(new byte[16], CancellationToken.None);
        Assert.Equal(2, got.Count);
    }

    [Fact]
    public async Task Snapshot_of_a_large_room_arrives_whole()
    {
        var buf = new byte[TezWebSocketTransport.MaxDatagram];
        await Send(new byte[3633]); // 64 players
        Assert.Equal(3633, ReceiveSoon(buf));
    }

    [Fact]
    public async Task Oversized_message_is_dropped_whole()
    {
        var buf = new byte[TezWebSocketTransport.MaxDatagram];
        await Send(new byte[TezWebSocketTransport.MaxDatagram + 1]);
        await Send([9]);
        Assert.Equal(1, ReceiveSoon(buf));
        Assert.Equal(9, buf[0]);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Repoint_reports_the_bridge_answer(bool ok)
    {
        await Send([1]); // from the old node, ahead of the ack
        var repoint = Task.Run(() => _transport.Repoint("10.0.0.1:9000"));
        await _server.ReceiveAsync(new byte[256], CancellationToken.None);
        var ack = $$"""{"type":"tez:repoint","addr":"10.0.0.1:9000","ok":{{(ok ? "true" : "false")}},"error":"forbidden"}""";
        await Send(Encoding.UTF8.GetBytes(ack), WebSocketMessageType.Text);
        Assert.Equal(ok, await repoint);
        Assert.Equal("forbidden", _transport.LastRepointError);
        // Only a successful move makes the old node's datagrams stale.
        Assert.Equal(ok ? 0 : 1, _transport.Receive(new byte[16]));
    }

    [Fact]
    public async Task Closed_tunnel_throws_so_the_client_can_redial()
    {
        await _server.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "", CancellationToken.None);
        await Assert.ThrowsAsync<WebSocketException>(() => Task.Run(() =>
        {
            for (int i = 0; i < 200; i++) _transport.Receive(new byte[16]);
        }));
    }
}
