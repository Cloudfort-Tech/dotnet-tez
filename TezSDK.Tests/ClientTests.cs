using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using Cloudfort.Tez;
using Cloudfort.Tez.Transports;
using Msg = Cloudfort.Tez.Protocol.Message;

namespace TezSDK.Tests;

/// <summary>Scripted engine behind an in-memory transport.</summary>
sealed class FakeTransport : ITezTransport
{
    readonly BlockingCollection<byte[]> _inbox = new();
    public readonly ConcurrentQueue<string> Opened = new();
    public volatile int FailOpens;
    public volatile bool Broken;

    public void Open(string host, int port)
    {
        Opened.Enqueue($"{host}|{port}");
        if (FailOpens > 0) { FailOpens--; throw new SocketException((int)SocketError.HostNotFound); }
        Broken = false;
    }

    public int Receive(byte[] buffer)
    {
        if (Broken) throw new WebSocketException("gone");
        if (!_inbox.TryTake(out var p, 5)) return 0;
        p.CopyTo(buffer, 0);
        return p.Length;
    }

    public void Send(byte[] data, int length)
    {
        var msg = Protocol.Decode(data).Msg;
        if (msg is Msg.Hello) Inject(new Msg.Welcome(new PeerId(7), 30));
        if (msg is Msg.JoinRoom) Inject(new Msg.RoomJoined(new RoomId(1)));
    }

    public void Inject(Msg msg) => _inbox.Add(Protocol.Encode(msg, 0));
    public void Dispose() { }
}

public class ClientTests
{
    static void Until(Func<bool> condition, string what)
    {
        Assert.True(SpinWait.SpinUntil(condition, 8000), $"timed out: {what}");
    }

    static TezConfig Fast() => new() { HelloRetry = TimeSpan.FromMilliseconds(20), ReconnectMax = TimeSpan.FromMilliseconds(50) };

    [Fact]
    public void Events_go_to_the_callback_or_the_queue_never_both()
    {
        var t = new FakeTransport();
        using var c = TezClient.Connect("h:1", t, Fast(), room: "a");
        Until(() => c.IsConnected, "join");
        var seen = new ConcurrentQueue<ClientEvent>();
        c.OnEvent = seen.Enqueue; // set late: earlier events must still arrive, first
        t.Inject(new Msg.EventMsg(new GameEvent.Chat(new PeerId(9), new RoomId(1), "x")));
        Until(() => seen.Count == 3, "three events");
        Assert.IsType<ClientEvent.Connected>(seen.First());
        Assert.Empty(c.PollEvents());
    }

    [Fact]
    public void A_failed_first_open_is_reported_and_retried()
    {
        var t = new FakeTransport { FailOpens = 2 };
        using var c = TezClient.Connect("h:1", t, Fast(), room: "a");
        Until(() => c.IsConnected, "recovery");
        Assert.Contains(new ClientEvent.Disconnected(DisconnectReason.TransportError), c.PollEvents());
        Assert.Equal(3, t.Opened.Count);
    }

    [Fact]
    public void A_broken_transport_is_reopened_and_the_room_rejoined()
    {
        var t = new FakeTransport();
        using var c = TezClient.Connect("h:1", t, Fast(), room: "a");
        Until(() => c.IsConnected, "join");
        c.PollEvents();
        t.Broken = true;
        var events = new List<ClientEvent>();
        Until(() => { events.AddRange(c.PollEvents()); return events.Any(e => e is ClientEvent.RoomJoined); }, "rejoin");
        Assert.IsType<ClientEvent.Disconnected>(events[0]);
    }

    [Fact]
    public void World_can_be_enumerated_while_it_changes()
    {
        var t = new FakeTransport();
        using var c = TezClient.Connect("h:1", t, Fast(), room: "a");
        Until(() => c.IsConnected, "join");
        for (uint i = 1; i <= 2000; i++)
        {
            t.Inject(new Msg.StateDelta(new Protocol.Snapshot(i, [new Protocol.PlayerDelta(new PeerId(i), Protocol.F_POS, new Vec2(i, 0))])));
            foreach (var _ in c.World) { }
        }
        Until(() => c.World.Count == 2000, "all players");
    }

    [Theory]
    [InlineData("example.org:9000", "example.org|9000")]
    [InlineData("[::1]:9000", "::1|9000")]
    public void Address_forms(string addr, string opened)
    {
        var t = new FakeTransport();
        using var c = TezClient.Connect(addr, t);
        Until(() => !t.Opened.IsEmpty, "open");
        Assert.Equal(opened, t.Opened.First());
    }

    [Theory]
    [InlineData("nohost")]
    [InlineData("h:0")]
    [InlineData("h:99999")]
    [InlineData("::1:9000")]
    public void Bad_addresses_throw(string addr) =>
        Assert.Throws<ArgumentException>(() => TezClient.Connect(addr, new FakeTransport()));

    [Fact]
    public void Disposing_from_a_callback_does_not_hang()
    {
        var t = new FakeTransport();
        var c = TezClient.Connect("h:1", t, Fast());
        using var done = new ManualResetEventSlim();
        c.OnEvent = _ => { c.Dispose(); done.Set(); };
        Assert.True(done.Wait(1500));
    }

    [Fact]
    public void Udp_reaches_an_ipv4_server_through_localhost()
    {
        using var server = new UdpClient(new IPEndPoint(IPAddress.Loopback, 0));
        server.Client.ReceiveTimeout = 5000;
        using var c = TezClient.Connect($"localhost:{((IPEndPoint)server.Client.LocalEndPoint!).Port}");
        IPEndPoint? from = null;
        Assert.IsType<Msg.Hello>(Protocol.Decode(server.Receive(ref from)).Msg);
    }
}
