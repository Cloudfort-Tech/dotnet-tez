using Cloudfort.Tez;
using Msg = Cloudfort.Tez.Protocol.Message;

namespace TezSDK.Tests;

public class DriverTests
{
    static readonly TimeSpan Ms = TimeSpan.FromMilliseconds(1);

    static byte[] Packet(Msg msg, uint seq = 0) => Protocol.Encode(msg, seq);
    static Msg[] Sent(Step step) => step.Send.Select(p => Protocol.Decode(p).Msg).ToArray();
    static Msg.EventMsg Chat(string text) => new(new GameEvent.Chat(new PeerId(9), new RoomId(1), text));

    static Driver Online(TezConfig? cfg = null)
    {
        var d = new Driver(cfg ?? new TezConfig());
        d.Connect();
        d.Receive(Packet(new Msg.Welcome(new PeerId(7), 30)));
        return d;
    }

    static Driver InRoom(TezConfig cfg)
    {
        cfg.Room = "a";
        var d = Online(cfg);
        d.Receive(Packet(new Msg.RoomJoined(new RoomId(1)), 1));
        Assert.Equal(ClientPhase.Connected, d.Phase);
        return d;
    }

    [Fact]
    public void Reliable_messages_carry_increasing_nonzero_seqs()
    {
        var d = Online();
        Assert.Equal(1u, Protocol.Decode(d.SendChat("a")!).Seq);
        Assert.Equal(2u, Protocol.Decode(d.SendAction(1)!).Seq);
        Assert.Equal(3u, Protocol.Decode(d.SendCustom(1, [1])!).Seq);
        Assert.Equal(0u, Protocol.Decode(d.SendInput(new Vec2(1, 0), 0)!).Seq);
    }

    [Fact]
    public void Unacked_messages_are_resent_until_acked()
    {
        var d = Online(new TezConfig { RetransmitInterval = Ms });
        var chat = d.SendChat("hi")!;
        Thread.Sleep(3);
        Assert.Contains(d.Poll().Send, p => p.SequenceEqual(chat));

        d.Receive(Packet(new Msg.AckMsg(1, 1)));
        Thread.Sleep(3);
        Assert.Empty(d.Poll().Send);
    }

    [Fact]
    public void Resending_stops_after_the_retry_budget()
    {
        var d = Online(new TezConfig { RetransmitInterval = Ms, MaxRetransmits = 2 });
        d.SendChat("hi");
        int resent = 0;
        for (int i = 0; i < 6; i++) { Thread.Sleep(3); resent += d.Poll().Send.Count; }
        Assert.Equal(2, resent);
    }

    [Fact]
    public void Superseded_join_is_not_resent()
    {
        var d = Online(new TezConfig { RetransmitInterval = Ms });
        d.JoinRoom("first");
        d.JoinRoom("second");
        Thread.Sleep(3);
        var joins = Sent(d.Poll()).OfType<Msg.JoinRoom>().Select(j => j.Name);
        Assert.Equal(["second"], joins);
    }

    [Fact]
    public void Duplicate_server_packet_is_acked_but_delivered_once()
    {
        var d = Online();
        var chat = Packet(Chat("hi"), 5);
        Assert.Single(d.Receive(chat).Events);
        var again = d.Receive(chat);
        Assert.Empty(again.Events);
        Assert.IsType<Msg.AckMsg>(Assert.Single(Sent(again)));
    }

    [Fact]
    public void Full_room_ends_in_JoinFailed_and_stays_online()
    {
        var d = Online(new TezConfig { Room = "full", JoinTimeout = Ms, JoinAttempts = 2, RetransmitInterval = TimeSpan.FromHours(1) });
        Thread.Sleep(3);
        Assert.IsType<Msg.JoinRoom>(Assert.Single(Sent(d.Poll())));
        Thread.Sleep(3);
        Assert.Equal(new ClientEvent.JoinFailed("full"), Assert.Single(d.Poll().Events));
        Assert.Equal(ClientPhase.Connected, d.Phase);
    }

    [Fact]
    public void Pings_flow_while_a_join_is_pending()
    {
        var d = Online(new TezConfig { Room = "full", Heartbeat = Ms });
        Thread.Sleep(3);
        Assert.Contains(Sent(d.Poll()), m => m is Msg.PingMsg);
    }

    [Fact]
    public void Repeated_Welcome_does_not_disturb_the_session()
    {
        var d = InRoom(new TezConfig());
        var step = d.Receive(Packet(new Msg.Welcome(new PeerId(7), 30)));
        Assert.Empty(step.Events);
        Assert.Empty(step.Send);
        Assert.Equal(ClientPhase.Connected, d.Phase);
    }

    [Fact]
    public void Repeated_Welcome_does_not_reopen_the_dedupe_window()
    {
        var d = Online();
        var chat = Packet(Chat("hi"), 5);
        d.Receive(chat);
        d.Receive(Packet(new Msg.Welcome(new PeerId(7), 30)));
        Assert.Empty(d.Receive(chat).Events);
        d.Receive(Packet(new Msg.Welcome(new PeerId(8), 30)));
        Assert.Single(d.Receive(chat).Events);
    }

    [Fact]
    public void Session_of_a_late_Hello_is_taken_over_and_its_room_rejoined()
    {
        var d = Online(new TezConfig { Room = "a" });

        // The JoinRoom sent after the first Welcome is still on its way.
        var step = d.Receive(Packet(new Msg.Welcome(new PeerId(8), 30), 1));
        Assert.Equal(new ClientEvent.Connected(new PeerId(8), 30), Assert.Single(step.Events));
        Assert.DoesNotContain(Sent(step), m => m is Msg.JoinRoom);
        d.Receive(Packet(new Msg.RoomJoined(new RoomId(1)), 2));
        Assert.Equal(ClientPhase.Connected, d.Phase);

        // It was already answered: the new session is in no room.
        step = d.Receive(Packet(new Msg.Welcome(new PeerId(9), 30), 1));
        Assert.Equal(new PeerId(9), d.PeerId);
        Assert.Contains(Sent(step), m => m is Msg.JoinRoom);
        Assert.Equal(ClientPhase.Joining, d.Phase);
    }

    [Fact]
    public void Slow_links_wait_two_round_trips_before_resending()
    {
        var d = new Driver(new TezConfig { RetransmitInterval = Ms });
        d.Connect();
        d.Poll(); // Hello
        Thread.Sleep(150);
        d.Receive(Packet(new Msg.Welcome(new PeerId(7), 30)));
        d.SendChat("hi");
        Thread.Sleep(100);
        Assert.DoesNotContain(Sent(d.Poll()), m => m is Msg.ChatMsg);
        SpinWait.SpinUntil(() => Sent(d.Poll()).Any(m => m is Msg.ChatMsg), 2000);
        Assert.True(d.Phase == ClientPhase.Connected);
    }

    [Fact]
    public void Packet_too_old_for_the_bitmask_is_acked_on_its_own()
    {
        var t = new AckTracker();
        t.Observe(40);
        t.Observe(8);
        Assert.Equal((8u, 1u), t.Ack(8));
        t.Observe(9);
        Assert.Equal((40u, 0x80000001u), t.Ack(9));
    }

    [Fact]
    public void Redirect_loop_stops_at_MaxRedirects()
    {
        var d = new Driver(new TezConfig { Room = "a", MaxRedirects = 4 });
        d.Connect();
        int followed = 0;
        while (d.Phase != ClientPhase.Disconnected && followed < 20)
        {
            d.Receive(Packet(new Msg.Welcome(new PeerId(7), 30)));
            var step = d.Receive(Packet(new Msg.RoomRedirect("127.0.0.1:1")));
            if (d.Phase != ClientPhase.Redirecting)
            {
                Assert.Equal(new ClientEvent.Disconnected(DisconnectReason.RedirectLoop), Assert.Single(step.Events));
                break;
            }
            followed++;
            d.TransportReady();
        }
        Assert.Equal(4, followed);
    }

    [Fact]
    public void Late_snapshot_only_fills_fields_nothing_newer_wrote()
    {
        var d = InRoom(new TezConfig());
        var peer = new PeerId(9);
        void Snap(uint tick, Vec2? pos = null, Vec2? vel = null) => d.Receive(Packet(new Msg.StateDelta(
            new Protocol.Snapshot(tick, [new Protocol.PlayerDelta(peer,
                (byte)((pos != null ? Protocol.F_POS : 0) | (vel != null ? Protocol.F_VEL : 0)), pos, vel)]))));

        Snap(10, pos: new Vec2(10, 0));
        Snap(9, pos: new Vec2(9, 0), vel: new Vec2(1, 1));
        Assert.Equal(new Vec2(10, 0), d.World[peer].Pos);
        Assert.Equal(new Vec2(1, 1), d.World[peer].Vel);

        Snap(2000, pos: new Vec2(20, 0));
        Snap(1, pos: new Vec2(1, 0)); // the server restarted its counter
        Assert.Equal(new Vec2(1, 0), d.World[peer].Pos);
    }

    [Fact]
    public void Oversized_payloads_are_rejected_and_the_limits_fit()
    {
        var d = Online();
        Assert.NotNull(d.SendChat(new string('x', Protocol.MaxChatBytes)));
        Assert.Throws<ArgumentException>(() => d.SendChat(new string('x', Protocol.MaxChatBytes + 1)));
        Assert.NotNull(d.SendCustom(1, new byte[Protocol.MaxCustomBytes]));
        Assert.Throws<ArgumentException>(() => d.SendCustom(1, new byte[Protocol.MaxCustomBytes + 1]));
        // What the server relays must fit into one datagram as well.
        Packet(Chat(new string('x', Protocol.MaxChatBytes)));
        Packet(new Msg.EventMsg(new GameEvent.Custom(new PeerId(1), new RoomId(1), 1, new byte[Protocol.MaxCustomBytes])));
    }
}
