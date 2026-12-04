# Tez — Realtime Multiplayer SDK for .NET

Pure managed C# client for the Tez realtime engine (rooms, snapshots,
reliable relay, structured data, channels). No native dependencies —
works on any .NET runtime platform, including Unity (as a library),
console peers, and MAUI/mobile apps.

## Install

Available on NuGet as [`TezSDK`](https://www.nuget.org/packages/TezSDK):

```sh
dotnet add package TezSDK
```

## Quick start

```csharp
using TezSDK;

var cfg = new TezConfig();
var client = TezClient.Connect("tez.cloudfort.ir:9000", cfg, room: "arena-1");

client.OnEvent = e => switch (e)
{
    case ClientEvent.Connected c => Console.WriteLine($"peer {c.PeerId}"),
    case ClientEvent.Game { Event: GameEvent.Joined j } => Console.WriteLine($"+{j.Peer}"),
    _ => { }
};

client.SendInput(vx: 2f, vy: 0f, facing: 0f);
```

## UDP ↔ TCP protocol switch

One config field moves the realtime transport between raw UDP and a
WebSocket tunnel (TCP) through a TezBridge — the wire protocol is
identical on both legs:

```csharp
var cfg = new TezConfig {
    Protocol = TezProtocol.Udp,        // default: raw datagrams on host:port
    // Protocol = TezProtocol.WebSocket,   // TCP tunnel via TezBridge
    // WsUrl     = "wss://tez.cloudfort.ir/tez",
};
var client = TezClient.Connect("tez.cloudfort.ir:9000", cfg, room: "arena-1");
```

- `TezProtocol.Udp` — fastest; needs UDP reachability to the engine
  (production bind `9000`).
- `TezProtocol.WebSocket` — tunnels one binary WebSocket message per raw
  Tez datagram via `TezBridge`; use on restrictive networks, and it is
  the only option where raw sockets are blocked. `RoomRedirect` hops are
  followed through the tunnel's `tez:repoint` control channel.

A fully custom transport can be injected through the
`TezClient.Connect(addr, ITezTransport, ...)` overload.

Swap platforms freely: the JS/TS, Unity, Unreal and PHP SDKs all speak
the same protocol and honor the same tunnel contract.

## Layout

- `TezSDK/` — the library (`ITezTransport`, UDP + WebSocket transports,
  driver, wire codec, events)
- `TezApp/` — sample MAUI app

## Security notes

Mint handshake tokens server-side in production (HMAC-SHA256, 48 bytes);
never embed auth keys in shipped clients.
