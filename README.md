# Tez — Realtime Multiplayer SDK for .NET

Pure managed C# client for the Tez realtime engine (rooms, snapshots,
reliable relay, custom binary events). No native dependencies — runs on
.NET 10 and later: servers, console peers, and MAUI desktop/mobile apps.
Pub/sub channels are not part of this package, and Unity has
[its own SDK](https://github.com/Cloudfort-Tech/unity-tez-realtime).

## Install

Available on NuGet as [`Cloudfort.Tez`](https://www.nuget.org/packages/Cloudfort.Tez):

```sh
dotnet add package Cloudfort.Tez
```

## Quick start

```csharp
using Cloudfort.Tez;

var cfg = new TezConfig();
var client = TezClient.Connect("tez.cloudfort.ir:9000", cfg, room: "arena-1");

client.OnEvent = e =>
{
    switch (e)
    {
        case ClientEvent.Connected c: Console.WriteLine($"peer {c.PeerId}"); break;
        case ClientEvent.Game { Event: GameEvent.Joined j }: Console.WriteLine($"+{j.Peer}"); break;
    }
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
- `TezSDK.Tests/` — unit tests (`dotnet test TezSDK.Tests`)
- `TezApp/` — sample MAUI app

## Security notes

Mint handshake tokens server-side in production (HMAC-SHA256, 48 bytes);
never embed auth keys in shipped clients.
