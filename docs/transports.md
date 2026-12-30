# Transports

A transport is the carrier that moves tunnel traffic between client and
exit. OpenFlux ships several native (Go) transports, plus a scripted
engine for writing more without touching Go at all - see
[scripted-transports.md](scripted-transports.md).

The default transport type is `dion`. The old `yandex`, `vyandex`/`volga`,
`yandex_multistream`, `boards`, `oneme`/`max` and `direct` transports were
removed; empty, unknown or removed type names are rejected explicitly. Their
old `openflux://` links and controlplane keys are rejected or disabled by the
controlplane migration and cannot be enabled again.

## Native transports

DION and Kontur.Talk use the batched codec on Android and managed nodes. Update both ends together. Both use guest access and conference chat. Use a private test room and avoid sensitive traffic. The optional OpenFlux E2E setting is unavailable for these two transports.


| Type | Carrier | Notes |
|------|---------|-------|
| `dion` | DION WebRTC DataChannel | Default. Use an event link; chat carries signaling only. Traffic requires an open DataChannel.  |
| `telemost` | Yandex Telemost (WebRTC video via the SFU) | Pass a dedicated conference link. Start the exit first and wait for its publisher to become ready. Five lanes by default (`OPENFLUX_TELEMOST_LANES=N\|auto`, `OPENFLUX_TELEMOST_MAX_LANES`). Active and idle rates default to 30 fps (`TELEMOST_FPS`, `TELEMOST_IDLE_FPS`). An interrupted lane rejoins with a fresh session. Allow time for media subscriptions to recover. No end-to-end encryption layer yet. |
| `ktalk` | Kontur.Talk | Use a guest-enabled room at `https://<tenant>.ktalk.ru/<room>`. The native transport uses the conference group chat. Use a dedicated room. |
| `mailru` | Mail.ru Docs (WebSocket) | Accepts a bare weblink (`AbCdEfGh1/IjKlMnOp2`) or a full `https://cloud.mail.ru/public/...` URL. |
| `cupsonline` | Cups.online (Centrifugo rooms) | The exit prints a base64 room list; pass it to the client via `--url`, or use it as a key's doc URL. Meant for self-hosting: a room carries roughly 50-100 KB/s, and cups.online refuses new rooms from an address that creates many (HTTP 403), so create the list once and reuse it (`OPENFLUX_CUPS_ROOMS` sets how many rooms). |
| `avito` | code.avito.ru (ShareDB rooms) | The exit creates the rooms with an Avito account: the cookies attached to the key in the panel (Keys, transport `avito`, which explains how to get them), or the node-wide `NODEAGENT_AVITO_COOKIES` / `NODEAGENT_AVITO_COOKIES_FILE` as a fallback. The exit reports the base64 room list as the key's doc URL. Rooms per key shrink as the node serves more avito keys (16 rooms in total are shared out, at most 4 per direction and key). Room creation and connects follow `OPENFLUX_HOST_RATE` (default `code.avito.ru=4` per second). |
| `mts` | MTS Link Boards (WebSocket) | Pass an MTS Link board share link. |
| `bitrix`, `bitrix-call`, `pruffme` | Signed script packages | Installed/managed through the panel or node package store; links are passed as the key's URL. |
| `script` | Signed JS (goja) transport | Sessions only (needs `--encryption-key-file`); see [scripted-transports.md](scripted-transports.md). |

```bash
# DION (default)
./openflux --role=exit --mode=l3 --transport=dion --url="DION_EVENT_LINK" --debug

# Yandex Telemost (WebRTC video via SFU)
./openflux --role=exit --mode=l3 --transport=telemost --url="TELEMOST_ROOM_LINK" --debug

# Kontur.Talk
./openflux --role=exit --mode=l3 --transport=ktalk --url="KTALK_ROOM_LINK" --debug

# Cups.online (Centrifugo rooms)
./openflux --role=exit --mode=l3 --transport=cupsonline --debug
# prints a base64 room list; pass it to the client via --url

# Mail.ru Docs (WS)
./openflux --role=exit --mode=l3 --transport=mailru \
    --url="YOUR_MAILRU_PUBLIC_LINK" --debug
```

## Codec

By default every transport uses the batched + zstd codec
(`transport/batched.go` + `transport/framing.go`): it coalesces many tunnel
packets into a single transport message, for fewer channel messages and
higher throughput. `--codec=legacy` reverts to the old per-packet LZ4 codec
(for A/B comparison against older clients):

```bash
./openflux --role=client --codec=legacy ...
```

Batched and legacy codecs are wire-incompatible as a *requirement* - but a
peer running the Session (see [sessions.md](sessions.md)) decodes either
one it receives and follows what the other side actually sends, so
`--codec` there is a preference, not a hard requirement.

## Captchas

- Scripted/native carriers that raise a captcha report it through
  `transport.ErrorNotifier`; with `--ipc-socket=PATH` the core asks the app
  (`CookiesRequest`), the app opens the page in a browser view and answers
  with the cookies (`CookiesOffer`); the transport applies them and
  reconnects.
- An exit that reports a check to the client sends a control message over
  any transport that still works. The client passes it to the app as a
  `CookiesRequest` with `remote: true` and `proxy`: a local HTTP proxy whose
  connections leave through the tunnel and the exit, so the check is passed
  from the exit's address. The app answers with `remote: true` and the exit
  applies the cookies. The proxy's TCP stack shares the tunnel address and uses
  local ports 12000-12999.
- Cookies are persisted in `--cookie-store` (default
  `./cookies-<transport>.json`) and reused after restarts. Under systemd with
  `ProtectSystem=strict`, point it at a writable directory.
- A scripted transport reaches the same pipeline via `raise("captchaRequired", ...)`
  / `raise("needsSetup", ...)` - see [scripted-transports.md](scripted-transports.md).

Wire-level details of how a captcha/login signal rides the Session's control
channel: [../PROTOCOL_NEGOTIATION.md](../PROTOCOL_NEGOTIATION.md).

## Implementing a native transport

Implement the `Transport` interface from `transport/transport.go` and
register your transport in `transport/registry/registry.go` (sessions,
`--transports`) and in the `--transport` switch in `main.go`
(single-transport mode); see `transport/mailru/` for a complete example.
The batched codec (`BatchedTransport`) wraps any transport, so a new backend
gets batching for free. To take part in captcha handling, also implement
`transport.ErrorNotifier` and `transport.CookieExchanger`.

If a native Go implementation is more than you need - no new wire format,
just moving bytes over an HTTP/WebSocket API - writing a
[scripted transport](scripted-transports.md) instead needs no Go toolchain
and no rebuild of the core or the apps to ship.
