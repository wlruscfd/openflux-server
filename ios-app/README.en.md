# OpenFlux iOS

[Русский](README.md) | **English**

The `ios-app/` directory pairs the iOS Go static library from [openflux-server](https://github.com/wlruscfd/openflux-server) with a reference XcodeGen SwiftUI wrapper:

1. **Go C core (`mobile/ios` → `liboflux.a` and `liboflux.h`):** built with [`build_ios.sh`](../build_ios.sh) (`-buildmode=c-archive -tags ios`, arm64) on top of package [`mobile/`](../mobile/) — the exact same Session state machine, KDF context, codec fallback, and `openflux://` handling used across Android and CLI. Supports current core transports (`dion` default).
2. **SwiftUI sample & `NEPacketTunnelProvider` (`OpenFlux/` + `OpenFluxTunnel/`, XcodeGen):** reference app project and TestFlight export pipeline (see [DISTRIBUTION.ru.md](DISTRIBUTION.ru.md) in Russian).

## Quick start and build

On macOS with Xcode and `xcodegen` from the `server` repository root:

```bash
# 1. Build Go static C library only -> output/ios/liboflux.a (+ liboflux.h)
./build_ios.sh

# 2. Full pipeline: liboflux.a -> xcodegen generate -> archive -> ios-app/build/export/OpenFlux.ipa
./build_ios_app.sh
```

## Key Go C-bridge exports (`liboflux.h`)

- **Client & tunnel entry points:** `OpenFluxSetEncryption`, `OpenFluxSetCodec`, `OpenFluxStartClient`, `OpenFluxStartPacketTunnel`, `OpenFluxStartSession`, `OpenFluxStartSessionPacketTunnel`, `OpenFluxStartStreamClient`, `OpenFluxStartStreamPacketTunnel`.
- **`openflux://` links:** `OpenFluxShareDecode` (`{"config","context","session"}`) and `OpenFluxShareEncode` (`{"link","config","context"}`) — parsed and formatted solely in Go with structured `share.Code*` errors.
- **Packet tunnel, DoT & captcha:** `OpenFluxTunWritePacket`/`OpenFluxTunReadPacket`, `OpenFluxSetTunnelUDP`, `OpenFluxSetGeositeDirect`, `OpenFluxDrainDirectIPs`, `OpenFluxCaptchaPending` / `OpenFluxRemoteCaptchaPending`, `OpenFluxApplyCaptchaCookies` / `OpenFluxOfferCaptchaCookies`, `OpenFluxSetDoTResolver`, `OpenFluxReadLog` (free returned strings with `OpenFluxFreeString`).

## Layout (`ios-app/`)

| Path | Purpose |
| --- | --- |
| `project.yml` | XcodeGen definition (`OpenFlux` + `OpenFluxTunnel` targets, iOS 15.0) |
| `OpenFlux/`, `OpenFluxTunnel/` | SwiftUI views, `VPNController`, `TunnelController`, and `PacketTunnelProvider` |
| `Lib/liboflux.a`, `Lib/liboflux.h` | Prebuilt Go static archive and generated C header |
| `ExportOptions.plist`, `DISTRIBUTION.ru.md` | App Store export settings and TestFlight upload notes (Russian) |

## Limitations

- **Bundled SwiftUI stub (`ContentView.swift` / `TunnelController.swift`):** the sample Swift UI still hardcodes legacy `yandex` / `oneme` picker cases removed from the Go core; downstream apps should drive `liboflux.a` directly with current transports (`dion`, etc.) or update the Swift enum before distributing this sample app.
- **Negotiation & UDP:** existing iOS wrappers do not expose `--negotiate` (pair with an exit without strict `--negotiate`), and non-DNS UDP on iOS stays off unless `OpenFluxSetTunnelUDP(1)` is explicitly enabled.
