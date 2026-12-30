# OpenFlux

[Русский](README.md) | **English**

Fork of [p1neappleXpress/OpenFlux](https://github.com/p1neappleXpress/OpenFlux) ([wlruscfd/openflux-server](https://github.com/wlruscfd/openflux-server)): IPv4 TCP/UDP tunnel with pluggable carriers (native Go transports plus a signed `goja` JS scripting engine), a batched + zstd codec (with `legacy` fallback), and two exit-node backends (`l3` raw SNAT/DNAT and `l4` gVisor proxy).

This repository ships **three Go programs** and mobile bridges:

- **CLI client & standalone exit (`openflux`, module root `.`)** — local SOCKS5 / HTTP proxy, system `tun` (`utun` on macOS, Wintun on Windows), PHP stream-mode client (`--mode=stream`), and SSH `--node-wizard`.
- **Managed exit node (`./cmd/openflux-node`, binary `openflux-node` / `universal-bypass-tool`)** — serves many control-plane keys (`--managed`) with disjoint outbound port ranges (`--port-range-size`) and auto-updates (`selfupdate/`).
- **Control plane (`./controlplane`, separate Go module `./cmd/controlplane`)** — key/node management, PostgreSQL usage accounting, and web dashboard (`controlplane/web`).
- **Mobile facades:** `bridge/` (Android `openflux.aar` via `./build_android_aar.sh`) and `mobile/ios/` (static C library `liboflux.a` via `./build_ios.sh`).

> Notice: non-commercial software provided as-is under GPLv3. Third-party forks and operator deployments are the responsibility of those operators; the authors do not encourage violating third-party terms of service.

## Place in OpenFlux and clients

| Role | Repository / path | Notes |
| --- | --- | --- |
| Android client | [wlruscfd/openflux-app](https://github.com/wlruscfd/openflux-app) | Primary app (Kotlin/Compose, binds `bridge/`) |
| Windows / Linux PC relay | [wlruscfd/openflux-relay](https://github.com/wlruscfd/openflux-relay) | Standalone non-root exit CLI and Windows WPF GUI |
| VPS installer | [wlruscfd/openflux-deploy](https://github.com/wlruscfd/openflux-deploy) | `install.sh`, `easy-install.sh`, `uninstall.sh` |
| Signed JS transport catalog | [wlruscfd/openflux-transports](https://github.com/wlruscfd/openflux-transports) | `catalog.json` and signed `.flux` packages |
| AntiNet module | [wlruscfd/openflux-antinet-module](https://github.com/wlruscfd/openflux-antinet-module) | OpenFlux companion helper module for AntiNet |
| iOS & upstream clients | [ios-app](ios-app/README.en.md) · [mobile/ios](mobile/) · [OpenFluxDesktop](https://github.com/p1neappleXpress/OpenFluxDesktop) · [OpenFluxAndroid](https://github.com/p1neappleXpress/OpenFluxAndroid) | iOS C core, upstream clients, ideas from [OpenFlux-Android](https://github.com/damnurmum/OpenFlux-Android) |

## Quick start (CLI)

The default transport is **`dion`** (authoritative list and rules in [docs/transports.md](docs/transports.md); obsolete `yandex`, `vyandex`/`volga`, `yandex_multistream`, `boards`, `oneme`/`max`, and `direct` were removed):

```bash
go mod tidy
go build -o openflux .

# Standalone exit node (L4 gVisor, no root required, any OS)
./openflux --role=exit --mode=l4 --transport=dion --url="DION_EVENT_LINK"

# Client SOCKS5 listener (127.0.0.1:1080)
./openflux --role=client --inbound=socks5 --transport=dion --url="DION_EVENT_LINK"
```

## Build and verification

```bash
# CLI (.), managed exit node (./cmd/openflux-node), and controlplane
go build -o openflux .
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -tags exitnode -ldflags="-s -w" -trimpath -o openflux-node ./cmd/openflux-node
(cd controlplane && go build -o controlplane ./cmd/controlplane)

# Build both managed Linux binaries into ./dist
sh deploy/build-binaries.sh

# Mobile libraries (Android AAR and iOS C static archive)
./build_android_aar.sh ../app/app/libs
./build_ios.sh

# Core & controlplane tests (separate Go modules must be tested in their subdirectories)
go build ./... && go test ./transport/... ./tunnel/... ./nodeagent/...
(cd controlplane && go build ./... && go test ./...)
```

## Layout

| Path | Purpose |
| --- | --- |
| `main.go`, `conf.go`, `share_cli.go`, `node_wizard.go` | CLI, `.conf` parser, `openflux://`, `--node-wizard`, and `--inspect-script` |
| `cmd/openflux-node/`, `nodeagent/`, `selfupdate/` | Managed multi-key exit node and auto-updater |
| `controlplane/`, `deployssh/`, `deploy/` | Control plane, SvelteKit web UI, SSH deployer, `node-install.sh` / `phpbox` |
| `transport/`, `tunnel/`, `gateway/` | Transports (native & JS `goja`), client/exit stacks (`l3`/`l4`), TUN `gateway` |
| `bridge/`, `mobile/`, `ios-app/` | Android `gomobile` facade, iOS C bridge (`mobile/ios`), XcodeGen prototype |
| `provision/`, `share/`, `socks5/`, `streamproxy/`, `netbind/` | SSH/FTP deployers, `openflux://` sharing, SOCKS5/HTTP, Windows interface binding |
| `docs/` | Technical guides and wire specs |

## Documentation in `docs/`

- [docs/architecture.md](docs/architecture.md) — packet flow, `l3` vs `l4`, client inbounds, UDP limits, TODOs
- [docs/transports.md](docs/transports.md) — single source of truth for active/removed transports, codecs, captcha exchange
- [docs/scripted-transports.md](docs/scripted-transports.md) — `transport/script` (`goja`) runtime, signing, host API 1/2
- [docs/sessions.md](docs/sessions.md) — multi-transport sessions, `.conf` format, `--negotiate`, AES-256-GCM
- [docs/links.md](docs/links.md) & [PROTOCOL_NEGOTIATION.md](PROTOCOL_NEGOTIATION.md) — `openflux://` link/QR and wire framing
- [docs/node-provisioning.md](docs/node-provisioning.md) & [docs/phpbox.md](docs/phpbox.md) — SSH `--node-wizard` and no-VPS PHP exit (`--mode=stream`)
- [docs/cli-reference.md](docs/cli-reference.md), [docs/logging.md](docs/logging.md), [docs/building-and-releases.md](docs/building-and-releases.md), [docs/CONNECT.ru.md](docs/CONNECT.ru.md)

Nested readmes: [controlplane/README.en.md](controlplane/README.en.md) · [controlplane/web/README.en.md](controlplane/web/README.en.md) · [deploy/phpbox/README.en.md](deploy/phpbox/README.en.md) · [ios-app/README.en.md](ios-app/README.en.md).

## Known limitations

- **`l3` exit works only on Linux (`root`/`CAP_NET_RAW`)** and requires dropping kernel-generated outbound TCP RSTs; use `--mode=l4` on Windows and macOS (`tunnel/windivert/` is not wired to `l3` yet).
- **Managed node flag (`--managed`):** accepted only by `./cmd/openflux-node`, never by root CLI `./openflux`.
- **UDP & IPv6:** tunnel and `gateway` are IPv4-only; PMTU feedback depends on ICMP reachability.
- See [CHANGELOG.md](CHANGELOG.md) for release notes and fork history.

## License

GNU General Public License v3.0 or later. See [LICENSE](LICENSE), [COPYRIGHT](COPYRIGHT), and [NOTICE](NOTICE).
