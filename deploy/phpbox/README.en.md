# phpbox — stream-mux exit on plain PHP hosting

[Русский](README.md) | **English**

A compact PHP exit (`phpbox.php`, `cupsexit.php`, `mailruexit.php`) turning shared PHP hosting (no VPS, no root, no daemon) into a limited OpenFlux exit for `--mode=stream` clients (`transport/phpbox`). Designed for reconnect-tolerant TCP `:80`/`:443` traffic (Telegram MTProto, short HTTPS) rather than general full-tunnel VPN use. Short overview in [docs/phpbox.md](../../docs/phpbox.md).

## How it works

- **`phpbox.php`:** bypasses HTTP request buffering by splitting full-duplex traffic across `GET ?r=down` (`stream_select()` long-poll holding outbound sockets) and `POST ?r=up` (appending `OPEN`/`DATA`/`CLOSE` frames).
- **`cupsexit.php` & `mailruexit.php`:** share `lib/` (`mux.php`, `ws.php`, `util.php`, `node.php`, `ui.php`, `page.html`) and meet the client inside a `cupsonline` room or `mailru` document when the client cannot reach the PHP host directly.
- **Framing & flow control:** `type(1) | stream_id(4 BE) | len(4 BE) | payload`; advertising `\0fc` in `OPEN` / `OPEN_OK` enables per-stream (`256 KB`) and global (`512 KB`) sliding-window acks (`ACK` frame `6`) so bulk transfers do not starve new TLS handshakes.

## Quick start, build, and tests

```bash
# Assemble phpbox_bundle/ (compiles WebAssembly openflux:// parser + writes config.php)
./deploy/phpbox/build-bundle.sh       # set NO_WASM=1 to skip building share.wasm.gz

# Offline PHP self-tests
php deploy/phpbox/test/mux_test.php
php deploy/phpbox/cupsexit.php selftest
php deploy/phpbox/mailruexit.php selftest
deploy/phpbox/test/node_test.sh
```

Automated FTP/FTPS deployment is wired into `provision/phphost` (`--node-wizard` `php.*` methods and mobile "Without server" setup). Authentication uses `PHPBOX_TOKEN`.

## The page (v0.3)

Opening the exit URL in a browser renders a live status UI (run counter, remaining runtime, active streams, byte totals, `info`/`debug` logs, Start/Stop, and client-side WebAssembly `openflux://` parsing + QR). Heartbeat locking lets subsequent browser opens or pingers attach safely (`already running`); `curl`/pingers and `&a=run` / `&headless=1` execute directly (`a=status`, `a=log`, `a=stop` return JSON).

## Keeping the tunnel up (chain mode, v0.4)

On free hosts with short request/CPU caps (`RUN_CAP`), `&chain=1` (default) spawns generation `N+1` at `cap - 60 s` (cap `240 s`), hands new streams over atomically via `mkdir` markers, and drains `N` cleanly. Stopping via UI or `&a=stop` halts the chain cleanly; remaining streams cut with `CLOSE` on final exit and the client reconnects.

## Client logs and query tuning

- **Client (`--mode=stream`):** `-d` logs mux frames (`OPEN`/`DATA`/`CLOSE`), `-dd` logs lifecycle events, `-ddd` hexdumps payloads; server logs redact hostnames (`*:443`) unless `&sensitive=1`.
- **Query parameters:** `&cap=` (`30-900` s), `&chunk=` (`2048-262144`, default `65536`), `&win=` (flow-control window, `0` disables), `&idle=` (idle stream close timeout), `&sensitive=1`, `&chain=1`.

## Layout and limitations

- **TCP `:80`/`:443` only** — private/loopback targets and other ports are rejected.
- **v0 unencrypted frames:** application TLS/MTProto still protects payloads, while the PHP host observes destination hosts unless wrapped in core encryption.
- `lib/` and `assets/share.wasm.gz` are embedded via `embed.go` for `provision/phphost` FTP upload.
