# Building and releases

## Build

```bash
go mod tidy
go build -o openflux .
```

Cross-build the standalone Linux exit node (`amd64`), stripped:

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w" -trimpath -o openflux-linux .
```

For the managed control-plane exit node and panel binaries (`./cmd/openflux-node`
and `controlplane/cmd/controlplane`):

```bash
sh deploy/build-binaries.sh
```

A slimmer standalone exit binary builds with `-tags exitnode`. Note that `--managed`
is accepted only by `./cmd/openflux-node`, never by root `./openflux`.

## Requirements

1. **Go** - see `go.mod` for the exact version (`controlplane/` has its own `go.mod`).
2. **Android NDK r27+** - to build the Android client libraries (`build_android.sh`, `build_android_aar.sh`).
3. **Xcode 26.6+** - to build the iOS client library and IPA (`build_ios.sh`, `build_ios_app.sh`).
4. **A Linux VPS / VDS** for a VPS-hosted exit node. The `l3` backend
   requires root; `l4` works without. (Not needed for the no-VPS PHP exit -
   see [phpbox.md](phpbox.md).)

## Tests

Run Go builds and tests locally from the repository root (and separately in sub-modules):

```bash
go build ./... && go test ./transport/... ./tunnel/... ./nodeagent/...
(cd controlplane && go build ./... && go test ./...)
(cd mobile && go test ./...)
```

An isolated Linux raw-socket/UDP/ICMP test lives in `tunnel/l3` (uses a Linux network namespace); `provision/integration_test.go` exercises `deploy/node-install.sh` when opt-in Docker/VDS env vars are set.

## Managed node releases (`deploy/publish-node-release.py`)

Managed exit nodes follow the signed rolling `node-stable` release (`node-update.json` + `.sig`, verified against the key pinned in `selfupdate/selfupdate.go`):

```bash
python deploy/publish-node-release.py <version> "<notes>" --key /path/to/update_ed25519.key
```

Cross-compiles `./cmd/openflux-node` (`linux/amd64`, `linux/arm64`) with `selfupdate.Version` stamped cleanly, signs `node-update.json`, and uploads assets to GitHub release `node-stable` (`--dry-run` builds and signs locally without publishing). Upstream [node-provisioning.md](node-provisioning.md) SSH-wizard channels (`deploy/node-install.sh`) pin hashes directly in `provision/pin.go`.

## Script transport signing keys

Shipping a new or updated scripted transport (`transport/script/js/*.js` or `openflux-transports`)
uses `cmd/scriptsign`, `cmd/scripttest`, and `cmd/scriptbundle` - see
[scripted-transports.md](scripted-transports.md#dev-tools-transportscriptcmd).
