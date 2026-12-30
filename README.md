# OpenFlux

**Русский** | [English](README.en.md)

Форк [p1neappleXpress/OpenFlux](https://github.com/p1neappleXpress/OpenFlux) ([wlruscfd/openflux-server](https://github.com/wlruscfd/openflux-server)): IPv4 TCP/UDP-туннель с подключаемыми транспортами (нативные на Go и подписанный JS-движок `goja`), батчированным `zstd`-кодеком (с fallback на `legacy`) и двумя серверными бэкендами выхода (`l3` raw SNAT/DNAT и `l4` gVisor proxy).

В одном репозитории собраны **три программы** и мобильные фасады:

- **CLI-клиент и автономный exit (`openflux`, корень модуля `.`)** — локальный SOCKS5 / HTTP-прокси, системный `tun` (`utun` на macOS, Wintun на Windows), клиент PHP-режима `--mode=stream` и SSH-мастер `--node-wizard`.
- **Управляемый выходной узел (`./cmd/openflux-node`, бинарник `openflux-node` / `universal-bypass-tool`)** — обслуживает множество ключей панели (`--managed`) с непересекающимися диапазонами портов (`--port-range-size`) и механизмом автообновления (`selfupdate/`).
- **Панель управления (`./controlplane`, отдельный Go-модуль `./cmd/controlplane`)** — выдача и отзыв ключей, учёт трафика по нодам в PostgreSQL и веб-панель (`controlplane/web`).
- **Мобильные мосты:** `bridge/` (Android `openflux.aar` через `./build_android_aar.sh`) и `mobile/ios/` (статическая C-библиотека `liboflux.a` через `./build_ios.sh`).

> Примечание: проект некоммерческий, распространяется «как есть» под GPLv3. Форки и производные сборки используются на ответственность их владельцев; автор не поощряет нарушение правил сторонних сервисов.

## Место в OpenFlux и клиенты

| Назначение | Репозиторий / путь | Примечание |
| --- | --- | --- |
| Android-клиент | [wlruscfd/openflux-app](https://github.com/wlruscfd/openflux-app) | Основной клиент (Kotlin/Compose, привязан к `bridge/`) |
| ПК-выход Windows / Linux | [wlruscfd/openflux-relay](https://github.com/wlruscfd/openflux-relay) | Автономный exit и WPF-интерфейс (срез ядра без root) |
| Установка панели и ноды на VPS | [wlruscfd/openflux-deploy](https://github.com/wlruscfd/openflux-deploy) | Скрипты `install.sh`, `easy-install.sh`, `uninstall.sh` |
| Подписанные JS-транспорты | [wlruscfd/openflux-transports](https://github.com/wlruscfd/openflux-transports) | Каталог `catalog.json` и `.flux`-модули |
| Модуль AntiNet | [wlruscfd/openflux-antinet-module](https://github.com/wlruscfd/openflux-antinet-module) | Helper-модуль OpenFlux для AntiNet |
| iOS и альтернативные клиенты | [ios-app](ios-app/README.md) · [mobile/ios](mobile/) · [OpenFluxDesktop](https://github.com/p1neappleXpress/OpenFluxDesktop) · [OpenFluxAndroid](https://github.com/p1neappleXpress/OpenFluxAndroid) | C-библиотека ядра iOS, апстримные клиенты, идеи [OpenFlux-Android](https://github.com/damnurmum/OpenFlux-Android) |

## Быстрый старт (CLI)

По умолчанию используется транспорт **`dion`** (актуальный список и правила — в [docs/transports.md](docs/transports.md); устаревшие `yandex`, `vyandex`/`volga`, `yandex_multistream`, `boards`, `oneme`/`max`, `direct` удалены):

```bash
go mod tidy
go build -o openflux .

# Автономная выходная нода (L4 gVisor, без root, любая ОС)
./openflux --role=exit --mode=l4 --transport=dion --url="DION_EVENT_LINK"

# Клиент с локальным SOCKS5 (127.0.0.1:1080)
./openflux --role=client --inbound=socks5 --transport=dion --url="DION_EVENT_LINK"
```

## Сборка и проверка

```bash
# CLI (.), управляемый узел (./cmd/openflux-node) и панель (controlplane)
go build -o openflux .
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -tags exitnode -ldflags="-s -w" -trimpath -o openflux-node ./cmd/openflux-node
(cd controlplane && go build -o controlplane ./cmd/controlplane)

# Полная сборка бинарников узла и панели в ./dist
sh deploy/build-binaries.sh

# Мобильные артефакты (Android AAR и iOS C-библиотека)
./build_android_aar.sh ../app/app/libs
./build_ios.sh

# Тесты ядра и controlplane (отдельные Go-модули проверяются внутри своих папок)
go build ./... && go test ./transport/... ./tunnel/... ./nodeagent/...
(cd controlplane && go build ./... && go test ./...)
```

## Карта папок

| Путь | Назначение |
| --- | --- |
| `main.go`, `conf.go`, `share_cli.go`, `node_wizard.go` | CLI, разбор `.conf`, `openflux://`, `--node-wizard` и `--inspect-script` |
| `cmd/openflux-node/`, `nodeagent/`, `selfupdate/` | Управляемый выходной узел панели и автообновление |
| `controlplane/`, `deployssh/`, `deploy/` | Control plane, веб-панель SvelteKit, SSH-раскатка и `node-install.sh` / `phpbox` |
| `transport/`, `tunnel/`, `gateway/` | Транспорты (в т.ч. JS `goja`), клиент/exit стек (`l3`/`l4`) и шлюз `gateway` |
| `bridge/`, `mobile/`, `ios-app/` | Фасад Android (`gomobile`), iOS C-мост (`mobile/ios`) и XcodeGen-прототип |
| `provision/`, `share/`, `socks5/`, `streamproxy/`, `netbind/` | SSH/FTP развёртывание, коды ссылок `openflux://`, SOCKS5/HTTP и защита сокетов |
| `docs/` | Техническая документация и спецификации |

## Документация в `docs/`

- [docs/architecture.md](docs/architecture.md) — пути пакетов, `l3` vs `l4`, клиентские inbound'ы, ограничения UDP и TODO
- [docs/transports.md](docs/transports.md) — единственный перечень активных/удалённых транспортов, кодеки и капча
- [docs/scripted-transports.md](docs/scripted-transports.md) — движок `transport/script` (`goja`), подпись `.flux`, API 1/2
- [docs/sessions.md](docs/sessions.md) — многотранспортные сессии, `.conf`, `--negotiate` и AES-256-GCM
- [docs/links.md](docs/links.md) и [PROTOCOL_NEGOTIATION.md](PROTOCOL_NEGOTIATION.md) — ссылки `openflux://` и формат кадра
- [docs/node-provisioning.md](docs/node-provisioning.md) и [docs/phpbox.md](docs/phpbox.md) — SSH-мастер `--node-wizard` и PHP-выход (`--mode=stream`)
- [docs/cli-reference.md](docs/cli-reference.md), [docs/logging.md](docs/logging.md), [docs/building-and-releases.md](docs/building-and-releases.md), [docs/CONNECT.ru.md](docs/CONNECT.ru.md)

Отдельные подпроекты: [controlplane/README.md](controlplane/README.md) · [controlplane/web/README.md](controlplane/web/README.md) · [deploy/phpbox/README.md](deploy/phpbox/README.md) · [ios-app/README.md](ios-app/README.md).

## Известные ограничения

- **`l3` выход работает только на Linux (с `root`/`CAP_NET_RAW`)** и требует правила подавления исходящих RST ядра; на Windows и macOS используйте `--mode=l4` (`tunnel/windivert/` к L3 ещё не подключён).
- **Управляемый режим (`--managed`):** принимается только бинарником из `./cmd/openflux-node`, а не корневым CLI `./openflux`.
- **UDP и IPv6:** туннель и `gateway` работают только по IPv4; PMTU зависит от прохождения ICMP.
- Подробности релизов и отличий форка — в [CHANGELOG.md](CHANGELOG.md).

## Лицензия

GNU General Public License v3.0 or later. Полный текст — в [LICENSE](LICENSE), авторы и сторонние лицензии — в [COPYRIGHT](COPYRIGHT) и [NOTICE](NOTICE).
