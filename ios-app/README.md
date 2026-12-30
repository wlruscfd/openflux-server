# OpenFlux iOS

**Русский** | [English](README.en.md)

Каталог `ios-app/` содержит два связанных компонента для iOS в [openflux-server](https://github.com/wlruscfd/openflux-server):

1. **Статическая C-библиотека Go-ядра (`mobile/ios` → `liboflux.a` и `liboflux.h`):** собирается скриптом [`build_ios.sh`](../build_ios.sh) (`-buildmode=c-archive -tags ios`, arm64) поверх общего пакета [`mobile/`](../mobile/) — того же движка сессий, KDF-контекста, кодека и `openflux://` ссылок, что используется на Android и CLI. Поддерживает актуальные транспорты ядра (по умолчанию `dion`).
2. **SwiftUI-приложение и `NEPacketTunnelProvider` (`OpenFlux/` + `OpenFluxTunnel/`, XcodeGen):** шаблонный клиент для сборки IPA/TestFlight (см. [DISTRIBUTION.ru.md](DISTRIBUTION.ru.md)).

## Быстрый старт и сборка

На macOS с Xcode и `xcodegen` из корня репозитория `server`:

```bash
# 1. Только C-библиотека ядра -> output/ios/liboflux.a (+ liboflux.h)
./build_ios.sh

# 2. Полный пайплайн: liboflux.a -> xcodegen generate -> archive -> ios-app/build/export/OpenFlux.ipa
./build_ios_app.sh
```

## Основные функции C-моста (`liboflux.h`)

- **Классический и сессионный запуск:** `OpenFluxSetEncryption`, `OpenFluxSetCodec`, `OpenFluxStartClient`, `OpenFluxStartPacketTunnel`, `OpenFluxStartSession`, `OpenFluxStartSessionPacketTunnel`, `OpenFluxStartStreamClient`, `OpenFluxStartStreamPacketTunnel`.
- **Ссылки `openflux://`:** `OpenFluxShareDecode` (`{"config","context","session"}`), `OpenFluxShareEncode` (`{"link","config","context"}`) — все разборы выполняются в Go-ядре с кодами ошибок `share.Code*`.
- **Туннель, DNS и капча:** `OpenFluxTunWritePacket`/`OpenFluxTunReadPacket`, `OpenFluxSetTunnelUDP`, `OpenFluxSetGeositeDirect`, `OpenFluxDrainDirectIPs`, `OpenFluxCaptchaPending` / `OpenFluxRemoteCaptchaPending`, `OpenFluxApplyCaptchaCookies` / `OpenFluxOfferCaptchaCookies`, `OpenFluxSetDoTResolver`, `OpenFluxReadLog` (`OpenFluxFreeString` для освобождения строк).

## Структура `ios-app/`

| Путь | Назначение |
| --- | --- |
| `project.yml` | Конфигурация XcodeGen (`OpenFlux` + `OpenFluxTunnel`, iOS 15.0) |
| `OpenFlux/`, `OpenFluxTunnel/` | Исходники SwiftUI, `VPNController`, `TunnelController` и `PacketTunnelProvider` |
| `Lib/liboflux.a`, `Lib/liboflux.h` | Собранная статическая библиотека Go-ядра |
| `ExportOptions.plist`, `DISTRIBUTION.ru.md` | Настройки экспорта App Store и инструкция загрузки в TestFlight |

## Ограничения

- **Прототип SwiftUI (`ContentView.swift` / `TunnelController.swift`):** исходники Swift-интерфейса в этом каталоге сохраняют устаревший выбор транспортов (`yandex` / `oneme`), уже вырезанных из Go-ядра — актуальным клиентам следует вызывать `mobile/ios` C-API со списком активных транспортов (`dion` и др.) или обновить enum в Swift перед сборкой.
- **Переговоры и UDP на iOS:** текущие iOS-обёртки не включают настройку `--negotiate` (используйте совместимый exit без принудительного `--negotiate`); не-DNS UDP на iOS требует явного вызова `OpenFluxSetTunnelUDP(1)`.
