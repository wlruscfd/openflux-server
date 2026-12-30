# Подключение через OpenFlux

Актуальные транспорты: `dion` (по умолчанию), `telemost`, `ktalk`, `mailru`,
`cupsonline`, `mts`, `avito`, `bitrix`, `bitrix-call`, `pruffme` и `script`.
Старые `yandex`, `vyandex`/`volga`, `boards`, `oneme`/`max` и `direct` удалены;
старые профили и ссылки с ними отклоняются.

## Быстрый путь через панель и мастера ноды

1. В панели controlplane создайте ключ с поддерживаемым транспортом (по
   умолчанию `dion`) и ссылкой на комнату/документ. Панель выдаст токен и
   deep link `openflux://import?data=...`.
2. Для собственной выходной ноды используйте мастер `--node-wizard` в
   приложении или `provision`: он ставит канал через `deploy/node-install.sh`,
   поддерживает `mailru` и `cupsonline` и печатает готовую ссылку
   `openflux://` для клиентов.
3. Клиент (Android/ПК) импортирует ссылку и подключается через выбранный
   транспорт. Ключ канала и ссылки не публикуйте в Git и не передавайте
   открытым текстом.

## Ручной запуск ядра

```bash
# Выходная нода (пример DION)
./openflux --role=exit --mode=l4 --transport=dion --url="DION_EVENT_LINK"

# Клиент SOCKS5
./openflux --role=client --inbound=socks5 --transport=dion \
    --url="DION_EVENT_LINK" --socks5=:1080
```

Для запуска в контейнере используйте `docker-compose.yml`: задайте
`TRANSPORT` и `DOC_URL` в `.env` (см. `.env.example`), затем
`docker compose --profile client up -d --build` или
`docker compose --profile exit-node up -d --build`. Старые compose-файлы
`vyandex-*` удалены.

## Если сайт не открывается

Проверьте журналы ноды/клиента, совпадение типа транспорта, ссылки/комнаты и
ключа шифрования на обеих сторонах. Для управляемого узла убедитесь, что ключ
назначен этому узлу и включён в панели. Если клиент показывает «Работает», но
сайты не открываются, проверьте DNS и счётчики полученных пакетов.
