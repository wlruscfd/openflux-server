# OpenFlux Control Plane

**Русский** | [English](README.en.md)

Сервис многопользовательского управления ключами/токенами, учёта трафика и координации управляемых выходных нод [OpenFlux](https://github.com/wlruscfd/openflux-server). Это отдельный Go-модуль (`openflux-control`) и отдельный процесс: туннелируемый трафик по-прежнему идёт напрямую между клиентом и выходной нодой через выбранный транспорт (`dion`, `mailru`, `cupsonline` и др.), минуя control plane.

Полный справочник HTTP API — [API.ru.md](API.ru.md) ([English](API.md)).

## Конфигурация (переменные окружения)

| Переменная | Обязательна | Описание |
| --- | --- | --- |
| `CONTROLPLANE_DATABASE_URL` | да | Строка подключения PostgreSQL (`postgres://user:pass@host:5432/db`) |
| `CONTROLPLANE_TOKEN_PEPPER` | да | Секрет хеширования токенов (смена делает выданные токены недействительными) |
| `CONTROLPLANE_ADMIN_TOKEN` | да | Админский bearer-токен для `/v1/admin/*` |
| `CONTROLPLANE_LISTEN_ADDR` | нет | По умолчанию `:8080` |
| `CONTROLPLANE_RATE_LIMIT_RPS` | нет | Лимит запросов/сек на IP для `/v1/resolve` (по умолчанию `1`) |
| `CONTROLPLANE_PUBLIC_URL` | нет | Публичный URL сервера (`https://domain-or-ip`, без слэша; без него в ответах отсутствует `deep_link`) |

Миграции из `internal/db/migrations/` применяются автоматически при старте (таблица `schema_migrations`).

## Сборка, проверка и запуск

```bash
go build -o controlplane ./cmd/controlplane
go test ./...

CONTROLPLANE_DATABASE_URL="postgres://openflux:secret@localhost:5432/openflux?sslmode=disable" \
CONTROLPLANE_TOKEN_PEPPER="$(openssl rand -hex 32)" \
CONTROLPLANE_ADMIN_TOKEN="$(openssl rand -hex 32)" \
./controlplane
```

## Панель управления

Доступны два взаимозаменяемых интерфейса на `/admin/`:

- **Встроенный фолбэк (Go):** HTML-страница в `internal/api/web/admin.html`, вшита в бинарник, работает без Node/Bun.
- **Веб-панель (SvelteKit + Bun, рекомендуется):** исходники и инструкции — в [controlplane/web/README.md](web/README.md). Рекомендуемое разделение Nginx: `/admin/*` → Bun (`:3000`), `/v1/*` → Go (`:8080`); фрагменты конфигов лежат в `web/deploy/`.

## Основные сущности и каскад

- **Node (нода):** экземпляр `./cmd/openflux-node` со своим bearer-токеном; опрашивает назначенные ключи и пакетами отправляет учёт трафика. Новые ключи автоматически распределяются по активным нодам с наибольшим свободным резервом `max_keys`.
- **Key (ключ):** клиентский токен доступа (`transport` по умолчанию `dion`, `doc_url`, опционально `traffic_limit_bytes`, `e2e_encryption`). Устаревшие транспорты (`yandex`, `vyandex`/`volga`, `yandex_multistream`, `boards`, `oneme`/`max`, `direct`) отклоняются при создании и отключены миграцией.
- **Ingest token:** ограниченный токен для сторонних ботов/скриптов регистрации ключей через `/v1/ingest/keys`.
- **Каскад (два хопа):** входная нода принимает маскированный транспорт от клиента и пересылает поток по шифрованному UDP (выделенный диапазон портов `41000-41999`) на вторую финальную ноду с заполненным **публичным адресом** на странице **Ноды**. Сочетание каскада с `e2e_encryption` на одном ключе пока не поддерживается.

## Быстрый обход API

```bash
BASE=http://localhost:8080
ADMIN=$CONTROLPLANE_ADMIN_TOKEN

# 1. Регистрация ноды
NODE=$(curl -s -X POST $BASE/v1/admin/nodes -H "Authorization: Bearer $ADMIN" \
  -H 'Content-Type: application/json' -d '{"name":"node-eu-1","max_keys":300}')
NODE_TOKEN=$(echo "$NODE" | jq -r .token)
NODE_ID=$(echo "$NODE" | jq -r .id)

# 2. Выдача ingest-токена и создание ключа (DION по умолчанию)
INGEST_TOKEN=$(curl -s -X POST $BASE/v1/admin/ingest-tokens -H "Authorization: Bearer $ADMIN" \
  -H 'Content-Type: application/json' -d '{"label":"key-gen-bot"}' | jq -r .token)
curl -s -X POST $BASE/v1/ingest/keys -H "Authorization: Bearer $INGEST_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"label":"user-42","transport":"dion","doc_url":"DION_EVENT_LINK","traffic_limit_bytes":10737418240}'

# 3. Опрос ноды и разрешение ключа клиентом
curl -s $BASE/v1/nodes/keys -H "Authorization: Bearer $NODE_TOKEN"
curl -s -X POST $BASE/v1/resolve -H "Authorization: Bearer <client key token>"
```

## Заметки о масштабировании и ограничения

- Кроме PostgreSQL, Go-процесс состояния не хранит; за балансировщиком можно запускать несколько реплик (`CONTROLPLANE_RATE_LIMIT_RPS` работает per-IP в памяти каждой реплики).
- Отчёты об использовании трафика агрегируются на ноде и отправляются интервалами, а не на каждый пакет.
