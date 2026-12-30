# Веб-панель OpenFlux Control Plane

**Русский** | [English](README.en.md)

Административный интерфейс на SvelteKit 5 и Tailwind CSS для `controlplane`, отдаётся по префиксу `/admin/` и обращается к `/v1/admin/*` (см. [../API.ru.md](../API.ru.md)). Поддерживает RU/EN и светлую/тёмную темы.

## Требования и расположение в проекте

- Node 20+ или Bun (`bun` рекомендуется для сборки и прод-запуска `bun server.js`).
- Работающий Go-процесс [controlplane](../README.md) (по умолчанию `http://127.0.0.1:8080`).

## Быстрый старт и проверка

```bash
bun install
bun run dev        # Vite dev-сервер на :5173 с проксированием /v1/* на CONTROLPLANE_UPSTREAM
bun run check      # проверка типов svelte-check
bun run build
```

Продуктовый запуск через Bun (`bun ./node_modules/.bin/svelte-kit sync && bun run build && bun server.js`): по умолчанию `CONTROLPLANE_UPSTREAM=http://127.0.0.1:8080`, `CONTROLPLANE_WEB_HOST=127.0.0.1`, `CONTROLPLANE_WEB_PORT=3000` (поддерживаются алиасы `HOST`/`PORT`).

## Развёртывание (Nginx vs http-mode)

- **Рекомендуется за Nginx:** разделяйте `/admin/` → Bun (`127.0.0.1:3000`) и `/v1/`, `/healthz` → Go (`127.0.0.1:8080`). Готовые юнит, Nginx-location и env-шаблон — в `deploy/`.
- **http-mode без Nginx:** `bun server.js` сам отдаёт `/admin/*` и проксирует `/healthz`, `/v1/*` в Go; не включайте этот прокси при активном разделении Nginx, чтобы не зациклить запросы.

## Структура маршрутов

| Маршрут | Назначение |
| --- | --- |
| `/` | Редирект `308` → `/admin/` в production |
| `/admin/` | Дашборд: карточки статистики, график трафика, нагрузка сервера, таблица нод |
| `/admin/keys` | Создание/фильтрация/редактирование ключей, QR deep link, лимиты, ротация |
| `/admin/nodes` | Регистрация нод, публичный адрес для каскада, ротация токена |
| `/admin/ingest` | Создание и отзыв ingest-токенов |
| `/admin/login` | Ввод `CONTROLPLANE_ADMIN_TOKEN` (хранится в `localStorage` под `openflux_admin_token`) |
| `/healthz`, `/v1/*` | Встроенное HTTP-проксирование `server.js` на Go controlplane |

## Примечания

- Все админ-запросы передают `Authorization: Bearer <token>`; ответ `401` сбрасывает сессию на форму входа.
- Пагинация списка ключей выполняется на сервере (`limit=50`), фильтрация и сортировка — в браузере; `paths.base = '/admin'` вынуждает обрабатывать прокси `/v1` на уровне `server.js`.
