# OpenFlux Control Plane Web Panel

[Русский](README.md) | **English**

SvelteKit 5 + Tailwind CSS dashboard for `controlplane`, served under `/admin/` and talking to `/v1/admin/*` (see [../API.md](../API.md)). Supports RU/EN localization and dark/light themes.

## Requirements and place in project

- Node 20+ or Bun (`bun` recommended for both dev and production `bun server.js`).
- A running Go [controlplane](../README.en.md) process (default `http://127.0.0.1:8080`).

## Quick start and verification

```bash
bun install
bun run dev        # Vite dev server on :5173 proxying /v1/* to CONTROLPLANE_UPSTREAM
bun run check      # svelte-check type validation
bun run build
```

Production startup (`bun ./node_modules/.bin/svelte-kit sync && bun run build && bun server.js`): defaults to `CONTROLPLANE_UPSTREAM=http://127.0.0.1:8080`, `CONTROLPLANE_WEB_HOST=127.0.0.1`, `CONTROLPLANE_WEB_PORT=3000` (`HOST`/`PORT` aliases accepted).

## Deployment (Nginx split vs http-mode)

- **Recommended Nginx split:** route `/admin/` → Bun (`127.0.0.1:3000`) and `/v1/`, `= /healthz` → Go (`127.0.0.1:8080`). Reference systemd unit, Nginx fragments, and env template live in `deploy/`.
- **http-mode without Nginx:** `bun server.js` proxies `/healthz` and `/v1/*` directly to Go; never enable that while Nginx already splits `/admin/` and `/v1/`, or requests will loop.

## Route layout

| Route | Purpose |
| --- | --- |
| `/` | Production `308` redirect to `/admin/` |
| `/admin/` | Dashboard: traffic cards/charts, server load, active nodes table |
| `/admin/keys` | Key CRUD, QR deep links, traffic limits, token rotation |
| `/admin/nodes` | Node registration, cascade public address, one-time token display |
| `/admin/ingest` | Ingest token creation and revocation |
| `/admin/login` | Prompts once for `CONTROLPLANE_ADMIN_TOKEN` (stored in `localStorage` as `openflux_admin_token`) |
| `/healthz`, `/v1/*` | HTTP-layer reverse proxy in `server.js` to the Go controlplane |

## Notes

- Every admin API request uses `Authorization: Bearer <token>`; a `401` logs the browser out to `/admin/login`.
- Key pagination is server-side (`limit=50`) while filtering/sorting run client-side; `paths.base = '/admin'` is why `/v1` proxying happens in `server.js` rather than SvelteKit hooks.
