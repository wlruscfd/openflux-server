# OpenFlux Control Plane

[Русский](README.md) | **English**

Multi-tenant key/token management, traffic accounting, and managed exit-node coordination for [OpenFlux](https://github.com/wlruscfd/openflux-server). This is a separate Go module (`openflux-control`) deployed as its own service: tunneled traffic still flows directly between client and exit node over the chosen carrier (`dion`, `mailru`, `cupsonline`, etc.), never through the control plane.

Full HTTP API specification: [API.md](API.md) ([Русский](API.ru.md)).

## Configuration (environment variables)

| Variable | Required | Description |
| --- | --- | --- |
| `CONTROLPLANE_DATABASE_URL` | yes | PostgreSQL DSN (`postgres://user:pass@host:5432/db`) |
| `CONTROLPLANE_TOKEN_PEPPER` | yes | Secret appended before hashing tokens (rotating invalidates existing tokens) |
| `CONTROLPLANE_ADMIN_TOKEN` | yes | Bootstrap bearer token for `/v1/admin/*` |
| `CONTROLPLANE_LISTEN_ADDR` | no | Defaults to `:8080` |
| `CONTROLPLANE_RATE_LIMIT_RPS` | no | Per-IP rate limit on `/v1/resolve` (default `1`) |
| `CONTROLPLANE_PUBLIC_URL` | no | Public base URL (`https://domain-or-ip`, no trailing slash; required for `deep_link` generation) |

Migrations under `internal/db/migrations/` run automatically on startup (tracked in `schema_migrations`).

## Build, check, and run

```bash
go build -o controlplane ./cmd/controlplane
go test ./...

CONTROLPLANE_DATABASE_URL="postgres://openflux:secret@localhost:5432/openflux?sslmode=disable" \
CONTROLPLANE_TOKEN_PEPPER="$(openssl rand -hex 32)" \
CONTROLPLANE_ADMIN_TOKEN="$(openssl rand -hex 32)" \
./controlplane
```

## Admin UI

Two interchangeable frontends serve `/admin/`:

- **Embedded fallback (Go):** self-contained HTML bundled from `internal/api/web/admin.html`, requiring no Node/Bun process.
- **Full web dashboard (SvelteKit + Bun, recommended):** sources and deployment steps in [controlplane/web/README.en.md](web/README.en.md). Recommended Nginx split: `/admin/*` → Bun (`:3000`), `/v1/*` → Go (`:8080`), with templates under `web/deploy/`.

## Concepts and two-hop cascades

- **Node:** one `./cmd/openflux-node` instance with its own bearer token; polls assigned keys and batches usage deltas. New keys are best-effort assigned to the active node with the highest spare `max_keys` capacity.
- **Key:** end-user access token (`transport` defaults to `dion`, `doc_url`, optional `traffic_limit_bytes` and `e2e_encryption`). Obsolete transports (`yandex`, `vyandex`/`volga`, `yandex_multistream`, `boards`, `oneme`/`max`, `direct`) are rejected on creation and disabled by DB migration.
- **Ingest token:** scoped credential for third-party scripts registering keys via `/v1/ingest/keys`.
- **Two-hop cascade:** an entry node receives disguised transport traffic from the client and forwards it over an encrypted UDP link (port range `41000-41999`) to a final-exit node whose **public address** is set on the **Nodes** page. Combining cascades with `e2e_encryption` on the same key is not supported yet.

## API walkthrough

```bash
BASE=http://localhost:8080
ADMIN=$CONTROLPLANE_ADMIN_TOKEN

# 1. Register an exit node
NODE=$(curl -s -X POST $BASE/v1/admin/nodes -H "Authorization: Bearer $ADMIN" \
  -H 'Content-Type: application/json' -d '{"name":"node-eu-1","max_keys":300}')
NODE_TOKEN=$(echo "$NODE" | jq -r .token)
NODE_ID=$(echo "$NODE" | jq -r .id)

# 2. Issue an ingest token and register a key (DION by default)
INGEST_TOKEN=$(curl -s -X POST $BASE/v1/admin/ingest-tokens -H "Authorization: Bearer $ADMIN" \
  -H 'Content-Type: application/json' -d '{"label":"key-gen-bot"}' | jq -r .token)
curl -s -X POST $BASE/v1/ingest/keys -H "Authorization: Bearer $INGEST_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"label":"user-42","transport":"dion","doc_url":"DION_EVENT_LINK","traffic_limit_bytes":10737418240}'

# 3. Node polls assigned keys; client resolves key token
curl -s $BASE/v1/nodes/keys -H "Authorization: Bearer $NODE_TOKEN"
curl -s -X POST $BASE/v1/resolve -H "Authorization: Bearer <client key token>"
```

## Scaling notes and limitations

- Aside from PostgreSQL, controlplane is stateless and can run behind a load balancer (`CONTROLPLANE_RATE_LIMIT_RPS` is an in-memory per-replica token bucket).
- Traffic usage is reported periodically per node in batches rather than per packet.
