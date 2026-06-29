# Tests, Examples, and Docs — Design Spec

**Date:** 2026-06-28
**Status:** Approved

---

## Scope

Add test coverage (unit + integration), runnable and HTTP examples, and update/extend documentation for the two implemented services: `asset-registry` and `telemetry-ingestor`.

---

## 1. Test Structure

### Approach

Build-tagged separation (Option B):

- **Unit tests** — no build tags, run with `go test ./...`, no external dependencies
- **Integration tests** — `//go:build integration`, run with `go test -tags integration ./...`, require Docker

### Shared helpers — `internal/testutil/`

| File | Export | Behaviour |
|---|---|---|
| `db.go` | `StartPostgres(t *testing.T) *sql.DB` | Spins up a Postgres container via `testcontainers-go`, runs `cmd/asset-registry/schema.sql`, registers `t.Cleanup` to stop the container. Returns a connected `*sql.DB`. |
| `redis.go` | `StartRedis(t *testing.T) *bus.Redis` | Spins up a Redis container, returns a connected `*bus.Redis`. Registers `t.Cleanup`. |

### Unit tests

| File | Covers |
|---|---|
| `internal/event/event_test.go` | `New()` populates all fields, `Decode()` round-trips payload, generated IDs are unique across calls |
| `internal/config/config_test.go` | `Env()` returns default when var unset; returns env value when set; prefix expansion in `Load()` |
| `internal/bus/stub_test.go` | `Publish` returns nil and logs; `Subscribe` blocks until ctx cancel, then returns `ctx.Err()` |
| `cmd/asset-registry/handlers_test.go` | `listAssets` returns empty array on fresh DB; `createAsset` persists and returns 201 with ID; `getAsset` returns 404 for unknown ID, 200 with body for known ID. Uses `httptest.NewRecorder`. |
| `cmd/telemetry-ingestor/poller_test.go` | `convertRaw` for all five data types (`uint16`, `int16`, `uint32`, `int32`, `float32`); `registerCount` returns 1 or 2; `loadDevices` parses valid JSON and applies scale/datatype defaults |

The asset-registry handler tests use a real Postgres instance from `testutil.StartPostgres` — they are unit tests in the sense that they test a single handler in isolation (no running HTTP server), but they require a DB. These are still untagged because `testcontainers-go` falls back gracefully when Docker is unavailable and the test is skipped with `t.Skip`.

> **Note:** If the project later adds a `//go:build !integration` tag convention, the handler tests can be moved behind it. For now they run with `go test ./...` and skip cleanly without Docker.

### Integration tests (`//go:build integration`)

| File | Covers |
|---|---|
| `cmd/asset-registry/service_integration_test.go` | Starts a full `*http.Server` via `httptest.NewServer`; exercises POST → GET → list round-trip against a real Postgres container |
| `internal/bus/redis_integration_test.go` | `Publish` then `Subscribe` on the same stream; asserts the received event matches the published one |

### Taskfile additions

```yaml
test:
  cmds:
    - go test ./...

test:integration:
  cmds:
    - go test -tags integration ./...
```

---

## 2. Examples

### Go subscriber — `cmd/examples/telemetry-subscriber/main.go`

A self-contained runnable program:

- Connects to Redis using `REDIS_ADDR` env var (default `localhost:6379`)
- Creates or joins consumer group `example-group` on stream `oxkern:telemetry`
- Calls `bus.Subscribe`, decodes each `TelemetryPayload`, and logs each reading
- Graceful shutdown on SIGINT/SIGTERM via `signal.NotifyContext`
- Not listed in the services table; noted in Contributing as a reference consumer

Run with:
```bash
docker compose up redis -d
task run -- examples/telemetry-subscriber
```

### HTTP examples — `docs/examples/asset-registry.http`

REST Client format (JetBrains / VS Code REST Client extension), covering:

- `GET /healthz`
- `GET /api/v1/assets`
- `POST /api/v1/assets` with a sample body
- `GET /api/v1/assets/{id}` using the ID captured from the POST response

---

## 3. Documentation Updates

### README.md — corrections

| Location | Current | Fix |
|---|---|---|
| Services table, asset-registry port | `8080` | `9191` |
| Services table, telemetry-ingestor port | `8082` | `9191` |
| Go badge | `Go 1.25` | `Go 1.24` |
| Tech stack table, Language row | `Go 1.25` | `Go 1.24` |
| asset-registry description | `REST CRUD` | `REST API (List, Create, Get)` |

### README.md — additions

- `task test` and `task test:integration` added to the Development Flow section
- Link to `docs/api/asset-registry.md` from the Getting Started section

### `docs/api/asset-registry.md` — new file

Sections:
1. Overview (base URL, auth: none, content type: `application/json`)
2. Endpoint reference — one subsection per endpoint:
   - Method + path
   - Request body (if any) with JSON schema
   - Response body with JSON schema
   - Status codes and error envelope `{"error":"<message>"}`
3. Environment variables table (mirrors README but scoped to this service)
4. Example curl commands for every endpoint

### Architecture Decision Records — new files in `docs/adr/`

Each follows: **Status / Context / Decision / Consequences**.

| File | Decision captured |
|---|---|
| `001-stdlib-http.md` | `net/http` over chi / gin / echo — Go 1.22 method+path routing is sufficient; zero added dependencies |
| `002-redis-streams.md` | Redis Streams over NATS or Kafka — durable pub/sub with consumer groups; one less infra component; already needed for dev/prod |
| `003-no-orm.md` | Raw SQL + `database/sql` over GORM or sqlx — explicit queries, no reflection magic, schema managed via embedded `.sql` migration files |

---

## Out of Scope

- `PUT /api/v1/assets/{id}` and `DELETE /api/v1/assets/{id}` — tracked separately; this spec does not add them
- Tests for unimplemented services (`config-store`, `alert-dispatcher`, etc.)
- Load or benchmark tests
- CI pipeline changes (no `.github/` exists yet)
