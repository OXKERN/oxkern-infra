# oxkern-infra

> Open-source back-end platform for industrial and engineering configuration management.
> Built in Go. Designed for CAM, CAE, CNC, and manufacturing floor workflows.

[![Go](https://img.shields.io/badge/Go-1.23-00ADD8?logo=go)](https://go.dev)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Status](https://img.shields.io/badge/status-early_development-orange)]()

---

## What is this?

Industrial engineering tools — CAM software, CNC controllers, plasma cutters, laser systems,
CAE simulators — all produce and consume configuration: toolpaths, cutting programs, material
profiles, machine parameters, thresholds, calibration data.

Today that configuration lives in folders on a shared drive, in proprietary software databases,
or hard-coded on the machine itself. There is no versioning, no audit trail, no way to push
a parameter update to 30 machines and know which ones applied it.

**oxkern-infra** is a lightweight, self-hosted back-end platform that gives engineering teams
a proper foundation for configuration lifecycle management:

- **Store and version** cutting programs, toolpaths, material profiles, and machine parameters
- **Distribute** configuration to edge devices and controllers with hot-reload
- **Observe** machines via a canonical telemetry bus and expose metrics to Grafana
- **Alert** operators when anomalies or threshold breaches are detected
- **Track** every change with an append-only audit log
- **Schedule** preventive maintenance driven by condition data

It is not a SCADA system, not a MES, and not a cloud IoT platform.
It is the configuration backbone that lives behind your engineering tools.

---

## Target domains

| Domain | Examples |
|---|---|
| CNC machining | Cutting programs, tool offsets, spindle parameters, feed/speed tables |
| Plasma / laser cutting | Arc voltage curves, kerf compensation, consumable profiles, gas pressures |
| CAM integration | Toolpath distribution, post-processor configs, material libraries |
| CAE / simulation | Solver parameters, mesh configs, material property sets |
| General automation | PLC parameters, robot programs, conveyor tuning, HMI screen configs |

---

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                PLCs · CNCs · Robots · Sensors                │
└────────────────────────────┬─────────────────────────────────┘
                             │ Modbus TCP · RS-485 · OPC-UA
          ┌──────────────────▼──────────┐  ┌─────────────────┐
          │     telemetry-ingestor      │  │   config-store  │
          │  polls devices, normalizes  │  │  params, hot-   │
          │  and publishes to bus       │  │  reload via SSE │
          └──────────────────┬──────────┘  └─────────────────┘
                             │ XADD
          ┌──────────────────▼───────────────────────────────┐
          │               Redis Streams  (bus)                │
          │  oxkern:telemetry  oxkern:alerts  oxkern:audit    │
          └──────┬────────────────┬──────────────┬───────────┘
                 │                │              │
    ┌────────────▼───┐  ┌─────────▼──────┐  ┌───▼─────────────────┐
    │ alert-         │  │ health-        │  │ maintenance-        │
    │ dispatcher     │  │ aggregator     │  │ scheduler           │
    │ webhook/Slack  │  │ plant-wide SSE │  │ RUL → work orders   │
    └────────────────┘  └────────────────┘  └─────────────────────┘

    ┌────────────────┐  ┌──────────────────┐  ┌───────────────────┐
    │ asset-registry │  │timeseries-gateway│  │    audit-log      │
    │ machines,      │  │auth+rate-limit   │  │ append-only,      │
    │ sensors, lines │  │proxy → InfluxDB  │  │ queryable by time │
    └────────────────┘  └──────────────────┘  └───────────────────┘

    ┌──────────────────────────────────────┐
    │         metrics-exporter             │
    │  OEE · arc voltage · wear rates      │
    │  → Prometheus exposition → Grafana   │
    └──────────────────────────────────────┘
```

---

## Services

| Service | Port | Description |
|---|---|---|
| `asset-registry` | 8080 | REST CRUD for machines, sensors, and production lines |
| `timeseries-gateway` | 8081 | Auth + rate-limiting reverse proxy in front of InfluxDB / VictoriaMetrics |
| `telemetry-ingestor` | 8082 | Modbus / RS-485 poller → normalizes and publishes to Redis Streams |
| `config-store` | 8083 | Versioned machine parameters and cutting profiles with SSE hot-reload |
| `alert-dispatcher` | 8084 | Consumes anomaly events, fans out to webhook / Slack / email |
| `health-aggregator` | 8085 | Plant-wide health score aggregation, live dashboard via SSE |
| `maintenance-scheduler` | 8086 | RUL-driven work order scheduling with finite state machine |
| `audit-log` | 8087 | Append-only structured log of all production events and config changes |
| `metrics-exporter` | 9090 | Prometheus-compatible exporter for industrial metrics |

Every service exposes `GET /healthz`.

---

## Event bus — stream names

All services communicate through Redis Streams using a canonical event envelope.

```
oxkern:telemetry      raw device readings (voltage, current, temperature, position)
oxkern:alerts         anomaly events, threshold breaches, fault codes
oxkern:maintenance    work order lifecycle events
oxkern:audit          fan-in of all audit-worthy events
```

Each event follows a shared envelope:

```json
{
  "id":      "a3f1c9d2e4b60018",
  "source":  "telemetry-ingestor",
  "type":    "telemetry.reading",
  "ts":      "2025-04-10T14:32:00Z",
  "payload": { ... }
}
```

---

## Tech stack

| Layer | Choice | Rationale |
|---|---|---|
| Language | Go 1.23 | Single binary, excellent concurrency, strong stdlib |
| Message bus | Redis Streams | Durable pub/sub, consumer groups, simple ops |
| Telemetry store | InfluxDB / VictoriaMetrics | Time-series, Grafana native |
| Local state | SQLite (`database/sql`) | Zero-ops, good enough for single-node services |
| Observability | Prometheus + Grafana | Standard for self-hosted infra |
| HTTP | `net/http` stdlib | No framework — Go 1.22 method+path routing is enough |
| Logging | `log/slog` | Structured, zero deps, JSON in production |
| Containers | Docker + Compose | Local dev and single-node deploy |
| Orchestration | Kubernetes (optional) | For multi-node / HA deployments |

No ORM. No framework. External dependencies are introduced only when the stdlib cannot do the job.

---

## Repository layout

```
oxkern-infra/
├── cmd/
│   ├── asset-registry/           main.go  service.go
│   ├── telemetry-ingestor/       main.go  service.go  poller.go
│   ├── alert-dispatcher/         main.go  service.go  fanout.go
│   ├── health-aggregator/        main.go  service.go  sse.go
│   ├── maintenance-scheduler/    main.go  service.go  fsm.go
│   ├── timeseries-gateway/       main.go  service.go  proxy.go
│   ├── metrics-exporter/         main.go  service.go  collector.go
│   ├── audit-log/                main.go  service.go  wal.go
│   └── config-store/             main.go  service.go  watcher.go
├── internal/
│   ├── bus/       Bus interface + Redis Streams implementation + Stub
│   ├── config/    Env-based loader, shared Base struct
│   ├── event/     Canonical Event envelope
│   └── health/    /healthz HTTP handler
├── docs/
│   └── adr/       Architecture Decision Records
├── Dockerfile
├── Taskfile.yml
├── docker-compose.yml
└── go.mod
```

---

## Getting started

### Prerequisites

- Go 1.23+
- Docker + Compose (for Redis and local services)
- [Task](https://taskfile.dev) — cross-platform build runner

```bash
go install github.com/go-task/task/v3/cmd/task@latest
```

### Run locally

```bash
git clone https://github.com/yourname/oxkern-infra
cd oxkern-infra

# start Redis
docker compose up redis -d

# run asset-registry (no Redis dependency in stub mode)
task run -- asset-registry

# verify
curl localhost:8080/healthz
# {"status":"ok","time":"..."}

curl -X POST localhost:8080/api/v1/assets \
  -H "Content-Type: application/json" \
  -d '{"name":"plasma-01","type":"machine"}'
```

### Run all services

```bash
docker compose up --build -d
```

### Build all binaries

```bash
task build
# outputs to ./bin/
```

---

## Configuration

All services are configured via environment variables. No config files.

| Variable | Default | Description |
|---|---|---|
| `<SERVICE>_HTTP_ADDR` | `:8080` | HTTP listen address |
| `REDIS_ADDR` | `localhost:6379` | Redis Streams broker |
| `LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error` |

Service-specific variables are documented in each `cmd/<service>/README.md`.

---

## Roadmap

### Phase 1 — Foundation *(current)*
- [x] Monorepo skeleton, shared `internal/` packages
- [x] `asset-registry` — REST CRUD, `net/http` + SQLite
- [ ] `telemetry-ingestor` — Modbus TCP polling, Redis Streams publish
- [ ] `config-store` — versioned parameter storage, SSE watch endpoint
- [ ] `health-aggregator` — per-machine scores, plant-wide SSE

### Phase 2 — Processing
- [ ] `alert-dispatcher` — threshold rules, fan-out delivery, retry
- [ ] `maintenance-scheduler` — RUL-driven FSM, SQLite work queue
- [ ] `audit-log` — append-only WAL, time-range query endpoint
- [ ] `timeseries-gateway` — reverse proxy, JWT auth, rate limiting

### Phase 3 — Observability
- [ ] `metrics-exporter` — OEE, arc metrics, consumable wear → Prometheus
- [ ] Grafana dashboard definitions (provisioned JSON)
- [ ] Distributed tracing (OpenTelemetry)

### Phase 4 — Integration
- [ ] OPC-UA adapter (alongside Modbus)
- [ ] EtherCAT reader
- [ ] CAM toolpath distribution endpoint
- [ ] Multi-node / HA deployment guide (Kubernetes manifests)

### Phase 5 — Developer experience
- [ ] OpenAPI spec generated from handlers
- [ ] SDK client (Go)
- [ ] CLI tool (`oxkern-ctl`) for asset and config management

---

## Contributing

Contributions are welcome. This project targets engineers who work close to hardware —
pull requests adding adapters for real industrial protocols (EtherCAT, PROFIBUS, OPC-UA,
MTConnect) are especially valued.

### Guidelines

- **Stdlib-first.** Introduce an external dependency only when the stdlib clearly cannot
  do the job. Open an issue first if unsure.
- **One service per PR.** Keep changes scoped to a single service or a shared `internal/`
  package.
- **No ORM.** Use `database/sql` with raw SQL and a migration file.
- **Every service must pass `/healthz → 200`** before a PR can be merged.
- Write a short `cmd/<service>/README.md` documenting env vars and API surface.

### Development flow

```bash
# run tests
task test

# lint (requires golangci-lint)
task lint

# add a new service
cp -r cmd/asset-registry cmd/my-service
# update cmd/my-service/main.go → change prefix and port
# add to SERVICES list in Taskfile.yml
```

### Architecture Decision Records

Major design decisions are documented in `docs/adr/`. Read them before proposing
a structural change.

---

## Use cases and implementations

| Project | Domain | Description |
|---|---|---|
| [OXKERN](https://github.com/yourname/oxkern) | Plasma CNC | Industrial intelligence platform for plasma cutting machines (Hypertherm HPR, Modbus/RS-485, Qt HMI on ARM) |
| *yours here* | — | Open a PR to add your implementation |

---

## License

[Apache 2.0](LICENSE) — free to use, modify, and distribute. Attribution appreciated.
Commercial use permitted. Patent grant included.

---

*Built by engineers who work on the factory floor.*