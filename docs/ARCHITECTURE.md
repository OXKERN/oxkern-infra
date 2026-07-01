# Architecture Guide — oxkern-infra

This document explains **what** this system does, **why** it is built the way it is, and
**how** every piece works in detail. It is intended for anyone joining the project or
returning after time away.

---

## 1. The problem this system solves

Industrial machines (plasma cutters, CNCs, robots) produce two kinds of data continuously:

- **Telemetry** — what the machine is doing right now: voltage, current, temperature, position.
- **Configuration** — how the machine is set up: cutting programs, parameter tables, calibration files.

Today, in most factories, this data lives in shared folders, proprietary software databases,
or directly on the machine. There is no versioning, no event history, no audit trail, and no
way to know what changed between "the part was good" and "the part was bad".

oxkern-infra is the backend infrastructure layer that fixes this. It collects, stores,
routes, and exposes both kinds of data through a common architecture.

---

## 2. High-level architecture

```
[Physical machines: plasma-01, cnc-01, ...]
        │
        │  Modbus TCP (industrial protocol, port 502)
        ▼
┌─────────────────────┐    ┌─────────────────────┐
│  telemetry-ingestor │    │    config-agent      │
│  polls registers    │    │  detects config      │
│  every 500ms–1s     │    │  changes, pushes     │
└────────┬────────────┘    └──────────┬───────────┘
         │ XADD                       │ HTTP POST
         ▼                            ▼
┌────────────────────────┐  ┌─────────────────────┐
│    Redis Streams       │  │    config-store      │
│  oxkern:telemetry      │  │  versioned snapshots │
│  oxkern:audit          │  │  diff API            │
│  oxkern:configs        │  └─────────────────────┘
└────────────────────────┘
         │ XREADGROUP
         ▼
[alert-dispatcher, health-aggregator, metrics-exporter, ...]

┌─────────────────────┐
│   asset-registry    │  ← REST API: catalogue of machines and sensors
│   PostgreSQL        │
└─────────────────────┘
```

The key insight: **services do not call each other directly**. They communicate through
Redis Streams. This makes each service independent — one crashing does not bring others down.

---

## 3. Why Event-Driven Architecture?

### The alternative: direct calls

```
telemetry-ingestor → HTTP → alert-dispatcher
                   → HTTP → metrics-exporter
                   → HTTP → health-aggregator
```

Problems:
- If `alert-dispatcher` is down, `telemetry-ingestor` must handle the error. Now they are coupled.
- If `metrics-exporter` is slow, it slows down the ingestor.
- Adding a new consumer requires changing the producer's code.
- If a consumer is offline for 5 minutes, it misses all events from those 5 minutes — permanently.

### The solution: a message bus

```
telemetry-ingestor → [publishes to Redis Stream] → oxkern:telemetry
                                                         │
                                          alert-dispatcher reads when ready
                                          metrics-exporter reads when ready
                                          health-aggregator reads when ready
```

Benefits:
- **Decoupling** — the ingestor does not know who is listening. Adding a new consumer
  requires zero changes to existing services.
- **Durability** — Redis Streams persist messages. A consumer that was offline for 5 minutes
  reads those messages when it comes back, from where it left off.
- **Independent scaling** — each consumer can be scaled independently.
- **Backpressure** — a slow consumer just falls behind; it does not slow down the producer.

---

## 4. Why Redis Streams and not Pub/Sub?

Redis has two messaging modes:

**Pub/Sub** works like a radio broadcast. If nobody is tuned in when a message is sent,
it is gone forever. There is no history.

**Streams** work like a log file. Every message is appended and stored. Consumers read
from a position in the log. They can replay from the beginning, from a specific time,
or from where they last stopped.

For industrial telemetry and configuration data, losing messages is unacceptable. Streams
are the only correct choice.

Additionally, Streams support **consumer groups**: multiple consumers can share the work of
processing a stream, and each message is delivered to exactly one consumer in the group.
This enables horizontal scaling of consumers without duplicate processing.

---

## 5. The shared packages in `internal/`

These packages are the foundation that all services build on. Understanding them first
makes everything else easier.

### `internal/event` — the message envelope

Every message on the bus has the same shape, regardless of which service sent it or what
it contains:

```go
type Event struct {
    ID        string          // random 16-char hex, globally unique
    Source    string          // which service sent it: "telemetry-ingestor"
    Type      string          // what happened: "telemetry.reading", "asset.created"
    Timestamp time.Time       // when it happened, always UTC
    Payload   json.RawMessage // the actual data, serialised as JSON
}
```

**Why an envelope?** Without it, every service would invent its own message format.
Consumers would need to know the internals of every producer. With the envelope:

- A consumer can filter by `Type` without touching `Payload`.
- Logging and debugging are uniform: every message has an ID and a timestamp.
- Adding fields to the envelope (e.g. a `TraceID` for distributed tracing) improves
  every service at once.

`Payload` is `json.RawMessage` — raw bytes of JSON. This is intentional. The bus layer
never parses the payload. Only the consumer that knows the `Type` will decode it.

```go
// Producer side
ev, _ := event.New("asset-registry", "asset.created", myAssetStruct)

// Consumer side
var asset Asset
ev.Decode(&asset)
```

### `internal/bus` — the Bus interface and implementations

```go
type Bus interface {
    Publish(ctx context.Context, stream string, ev event.Event) error
    Subscribe(ctx context.Context, stream, group, consumer string, h Handler) error
}
```

Two implementations exist:

**`Stub`** — does nothing. `Publish` logs the event to stdout. `Subscribe` blocks until
the context is cancelled. Used in local development and unit tests. You can run any service
without Redis installed.

**`Redis`** — the real implementation. `Publish` calls `XADD`. `Subscribe` calls
`XREADGROUP` in a loop.

**Why an interface?** Services receive a `bus.Bus` — not a `*bus.Redis`. This means:

1. Tests can inject a `Stub` or a mock without starting a Redis server.
2. The main function decides which implementation to use based on configuration.
3. If Redis is ever swapped for NATS or Kafka, only the implementation changes — no service
   code changes.

This is the **Dependency Injection** pattern. Services declare what they need (a Bus),
not where it comes from.

### How `Subscribe` works internally

The Redis Subscribe loop is the most complex part of the bus:

```
1. Create consumer group on the stream (idempotent — ignores "already exists" error)
2. Loop:
   a. Call XREADGROUP with Block=2s
      - ">" means: give me only new messages not yet delivered to any consumer
      - Block=2s means: wait up to 2 seconds if there are no messages, then return
   b. If context was cancelled, return immediately
   c. For each message received:
      - Deserialise the Event from the "data" field
      - Call the handler function
      - If handler succeeds: XACK (acknowledge — message will not be redelivered)
      - If handler fails: do NOT ack — message will be redelivered on the next read
   d. On error: wait 1 second, check context, retry
```

**Why Block=2s and not forever?** If the block duration were infinite (`0`), a `Ctrl+C`
would leave the goroutine hanging in XREADGROUP, unable to see the cancelled context.
2 seconds means: at most 2 seconds after shutdown is requested, all subscribers stop.

**Why not ACK on handler failure?** Because the message was not processed successfully.
Redis will redeliver it. This gives the consumer a chance to retry after a transient error
(e.g. a database that was briefly unavailable).

### `internal/config` — environment variable loading

```go
type Base struct {
    HTTPAddr        string
    RedisAddr       string
    DatabaseDSN     string
    ShutdownTimeout time.Duration
}

func Load(prefix string) Base { ... }
```

All configuration comes from environment variables. `Load("ASSET_REGISTRY")` reads:
- `ASSET_REGISTRY_HTTP_ADDR`
- `REDIS_ADDR` (shared — no prefix)
- `ASSET_REGISTRY_DATABASE_DSN`

**Why env vars and not a config file?** This follows the [12-Factor App](https://12factor.net/config)
principle. In a container environment (Docker, Kubernetes), env vars are:
- Easy to set per-environment without changing the image.
- Easy to override in docker-compose without rebuilding.
- Never accidentally committed to git.

Each service embeds `config.Base` and adds its own fields:

```go
// In asset-registry/main.go
type Config struct {
    config.Base  // HTTPAddr, RedisAddr, DatabaseDSN, ShutdownTimeout
}

// In config-store/main.go
type Config struct {
    config.Base
    APIKey string  // CONFIG_STORE_API_KEY — service-specific
}
```

### `internal/db` — PostgreSQL connection

```go
func Open(dsn string) (*sql.DB, error) {
    db, _ := sql.Open("pgx", dsn)
    db.SetMaxOpenConns(25)
    db.SetMaxIdleConns(5)
    db.Ping() // fail fast if the DSN is wrong
    return db, nil
}
```

**Why `database/sql` and not an ORM?** Raw SQL is explicit. You see exactly what query
runs. ORMs hide queries, making performance problems hard to diagnose in production.
The team working on industrial infrastructure needs to understand exactly what the database
is doing.

**Why `pgx` as the driver?** `pgx` is the most performant and feature-complete PostgreSQL
driver for Go. It is used here via the `database/sql` compatibility layer (`pgx/v5/stdlib`)
so the rest of the code is not coupled to pgx-specific APIs.

**Why 25 max open, 5 idle?** 25 concurrent connections is a reasonable default for a
small service. PostgreSQL starts struggling above ~100 connections per process. 5 idle
connections avoid the overhead of re-establishing connections for every request burst.

### `internal/health` — the /healthz endpoint

Every service exposes `GET /healthz → {"status":"ok","time":"..."}`. This is used by:
- Docker Compose health checks
- Kubernetes liveness probes
- A human who wants to know if the service is running

It is in `internal/` so it is written once and never diverges between services.

---

## 6. Service: `asset-registry`

**Purpose:** The catalogue. Before monitoring a machine, it must exist in the system.
This is the authoritative source of truth for what assets (machines, sensors, lines) exist.

**Stack:** Go HTTP server + PostgreSQL.

**Schema:**
```sql
CREATE TABLE assets (
    id         TEXT PRIMARY KEY,              -- random 16-char hex
    name       TEXT NOT NULL,                 -- e.g. "plasma-01"
    type       TEXT NOT NULL,                 -- "machine" | "sensor" | "line"
    created_at TIMESTAMPTZ DEFAULT now()
);
```

**API:**
```
GET  /api/v1/assets        → list all assets
POST /api/v1/assets        → create an asset
GET  /api/v1/assets/{id}   → get one asset
```

### The POST /api/v1/assets flow

```
1. Decode JSON body → Asset struct
2. Generate random ID (crypto/rand, 8 bytes → 16 hex chars)
3. INSERT INTO assets (id, name, type)
4. Publish Event{type:"asset.created", payload: Asset} to oxkern:audit
5. Return 201 Created with the full Asset (including the generated ID)
```

Step 4 is important: other services that need to know about new assets subscribe to
`oxkern:audit` instead of querying the asset-registry database directly. This is the
**single writer principle** — only `asset-registry` writes to the assets table.

### Why the bus publish failure does not return an error to the client

```go
if ev, err := event.New("asset-registry", "asset.created", a); err == nil {
    if err := s.bus.Publish(r.Context(), "oxkern:audit", ev); err != nil {
        s.log.Error("bus publish asset.created", "err", err)
        // note: no http.Error here — the asset was saved successfully
    }
}
```

The asset was already written to PostgreSQL. From the client's perspective, the asset
exists. The event is a downstream notification. If Redis is temporarily unavailable, it
is better to return 201 (asset created) than 500 (failed). The tradeoff is that consumers
of `oxkern:audit` may miss this event — acceptable for now, fixable later with an outbox
pattern.

### How the HTTP server shuts down gracefully

```go
select {
case err := <-errCh:
    return err                          // server failed to start
case <-ctx.Done():
    ctx2, cancel := context.WithTimeout(context.Background(), s.cfg.ShutdownTimeout)
    defer cancel()
    return srv.Shutdown(ctx2)           // wait up to 5s for in-flight requests
}
```

When the OS sends SIGINT or SIGTERM (e.g. `Ctrl+C` or `docker stop`), the context is
cancelled. The server calls `Shutdown`, which stops accepting new connections but waits
for in-flight requests to finish. After 5 seconds (ShutdownTimeout), it gives up.

---

## 7. Service: `telemetry-ingestor`

**Purpose:** Reads sensor data from physical machines via Modbus TCP and publishes it
to the bus. It is the bridge between the physical world and the software world.

**Stack:** Go + Modbus TCP (`goburrow/modbus`) + Redis Streams. No database.

**Stateless by design.** If it crashes and restarts, it just starts polling again. Nothing
is lost because the data was either already published to Redis or the poll cycle is simply
missed (which is acceptable for real-time telemetry — you don't need every single reading,
you need the stream to be continuous).

### What is Modbus TCP?

Modbus is the oldest and most widely used industrial communication protocol. Almost every
PLC, VFD (variable frequency drive), and industrial sensor speaks Modbus. It works by
reading and writing numbered **registers** — memory addresses on the device.

Two register types matter here:
- **Holding registers** (address 4xxxx) — read/write. Store configuration parameters and
  state.
- **Input registers** (address 3xxxx) — read-only. Store real-time measurements.

Each register is 16 bits (2 bytes). Multi-word types span 2 consecutive registers in
big-endian order:
- `uint16` / `int16` → 1 register (2 bytes)
- `uint32` / `int32` / `float32` → 2 registers (4 bytes)

### The polling loop

Each device in `devices.json` gets its own goroutine:

```
goroutine for plasma-01 (poll_interval: 500ms):
  loop:
    connect to 192.168.1.10:502
    for each register in config:
      ReadHoldingRegisters(address, count)
      convert raw bytes → float64 (apply data_type)
      apply scale factor
    build TelemetryPayload{device_id, readings[]}
    wrap in Event{source:"telemetry-ingestor", type:"telemetry.reading"}
    XADD oxkern:telemetry
    wait 500ms
```

**Why one goroutine per device?** If device A is offline and the connection times out after
5 seconds, device B is not affected. They run in complete isolation.

### The scale factor

Raw Modbus registers are integers. Physical values are often floats. The `scale` field
bridges this:

```json
{ "address": 102, "data_type": "uint16", "name": "plasma_current", "scale": 0.1 }
```

If the device stores `382` in register 102, the actual current is `382 × 0.1 = 38.2 A`.
This is a standard industrial convention — devices store integers with implicit decimal
precision for bandwidth efficiency.

---

## 8. Service: `config-store`

**Purpose:** Version-controls machine configurations. Stores snapshots of parameters and
files at points in time. Answers the question: "What changed between snapshot A and
snapshot B?"

**Stack:** Go + PostgreSQL (JSONB for parameters, BYTEA for file content) + Redis Streams.

**Schema:**
```sql
CREATE TABLE config_snapshots (
    id          TEXT PRIMARY KEY,
    asset_id    TEXT NOT NULL,        -- which machine
    agent_id    TEXT NOT NULL,        -- which agent sent this
    trigger     TEXT NOT NULL,        -- "change" or "scheduled"
    parameters  JSONB,                -- machine parameters as key-value JSON
    created_at  TIMESTAMPTZ DEFAULT now()
);

-- Index for "show me the last N snapshots for asset X"
CREATE INDEX config_snapshots_asset_idx ON config_snapshots(asset_id, created_at DESC);

CREATE TABLE config_files (
    id          TEXT PRIMARY KEY,
    snapshot_id TEXT NOT NULL REFERENCES config_snapshots(id),
    name        TEXT NOT NULL,        -- filename: "program.cnc"
    checksum    TEXT NOT NULL,        -- "sha256:abc123..."
    size        INTEGER NOT NULL,
    content     BYTEA NOT NULL        -- raw file bytes
);
```

### Why store file content in PostgreSQL (BYTEA) instead of S3/MinIO?

An external object store (S3, MinIO) would add:
- Another service to deploy and maintain.
- A credential to manage.
- The risk of orphaned files (file exists in S3 but record is deleted from DB, or vice
  versa).

For configuration files — cutting programs, parameter tables, calibration data — the
expected sizes are kilobytes to low megabytes. PostgreSQL handles this comfortably.
The simplicity of "everything in one database" outweighs the benefits of external storage
at this scale.

### Why parameters are JSONB

Different machines have different parameters. A plasma cutter has `arc_voltage`,
`kerf_width`, `pierce_delay`. A CNC has `spindle_speed`, `feed_rate`, `tool_offset`.

A rigid schema with fixed columns would require a migration every time a new machine type
is added. JSONB stores any key-value map and supports indexing and querying on its contents.

### The snapshot transaction

```go
tx, err := s.db.BeginTx(r.Context(), nil)
defer tx.Rollback()  // no-op if Commit succeeds

// Insert snapshot header
tx.ExecContext(..., `INSERT INTO config_snapshots ...`)

// Insert each file
for _, f := range req.Files {
    content, _ := base64.StdEncoding.DecodeString(f.Content)
    tx.ExecContext(..., `INSERT INTO config_files ...`)
}

tx.Commit()
```

The snapshot and all its files are inserted in a single transaction. Either everything
is saved or nothing is. There will never be a snapshot with missing files.

### Why files are base64 in the HTTP request

HTTP bodies are text (JSON). Binary file content cannot be included directly in JSON.
Base64 encodes binary bytes as ASCII text, making it safe to embed in JSON. The
`config-agent` encodes the file before sending; `config-store` decodes it before storing
as raw bytes in BYTEA.

### The diff endpoint

```
GET /api/v1/diff?a={snapshot_id}&b={snapshot_id}
```

Response:
```json
{
  "a": { "id": "...", "asset_id": "plasma-01", "created_at": "..." },
  "b": { "id": "...", "asset_id": "plasma-01", "created_at": "..." },
  "parameters": {
    "changed": { "kerf_width": { "from": 1.2, "to": 1.3 } },
    "added":   { "gas_pressure": 6.5 },
    "removed": {}
  },
  "files": {
    "changed": ["program.cnc"],
    "added":   [],
    "removed": []
  }
}
```

This is the most valuable feature: given any two snapshots (from the same machine at
different times, or from two different machines), instantly see exactly what changed.
This is what turns "the part was bad today but good last week" into a solvable problem.

### API key authentication

Only `config-agent` calls the write endpoint. It is a machine-to-machine call on an
internal network. A static API key (`Authorization: Bearer <key>`) is the right tool:
simple, auditable, and requires no token refresh logic.

```go
func (s *Service) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
    return func(w http.ResponseWriter, r *http.Request) {
        if r.Header.Get("Authorization") != "Bearer "+s.cfg.APIKey {
            http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
            return
        }
        next(w, r)
    }
}
```

Only `POST /api/v1/snapshots` requires auth. Read endpoints (list, get, diff, download)
are unauthenticated — useful for dashboards and tools that only need to read data.

---

## 9. Service: `config-agent`

**Purpose:** Runs on the factory's internal network (close to the machines), monitors
configuration changes, and pushes snapshots to `config-store`. It is the field reporter.

**Stack:** Go + Modbus TCP + local filesystem. No database. No Redis. Just HTTP out.

### The two-ticker design

Each machine gets its own goroutine with two independent timers:

```go
changeTicker   := time.NewTicker(changeInterval)    // e.g. 30s
baselineTicker := time.NewTicker(baselineInterval)  // e.g. 1h

for {
    select {
    case <-changeTicker.C:
        collect current state
        compute checksum
        if checksum == lastChecksum { continue }  // nothing changed, skip
        push snapshot with trigger="change"
        lastChecksum = checksum

    case <-baselineTicker.C:
        collect current state
        push snapshot with trigger="scheduled"  // always push, no checksum check
        lastChecksum = checksum

    case <-ctx.Done():
        return
    }
}
```

**Why two tickers?**

The change ticker alone has a race condition: if a parameter changes and is reverted
between two polls, the change is never recorded.

The baseline ticker alone wastes storage: it sends a full snapshot every hour even when
nothing changed.

Together: the change ticker detects changes quickly (within 30 seconds). The baseline
ticker guarantees a complete record at least once per hour, regardless of changes. An
auditor can reconstruct the exact state of any machine at any point in time by looking
at the baseline snapshots.

### How change detection works

```go
func snapshotChecksum(params map[string]any, files []CollectedFile) string {
    h := sha256.New()
    // sort keys so the hash is deterministic regardless of map iteration order
    for _, k := range sortedKeys(params) {
        fmt.Fprintf(h, "%s=%v\n", k, params[k])
    }
    // sort files by name
    for _, f := range sortedByName(files) {
        fmt.Fprintf(h, "%s=%s\n", f.Name, f.Checksum)
    }
    return hex.EncodeToString(h.Sum(nil))
}
```

A SHA-256 hash of all parameter values and file checksums. If any single byte changes
anywhere in the machine's configuration, the checksum changes. This is O(n) in the
number of parameters and files — negligible for the sizes involved.

**Why sort before hashing?** Go maps have non-deterministic iteration order. Hashing
the same map twice without sorting would produce different hashes. Sorting keys first
guarantees that the same configuration always produces the same checksum.

### Collecting from two sources

Each machine entry in `machines.json` can have parameters from Modbus and/or files from
the local filesystem:

```json
{
  "id": "plasma-01",
  "change_interval": "30s",
  "parameters": {
    "host": "192.168.1.10", "port": 502, "slave_id": 1,
    "registers": [...]
  },
  "files": {
    "paths": ["/mnt/plasma-01/programs/*.cnc"]
  }
}
```

Both sources are optional. A machine with only parameters (no files) is valid. A machine
with only files (no Modbus) is also valid. The agent collects what is configured.

---

## 10. Patterns used throughout

### Fail fast at startup

Every service validates its critical dependencies before accepting any traffic:

```go
// In main.go
database, err := db.Open(cfg.DatabaseDSN)
if err != nil {
    log.Error("db connect", "err", err)
    os.Exit(1)  // die immediately, do not start the HTTP server
}
```

A service that starts with a broken database would accept requests and fail them all.
Failing fast makes the problem obvious immediately rather than silently degrading.

The only exception: `asset-registry` falls back to a Stub bus if Redis is unavailable.
This is a deliberate availability tradeoff — the registry still works without events,
it just does not publish them.

### Schema migration on startup

```go
//go:embed schema.sql
var schema string

// In main.go, after connecting to the database:
database.Exec(schema)
```

The schema SQL uses `CREATE TABLE IF NOT EXISTS` and `CREATE INDEX IF NOT EXISTS`.
Running it on every startup is safe — it is idempotent. This eliminates the need for
a migration tool for simple cases. No extra binary, no migration state table, no
migration files to keep track of.

### Graceful shutdown via context cancellation

The OS sends SIGINT (Ctrl+C) or SIGTERM (docker stop). The main function catches these:

```go
ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
defer stop()
```

This context is passed to every long-running operation: the HTTP server, the bus
subscriber loop, the polling goroutines. When the signal arrives, `ctx.Done()` closes,
and everything starts winding down cooperatively. The HTTP server finishes in-flight
requests. The bus subscriber stops after the current 2-second XREADGROUP block. Pollers
stop on their next tick.

### IDs via `crypto/rand`

```go
func newID() string {
    b := make([]byte, 8)
    rand.Read(b)
    return hex.EncodeToString(b)  // 16 hex chars
}
```

**Why not UUIDs?** UUIDs are 36 chars with hyphens. 16 hex chars convey the same
entropy (64 bits) with less noise in logs and URLs. The collision probability at the
scale this system operates is negligible (birthday paradox: need ~4 billion IDs to have
a 50% chance of collision with 64 bits).

**Why `crypto/rand` and not `math/rand`?** `math/rand` is deterministic if seeded the
same way and is not safe for IDs (predictable). `crypto/rand` reads from the OS entropy
pool and is unpredictable.

### Structured logging

```go
log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

log.Info("asset created", "id", a.ID, "name", a.Name, "type", a.Type)
// → {"time":"2026-07-01T...","level":"INFO","msg":"asset created","id":"a3f1c9d2","name":"plasma-01","type":"machine"}
```

Every log line is JSON with named fields. This means logs can be ingested by any log
aggregator (Loki, Elasticsearch, CloudWatch) and queried with structured filters:
`level=ERROR` or `id=a3f1c9d2`. Human-readable strings are difficult to parse reliably
at scale.

---

## 11. Data flow: end to end

### Telemetry path

```
1. plasma-01 stores arc voltage in Modbus register 100
2. telemetry-ingestor polls register 100 every 500ms
3. Reads raw bytes: [0x43 0x0E 0x66 0x66] (float32 big-endian → 142.4V)
4. Applies scale (1.0, no change)
5. Builds: TelemetryPayload{DeviceID:"plasma-01", Readings:[{Name:"arc_voltage", Value:142.4, Unit:"V"}]}
6. Wraps in Event{Source:"telemetry-ingestor", Type:"telemetry.reading", Payload:...}
7. XADD oxkern:telemetry
8. alert-dispatcher reads via XREADGROUP, checks if 142.4V exceeds threshold
9. metrics-exporter reads via XREADGROUP, exposes to Prometheus
```

### Asset creation path

```
1. Engineer calls: POST /api/v1/assets {"name":"plasma-01","type":"machine"}
2. asset-registry generates ID: "a3f1c9d2"
3. INSERT INTO assets (id="a3f1c9d2", name="plasma-01", type="machine")
4. XADD oxkern:audit Event{Type:"asset.created", Payload:{"id":"a3f1c9d2",...}}
5. Return 201: {"id":"a3f1c9d2","name":"plasma-01","type":"machine"}
6. Any subscriber of oxkern:audit learns about the new asset
```

### Configuration snapshot path

```
1. config-agent polls plasma-01 Modbus every 30s
2. Reads parameters: {kerf_width: 1.2, pierce_delay: 0.3, gas_pressure: 5.0}
3. Reads files: /mnt/plasma-01/programs/cut-profile-A.cnc
4. Computes checksum of all parameters + file checksums
5. Checksum differs from last snapshot → change detected
6. HTTP POST config-store/api/v1/snapshots with Authorization header
7. config-store runs transaction: INSERT snapshot + INSERT files
8. XADD oxkern:configs Event{Type:"config.snapshot.received", Payload:{snapshot_id, asset_id}}
9. Engineer queries: GET /api/v1/diff?a=<yesterday>&b=<today>
10. Response: kerf_width changed from 1.2 to 1.3, cut-profile-A.cnc content changed
```

---

## 12. Adding a new service

Follow these steps to add a new service (e.g. `alert-dispatcher`):

1. **Create the directory and files:**
   ```
   cmd/alert-dispatcher/
     main.go      ← load config, wire dependencies, start service
     service.go   ← HTTP server, routes, handlers
   ```

2. **Follow the pattern from `asset-registry`:**
   - `Config` embeds `config.Base` and adds service-specific fields
   - `Service` struct holds `cfg`, `bus`, `log`, `mux`
   - `newService()` wires everything and calls `s.routes()`
   - `Run(ctx)` starts the HTTP server with graceful shutdown
   - Always register `GET /healthz`

3. **Subscribe to a stream:**
   ```go
   go func() {
       s.bus.Subscribe(ctx, "oxkern:telemetry", "alert-dispatcher", "worker-1",
           func(ctx context.Context, ev event.Event) error {
               if ev.Type != "telemetry.reading" {
                   return nil
               }
               var payload TelemetryPayload
               ev.Decode(&payload)
               // check thresholds, send alerts
               return nil
           },
       )
   }()
   ```

4. **Add to `Taskfile.yml`:**
   ```yaml
   SERVICES:
     - asset-registry
     - telemetry-ingestor
     - alert-dispatcher   # add here
   ```

5. **Add to `docker-compose.yml`** following the pattern of existing services.

6. **Write tests.** Unit tests for pure functions. Integration tests (build tag `integration`)
   for anything that touches Redis or PostgreSQL, using the helpers in `internal/testutil/`.

---

## 13. Glossary

| Term | Meaning |
|---|---|
| **Modbus TCP** | Industrial communication protocol. Almost every PLC and sensor speaks it. |
| **Register** | A 16-bit memory address on a Modbus device. The data lives here. |
| **Holding register** | Read/write register. Stores settings and state. |
| **Input register** | Read-only register. Stores live measurements. |
| **Redis Streams** | A persistent, ordered log of messages in Redis. Like Kafka, but simpler. |
| **XADD** | Redis command to append a message to a stream. |
| **XREADGROUP** | Redis command to read messages from a stream via a consumer group. |
| **Consumer group** | A named group of consumers sharing a stream. Each message goes to one consumer in the group. |
| **ACK** | Acknowledge: tell Redis the message was processed successfully. |
| **Event envelope** | The shared wrapper (`Event` struct) around every message on the bus. |
| **Stub** | A fake implementation of `Bus` that does nothing. Used in tests and local dev. |
| **JSONB** | PostgreSQL's binary JSON column type. Supports indexing and querying inside the JSON. |
| **BYTEA** | PostgreSQL binary column. Stores raw bytes (file content). |
| **DSN** | Data Source Name. The connection string for a database, e.g. `postgres://user:pass@host/db`. |
| **Graceful shutdown** | Finishing in-flight work before stopping. The opposite of killing a process mid-request. |
| **Idempotent** | Safe to call multiple times — produces the same result each time. `CREATE TABLE IF NOT EXISTS` is idempotent. |
| **Consumer group** | A named group in Redis Streams. Messages are distributed across consumers in the group. Each message is processed by exactly one consumer. |
| **At-least-once delivery** | A guarantee that every message will be processed at least once. If processing fails before ACK, the message is redelivered. |
