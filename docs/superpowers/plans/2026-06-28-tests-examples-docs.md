# Tests, Examples, and Docs — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add unit and integration tests, a Go subscriber example, an HTTP request file, an API reference doc, three ADRs, and fix README inconsistencies.

**Architecture:** Build-tagged test separation — unit tests run via `go test ./...` with no Docker; integration tests run via `go test -tags integration ./...` and require Docker. A shared `internal/testutil/` package provides `StartPostgres` and `StartRedis` helpers used by handler and bus tests. Examples live in `cmd/examples/` (Go) and `docs/examples/` (HTTP).

**Tech Stack:** Go 1.25, `github.com/testcontainers/testcontainers-go`, `net/http/httptest`, `database/sql` + `pgx` driver (already in go.mod via `jackc/pgx/v5/stdlib`)

## Global Constraints

- No new external dependencies beyond `testcontainers-go` (test-only)
- No testify or assertion libraries — use stdlib `testing` only
- Build tag syntax: `//go:build integration` (not the old `// +build` form)
- `go test ./...` must pass without Docker; handler tests call `t.Skipf` if Docker is unavailable
- `go test -tags integration ./...` requires Docker
- All new Go files match their package name; `cmd/asset-registry` test files use `package main`
- Module path: `github.com/OXKERN/oxkern-infra`

---

## File Map

**Create:**
- `internal/testutil/db.go` — `StartPostgres(t, schema) *sql.DB`
- `internal/testutil/redis.go` — `StartRedis(t) *bus.Redis`
- `internal/event/event_test.go` — unit tests for event.New, Decode, ID uniqueness
- `internal/config/config_test.go` — unit tests for Env, Load
- `internal/bus/stub_test.go` — unit tests for Stub.Publish and Stub.Subscribe
- `internal/bus/redis_integration_test.go` — integration test for Redis publish/subscribe round-trip
- `cmd/asset-registry/handlers_test.go` — handler tests via httptest + real Postgres from testutil
- `cmd/asset-registry/service_integration_test.go` — full HTTP server integration test
- `cmd/telemetry-ingestor/poller_test.go` — unit tests for convertRaw, registerCount, loadDevices
- `cmd/examples/telemetry-subscriber/main.go` — runnable Redis consumer reference
- `docs/examples/asset-registry.http` — REST Client format HTTP examples
- `docs/api/asset-registry.md` — full API reference

**Modify:**
- `Taskfile.yml` — add `test:integration` task
- `go.mod` / `go.sum` — add testcontainers-go

**Create (docs):**
- `docs/adr/001-stdlib-http.md`
- `docs/adr/002-redis-streams.md`
- `docs/adr/003-no-orm.md`

**Modify (docs):**
- `README.md` — fix ports (8080→9191, 8082→9191), fix "REST CRUD" description, add test:integration task, link to API reference

---

### Task 1: Add testcontainers-go and create shared testutil package

**Files:**
- Create: `internal/testutil/db.go`
- Create: `internal/testutil/redis.go`
- Modify: `go.mod`, `go.sum`

**Interfaces:**
- Produces: `testutil.StartPostgres(t *testing.T, schema string) *sql.DB` — used by Tasks 4 and 5
- Produces: `testutil.StartRedis(t *testing.T) *bus.Redis` — used by Task 5

- [ ] **Step 1: Add testcontainers-go dependency**

```bash
go get github.com/testcontainers/testcontainers-go@v0.33.0
go mod tidy
```

Expected: `go.mod` updated with `testcontainers-go`, `go.sum` updated. No compile errors.

- [ ] **Step 2: Create `internal/testutil/db.go`**

```go
package testutil

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// StartPostgres starts a Postgres 16 container, applies schema, and returns a ready *sql.DB.
// Skips the test if Docker is unavailable. Registers t.Cleanup to terminate the container.
func StartPostgres(t *testing.T, schema string) *sql.DB {
	t.Helper()
	ctx := context.Background()

	req := testcontainers.ContainerRequest{
		Image:        "postgres:16-alpine",
		ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_USER":     "test",
			"POSTGRES_PASSWORD": "test",
			"POSTGRES_DB":       "testdb",
		},
		WaitingFor: wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).
			WithStartupTimeout(30 * time.Second),
	}

	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Skipf("docker unavailable: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })

	host, err := c.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := c.MappedPort(ctx, "5432")
	if err != nil {
		t.Fatal(err)
	}

	dsn := fmt.Sprintf("postgres://test:test@%s:%s/testdb?sslmode=disable", host, port.Port())
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if err := db.PingContext(ctx); err == nil {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if _, err := db.ExecContext(ctx, schema); err != nil {
		t.Fatalf("apply schema: %v", err)
	}
	return db
}
```

- [ ] **Step 3: Create `internal/testutil/redis.go`**

```go
package testutil

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// StartRedis starts a Redis 7 container and returns a connected *bus.Redis.
// Skips the test if Docker is unavailable. Registers t.Cleanup to terminate the container.
func StartRedis(t *testing.T) *bus.Redis {
	t.Helper()
	ctx := context.Background()

	req := testcontainers.ContainerRequest{
		Image:        "redis:7-alpine",
		ExposedPorts: []string{"6379/tcp"},
		WaitingFor: wait.ForLog("Ready to accept connections").
			WithStartupTimeout(30 * time.Second),
	}

	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Skipf("docker unavailable: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })

	host, err := c.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := c.MappedPort(ctx, "6379")
	if err != nil {
		t.Fatal(err)
	}

	addr := fmt.Sprintf("%s:%s", host, port.Port())
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	b, err := bus.NewRedis(addr, log)
	if err != nil {
		t.Fatalf("redis connect: %v", err)
	}
	return b
}
```

- [ ] **Step 4: Verify the package compiles**

```bash
go build ./internal/testutil/
```

Expected: exits 0, no output.

- [ ] **Step 5: Commit**

```bash
git add internal/testutil/ go.mod go.sum
git commit -m "test: add testutil package with StartPostgres and StartRedis helpers"
```

---

### Task 2: Unit tests for internal packages

**Files:**
- Create: `internal/event/event_test.go`
- Create: `internal/config/config_test.go`
- Create: `internal/bus/stub_test.go`

**Interfaces:**
- Consumes: `event.New(source, typ string, payload any) (event.Event, error)`
- Consumes: `event.Event.Decode(dst any) error`
- Consumes: `config.Env(key, def string) string`
- Consumes: `config.Load(prefix string) config.Base` — returns `Base{HTTPAddr, RedisAddr, DatabaseDSN, ShutdownTimeout}`
- Consumes: `bus.NewStub(log *slog.Logger) *bus.Stub`
- Consumes: `bus.Handler` — type `func(ctx context.Context, ev event.Event) error`

- [ ] **Step 1: Create `internal/event/event_test.go`**

```go
package event_test

import (
	"testing"

	"github.com/OXKERN/oxkern-infra/internal/event"
)

func TestNew_populatesAllFields(t *testing.T) {
	type payload struct {
		Value int `json:"value"`
	}
	ev, err := event.New("test-source", "test.type", payload{Value: 42})
	if err != nil {
		t.Fatal(err)
	}
	if ev.ID == "" {
		t.Error("ID must not be empty")
	}
	if ev.Source != "test-source" {
		t.Errorf("Source: got %q, want %q", ev.Source, "test-source")
	}
	if ev.Type != "test.type" {
		t.Errorf("Type: got %q, want %q", ev.Type, "test.type")
	}
	if ev.Timestamp.IsZero() {
		t.Error("Timestamp must not be zero")
	}
	if len(ev.Payload) == 0 {
		t.Error("Payload must not be empty")
	}
}

func TestNew_decodeRoundtrip(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}
	ev, err := event.New("src", "type", payload{Name: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	var got payload
	if err := ev.Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "hello" {
		t.Fatalf("Decode: got %q, want %q", got.Name, "hello")
	}
}

func TestNew_idsAreUnique(t *testing.T) {
	ev1, _ := event.New("s", "t", nil)
	ev2, _ := event.New("s", "t", nil)
	if ev1.ID == ev2.ID {
		t.Errorf("expected unique IDs, both got %q", ev1.ID)
	}
}
```

- [ ] **Step 2: Run and verify**

```bash
go test ./internal/event/ -v
```

Expected: 3 tests PASS.

- [ ] **Step 3: Create `internal/config/config_test.go`**

```go
package config_test

import (
	"os"
	"testing"

	"github.com/OXKERN/oxkern-infra/internal/config"
)

func TestEnv_returnsDefault(t *testing.T) {
	got := config.Env("OXKERN_TEST_DEFINITELY_UNSET_XYZ", "fallback")
	if got != "fallback" {
		t.Fatalf("got %q, want %q", got, "fallback")
	}
}

func TestEnv_returnsSetValue(t *testing.T) {
	const key = "OXKERN_TEST_VAR_ALPHA"
	os.Setenv(key, "value123")
	defer os.Unsetenv(key)

	got := config.Env(key, "fallback")
	if got != "value123" {
		t.Fatalf("got %q, want %q", got, "value123")
	}
}

func TestLoad_defaultHTTPAddr(t *testing.T) {
	cfg := config.Load("OXKERN_TEST_SVC")
	if cfg.HTTPAddr != ":9191" {
		t.Fatalf("HTTPAddr: got %q, want %q", cfg.HTTPAddr, ":9191")
	}
}

func TestLoad_defaultRedisAddr(t *testing.T) {
	cfg := config.Load("OXKERN_TEST_SVC")
	if cfg.RedisAddr != "localhost:6379" {
		t.Fatalf("RedisAddr: got %q, want %q", cfg.RedisAddr, "localhost:6379")
	}
}

func TestLoad_overridesHTTPAddr(t *testing.T) {
	const key = "OXKERN_TEST_SVC_HTTP_ADDR"
	os.Setenv(key, ":8080")
	defer os.Unsetenv(key)

	cfg := config.Load("OXKERN_TEST_SVC")
	if cfg.HTTPAddr != ":8080" {
		t.Fatalf("HTTPAddr: got %q, want %q", cfg.HTTPAddr, ":8080")
	}
}
```

- [ ] **Step 4: Run and verify**

```bash
go test ./internal/config/ -v
```

Expected: 5 tests PASS.

- [ ] **Step 5: Create `internal/bus/stub_test.go`**

```go
package bus_test

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/event"
)

func TestStub_PublishReturnsNil(t *testing.T) {
	b := bus.NewStub(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	ev, _ := event.New("test", "test.event", nil)
	if err := b.Publish(context.Background(), "test:stream", ev); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestStub_SubscribeBlocksUntilCancel(t *testing.T) {
	b := bus.NewStub(slog.New(slog.NewTextHandler(os.Stderr, nil)))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := b.Subscribe(ctx, "stream", "group", "consumer", func(_ context.Context, _ event.Event) error {
		return nil
	})
	if err != context.DeadlineExceeded {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
}
```

- [ ] **Step 6: Run and verify**

```bash
go test ./internal/bus/ -v
```

Expected: 2 tests PASS.

- [ ] **Step 7: Commit**

```bash
git add internal/event/event_test.go internal/config/config_test.go internal/bus/stub_test.go
git commit -m "test: unit tests for event, config, and bus stub packages"
```

---

### Task 3: Unit tests for telemetry-ingestor poller

**Files:**
- Create: `cmd/telemetry-ingestor/poller_test.go`

**Interfaces:**
- Consumes: `convertRaw(data []byte, dataType string) float64` — defined in `poller.go`
- Consumes: `registerCount(dataType string) uint16` — defined in `poller.go`
- Consumes: `loadDevices(path string) ([]DeviceConfig, error)` — defined in `poller.go`
- `DeviceConfig.Registers[i].Scale float64` and `.DataType string` — checked for defaults

- [ ] **Step 1: Create `cmd/telemetry-ingestor/poller_test.go`**

```go
package main

import (
	"encoding/binary"
	"math"
	"os"
	"testing"
)

func TestConvertRaw_uint16(t *testing.T) {
	data := []byte{0x00, 0x2A} // big-endian 42
	if got := convertRaw(data, "uint16"); got != 42.0 {
		t.Fatalf("got %v, want 42.0", got)
	}
}

func TestConvertRaw_int16_negative(t *testing.T) {
	data := []byte{0xFF, 0xFF} // two's complement -1
	if got := convertRaw(data, "int16"); got != -1.0 {
		t.Fatalf("got %v, want -1.0", got)
	}
}

func TestConvertRaw_uint32(t *testing.T) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, 70000)
	if got := convertRaw(b, "uint32"); got != 70000.0 {
		t.Fatalf("got %v, want 70000.0", got)
	}
}

func TestConvertRaw_int32_negative(t *testing.T) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(int32(-1000)))
	if got := convertRaw(b, "int32"); got != -1000.0 {
		t.Fatalf("got %v, want -1000.0", got)
	}
}

func TestConvertRaw_float32(t *testing.T) {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, math.Float32bits(142.5))
	want := float64(float32(142.5))
	if got := convertRaw(b, "float32"); got != want {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestConvertRaw_unknownDefaultsToUint16(t *testing.T) {
	data := []byte{0x01, 0x00} // big-endian 256
	if got := convertRaw(data, "unknown"); got != 256.0 {
		t.Fatalf("got %v, want 256.0", got)
	}
}

func TestRegisterCount(t *testing.T) {
	cases := []struct {
		dataType string
		want     uint16
	}{
		{"uint16", 1},
		{"int16", 1},
		{"uint32", 2},
		{"int32", 2},
		{"float32", 2},
		{"", 1},
		{"unknown", 1},
	}
	for _, tc := range cases {
		if got := registerCount(tc.dataType); got != tc.want {
			t.Errorf("registerCount(%q) = %d, want %d", tc.dataType, got, tc.want)
		}
	}
}

func TestLoadDevices_parsesAndAppliesDefaults(t *testing.T) {
	const content = `{
  "devices": [
    {
      "id": "dev-01",
      "host": "192.168.1.1",
      "port": 502,
      "slave_id": 1,
      "poll_interval": "1s",
      "registers": [
        {"address": 100, "type": "holding", "name": "voltage", "unit": "V"}
      ]
    }
  ]
}`
	f, err := os.CreateTemp(t.TempDir(), "devices*.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(content); err != nil {
		t.Fatal(err)
	}
	f.Close()

	devices, err := loadDevices(f.Name())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(devices) != 1 {
		t.Fatalf("got %d devices, want 1", len(devices))
	}
	d := devices[0]
	if d.ID != "dev-01" {
		t.Errorf("ID: got %q, want %q", d.ID, "dev-01")
	}
	if d.Registers[0].Scale != 1.0 {
		t.Errorf("Scale default: got %v, want 1.0", d.Registers[0].Scale)
	}
	if d.Registers[0].DataType != "uint16" {
		t.Errorf("DataType default: got %q, want %q", d.Registers[0].DataType, "uint16")
	}
}

func TestLoadDevices_missingFile(t *testing.T) {
	_, err := loadDevices("/nonexistent/path/devices.json")
	if err == nil {
		t.Fatal("expected error for missing file, got nil")
	}
}
```

- [ ] **Step 2: Run and verify**

```bash
go test ./cmd/telemetry-ingestor/ -v -run "TestConvert|TestRegister|TestLoad"
```

Expected: 9 tests PASS.

- [ ] **Step 3: Commit**

```bash
git add cmd/telemetry-ingestor/poller_test.go
git commit -m "test: unit tests for telemetry-ingestor poller (convertRaw, registerCount, loadDevices)"
```

---

### Task 4: Handler tests for asset-registry

**Files:**
- Create: `cmd/asset-registry/handlers_test.go`

**Interfaces:**
- Consumes: `testutil.StartPostgres(t *testing.T, schema string) *sql.DB`
- Consumes: `newService(cfg Config, db *sql.DB, b bus.Bus, log *slog.Logger) *Service`
- Consumes: `Service.mux *http.ServeMux` (unexported field; accessible because test is `package main`)
- Consumes: `Asset{ID, Name, Type string}` from `service.go`
- Consumes: `Config{Base config.Base}` from `main.go`

- [ ] **Step 1: Create `cmd/asset-registry/handlers_test.go`**

```go
package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/config"
	"github.com/OXKERN/oxkern-infra/internal/testutil"
)

//go:embed schema.sql
var testSchema string

func newTestService(t *testing.T) *Service {
	t.Helper()
	db := testutil.StartPostgres(t, testSchema)
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	cfg := Config{Base: config.Base{HTTPAddr: ":0"}}
	return newService(cfg, db, bus.NewStub(log), log)
}

func TestListAssets_emptyDB(t *testing.T) {
	svc := newTestService(t)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/assets", nil)
	rr := httptest.NewRecorder()
	svc.mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status: got %d, want 200", rr.Code)
	}
	var assets []Asset
	if err := json.NewDecoder(rr.Body).Decode(&assets); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(assets) != 0 {
		t.Fatalf("got %d assets, want 0", len(assets))
	}
}

func TestCreateAsset_returnsCreated(t *testing.T) {
	svc := newTestService(t)

	body := bytes.NewBufferString(`{"name":"plasma-01","type":"machine"}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/assets", body)
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	svc.mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("status: got %d, want 201", rr.Code)
	}
	var a Asset
	if err := json.NewDecoder(rr.Body).Decode(&a); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if a.ID == "" {
		t.Error("ID must not be empty")
	}
	if a.Name != "plasma-01" {
		t.Errorf("Name: got %q, want %q", a.Name, "plasma-01")
	}
	if a.Type != "machine" {
		t.Errorf("Type: got %q, want %q", a.Type, "machine")
	}
}

func TestGetAsset_notFound(t *testing.T) {
	svc := newTestService(t)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/assets/nonexistent-id", nil)
	rr := httptest.NewRecorder()
	svc.mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("status: got %d, want 404", rr.Code)
	}
}

func TestGetAsset_found(t *testing.T) {
	svc := newTestService(t)

	// Create first
	body := bytes.NewBufferString(`{"name":"cnc-01","type":"machine"}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/assets", body)
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	svc.mux.ServeHTTP(rr, req)
	var created Asset
	json.NewDecoder(rr.Body).Decode(&created)

	// Then fetch by ID
	req = httptest.NewRequest(http.MethodGet, "/api/v1/assets/"+created.ID, nil)
	rr = httptest.NewRecorder()
	svc.mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status: got %d, want 200", rr.Code)
	}
	var got Asset
	json.NewDecoder(rr.Body).Decode(&got)
	if got.ID != created.ID {
		t.Errorf("ID: got %q, want %q", got.ID, created.ID)
	}
	if got.Name != "cnc-01" {
		t.Errorf("Name: got %q, want %q", got.Name, "cnc-01")
	}
}

func TestCreateAsset_badJSON(t *testing.T) {
	svc := newTestService(t)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/assets", bytes.NewBufferString(`not-json`))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	svc.mux.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status: got %d, want 400", rr.Code)
	}
}
```

- [ ] **Step 2: Run and verify (skips if Docker unavailable)**

```bash
go test ./cmd/asset-registry/ -v -run "TestListAssets|TestCreateAsset|TestGetAsset"
```

Expected: 5 tests PASS (or SKIP if Docker is not available).

- [ ] **Step 3: Commit**

```bash
git add cmd/asset-registry/handlers_test.go
git commit -m "test: handler tests for asset-registry using httptest and testutil.StartPostgres"
```

---

### Task 5: Integration tests (build tag: integration)

**Files:**
- Create: `internal/bus/redis_integration_test.go`
- Create: `cmd/asset-registry/service_integration_test.go`

**Interfaces:**
- Consumes: `testutil.StartRedis(t *testing.T) *bus.Redis`
- Consumes: `testutil.StartPostgres(t *testing.T, schema string) *sql.DB`
- Consumes: `bus.Redis.Publish(ctx, stream, ev)` and `bus.Redis.Subscribe(ctx, stream, group, consumer, handler)`
- Consumes: `schema string` — embedded var from `cmd/asset-registry/main.go` (same package, accessible)
- Consumes: `newService`, `Config`, `Asset` from `cmd/asset-registry/`

- [ ] **Step 1: Create `internal/bus/redis_integration_test.go`**

```go
//go:build integration

package bus_test

import (
	"context"
	"testing"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/event"
	"github.com/OXKERN/oxkern-infra/internal/testutil"
)

func TestRedis_PublishSubscribeRoundtrip(t *testing.T) {
	b := testutil.StartRedis(t)

	ev, err := event.New("test-source", "test.event", map[string]string{"key": "val"})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	received := make(chan event.Event, 1)
	go func() {
		_ = b.Subscribe(ctx, "test:pubsub:stream", "test-group", "consumer-1",
			func(_ context.Context, got event.Event) error {
				received <- got
				return nil
			},
		)
	}()

	time.Sleep(100 * time.Millisecond) // wait for Subscribe to register the consumer group

	if err := b.Publish(ctx, "test:pubsub:stream", ev); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-received:
		if got.ID != ev.ID {
			t.Errorf("ID: got %q, want %q", got.ID, ev.ID)
		}
		if got.Source != ev.Source {
			t.Errorf("Source: got %q, want %q", got.Source, ev.Source)
		}
		if got.Type != ev.Type {
			t.Errorf("Type: got %q, want %q", got.Type, ev.Type)
		}
	case <-ctx.Done():
		t.Fatal("timeout: no event received within 10s")
	}
}

func TestRedis_SubscribeReturnsOnCtxCancel(t *testing.T) {
	b := testutil.StartRedis(t)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	err := b.Subscribe(ctx, "test:cancel:stream", "grp", "c1", func(_ context.Context, _ event.Event) error {
		return nil
	})
	if err != context.DeadlineExceeded && err != context.Canceled {
		t.Fatalf("got %v, want context error", err)
	}
}
```

- [ ] **Step 2: Create `cmd/asset-registry/service_integration_test.go`**

```go
//go:build integration

package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/config"
	"github.com/OXKERN/oxkern-infra/internal/testutil"
)

func TestService_HTTPRoundtrip(t *testing.T) {
	db := testutil.StartPostgres(t, schema) // schema embedded in main.go
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	cfg := Config{Base: config.Base{HTTPAddr: ":0"}}
	svc := newService(cfg, db, bus.NewStub(log), log)

	ts := httptest.NewServer(svc.mux)
	defer ts.Close()

	// POST — create asset
	resp, err := ts.Client().Post(
		ts.URL+"/api/v1/assets",
		"application/json",
		bytes.NewBufferString(`{"name":"laser-01","type":"machine"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST status: got %d, want 201", resp.StatusCode)
	}
	var created Asset
	json.NewDecoder(resp.Body).Decode(&created)

	// GET — fetch by ID
	resp2, err := ts.Client().Get(ts.URL + "/api/v1/assets/" + created.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("GET status: got %d, want 200", resp2.StatusCode)
	}
	var fetched Asset
	json.NewDecoder(resp2.Body).Decode(&fetched)
	if fetched.ID != created.ID {
		t.Errorf("ID mismatch: got %q, want %q", fetched.ID, created.ID)
	}

	// GET — list all
	resp3, err := ts.Client().Get(ts.URL + "/api/v1/assets")
	if err != nil {
		t.Fatal(err)
	}
	defer resp3.Body.Close()
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("LIST status: got %d, want 200", resp3.StatusCode)
	}
	var assets []Asset
	json.NewDecoder(resp3.Body).Decode(&assets)
	if len(assets) != 1 {
		t.Fatalf("got %d assets in list, want 1", len(assets))
	}
	if assets[0].Name != "laser-01" {
		t.Errorf("Name: got %q, want %q", assets[0].Name, "laser-01")
	}
}
```

- [ ] **Step 3: Run integration tests**

```bash
go test -tags integration ./internal/bus/ -v -run TestRedis
go test -tags integration ./cmd/asset-registry/ -v -run TestService
```

Expected: all tests PASS.

- [ ] **Step 4: Confirm unit tests still pass without the tag**

```bash
go test ./...
```

Expected: PASS (integration tests excluded; handler tests skip if Docker is unavailable).

- [ ] **Step 5: Commit**

```bash
git add internal/bus/redis_integration_test.go cmd/asset-registry/service_integration_test.go
git commit -m "test: integration tests for Redis bus and asset-registry service (requires Docker)"
```

---

### Task 6: Add test:integration task to Taskfile

**Files:**
- Modify: `Taskfile.yml`

**Context:** The `test` task already exists (`go test ./...`). Only `test:integration` is missing.

- [ ] **Step 1: Add `test:integration` after the existing `test` task in `Taskfile.yml`**

Find this block:
```yaml
  test:
    desc: Run all tests
    cmds:
      - go test ./...
```

Add immediately after:
```yaml
  test:integration:
    desc: Run all tests including integration tests (requires Docker)
    cmds:
      - go test -tags integration ./...
```

- [ ] **Step 2: Verify**

```bash
task test
task test:integration
```

Expected: both commands run without errors.

- [ ] **Step 3: Commit**

```bash
git add Taskfile.yml
git commit -m "chore: add task test:integration to Taskfile"
```

---

### Task 7: Go subscriber example

**Files:**
- Create: `cmd/examples/telemetry-subscriber/main.go`

**Interfaces:**
- Consumes: `bus.NewRedis(addr string, log *slog.Logger) (*bus.Redis, error)`
- Consumes: `bus.Handler` — type `func(ctx context.Context, ev event.Event) error`
- Consumes: `event.Event.Decode(dst any) error`
- Consumes: `config.Env(key, def string) string`

- [ ] **Step 1: Create `cmd/examples/telemetry-subscriber/main.go`**

```go
// telemetry-subscriber is a reference consumer for the oxkern:telemetry Redis Stream.
// Run it alongside a live telemetry-ingestor to see readings printed to stdout.
//
// Configuration:
//
//	REDIS_ADDR — Redis address (default localhost:6379)
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/config"
	"github.com/OXKERN/oxkern-infra/internal/event"
)

type reading struct {
	Name  string  `json:"name"`
	Value float64 `json:"value"`
	Unit  string  `json:"unit"`
}

type telemetryPayload struct {
	DeviceID string    `json:"device_id"`
	Readings []reading `json:"readings"`
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	addr := config.Env("REDIS_ADDR", "localhost:6379")
	b, err := bus.NewRedis(addr, log)
	if err != nil {
		log.Error("redis connect", "addr", addr, "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("subscribed", "stream", "oxkern:telemetry", "group", "example-group")

	if err := b.Subscribe(ctx, "oxkern:telemetry", "example-group", "example-consumer", onEvent(log)); err != nil && err != context.Canceled {
		log.Error("subscribe error", "err", err)
		os.Exit(1)
	}
}

func onEvent(log *slog.Logger) bus.Handler {
	return func(_ context.Context, ev event.Event) error {
		var p telemetryPayload
		if err := ev.Decode(&p); err != nil {
			return err
		}
		for _, r := range p.Readings {
			log.Info("reading",
				"device", p.DeviceID,
				"name", r.Name,
				"value", r.Value,
				"unit", r.Unit,
			)
		}
		return nil
	}
}
```

- [ ] **Step 2: Build to verify it compiles**

```bash
go build ./cmd/examples/telemetry-subscriber/
```

Expected: exits 0, no output. Binary created in current directory (clean it up or add to .gitignore if needed).

- [ ] **Step 3: Commit**

```bash
git add cmd/examples/telemetry-subscriber/main.go
git commit -m "example: add telemetry-subscriber reference consumer for oxkern:telemetry stream"
```

---

### Task 8: HTTP examples and API reference docs

**Files:**
- Create: `docs/examples/asset-registry.http`
- Create: `docs/api/asset-registry.md`

- [ ] **Step 1: Create `docs/examples/asset-registry.http`**

```http
### Health check
GET http://localhost:9191/healthz
Accept: application/json

###

### List all assets
GET http://localhost:9191/api/v1/assets
Accept: application/json

###

### Create an asset — copy the returned "id" for the GET request below
POST http://localhost:9191/api/v1/assets
Content-Type: application/json

{
  "name": "plasma-01",
  "type": "machine"
}

###

### Get asset by ID — replace <id> with the value from the create response
GET http://localhost:9191/api/v1/assets/<id>
Accept: application/json
```

- [ ] **Step 2: Create `docs/api/asset-registry.md`**

Write the file with these sections (write it verbatim):

```
# asset-registry API Reference

Base URL: `http://localhost:9191` (set via `ASSET_REGISTRY_HTTP_ADDR`)

All endpoints accept and return `application/json`. No authentication required.

---

## GET /healthz

Returns service health.

**Response 200**
```json
{"status":"ok","time":"2025-04-10T14:32:00Z"}
```

---

## GET /api/v1/assets

Returns all assets ordered by creation time. Returns `[]` when empty.

**Response 200**
```json
[
  {"id":"a3f1c9d2e4b60018","name":"plasma-01","type":"machine"},
  {"id":"b7e2d3a1f5c90027","name":"sensor-temp-01","type":"sensor"}
]
```

---

## POST /api/v1/assets

Creates a new asset.

**Request body**
```json
{"name":"plasma-01","type":"machine"}
```

| Field  | Type   | Description                              |
|--------|--------|------------------------------------------|
| `name` | string | Human-readable asset name                |
| `type` | string | `"machine"`, `"sensor"`, or `"line"`     |

**Response 201 Created**
```json
{"id":"a3f1c9d2e4b60018","name":"plasma-01","type":"machine"}
```

The `id` is a randomly generated 16-character hex string.

**Response 400** — body is not valid JSON
```json
{"error":"bad request"}
```

---

## GET /api/v1/assets/{id}

Returns a single asset by ID.

**Response 200**
```json
{"id":"a3f1c9d2e4b60018","name":"plasma-01","type":"machine"}
```

**Response 404**
```json
{"error":"not found"}
```

---

## Error envelope

All error responses use this shape:

```json
{"error":"<message>"}
```

| Status | Meaning                                        |
|--------|------------------------------------------------|
| `400`  | Request body could not be parsed               |
| `404`  | Asset ID does not exist                        |
| `500`  | Unexpected server error (check service logs)   |

---

## Environment variables

| Variable                        | Default                                                                           | Description                      |
|---------------------------------|-----------------------------------------------------------------------------------|----------------------------------|
| `ASSET_REGISTRY_HTTP_ADDR`      | `:9191`                                                                           | TCP address the service listens on |
| `ASSET_REGISTRY_DATABASE_DSN`   | `postgres://oxkern:oxkern@localhost:5433/asset_registry?sslmode=disable`          | PostgreSQL connection string     |
| `REDIS_ADDR`                    | `localhost:6379`                                                                  | Redis address (event bus)        |
| `LOG_LEVEL`                     | `info`                                                                            | `debug` / `info` / `warn` / `error` |

---

## curl examples

```bash
# Health check
curl localhost:9191/healthz

# List assets
curl localhost:9191/api/v1/assets

# Create an asset
curl -X POST localhost:9191/api/v1/assets \
  -H "Content-Type: application/json" \
  -d '{"name":"plasma-01","type":"machine"}'

# Get by ID
curl localhost:9191/api/v1/assets/<id>
```
```

- [ ] **Step 3: Verify files were created**

```bash
ls docs/examples/ docs/api/
```

Expected: `asset-registry.http` and `asset-registry.md` present.

- [ ] **Step 4: Commit**

```bash
git add docs/examples/asset-registry.http docs/api/asset-registry.md
git commit -m "docs: add HTTP examples file and asset-registry API reference"
```

---

### Task 9: Architecture Decision Records

**Files:**
- Create: `docs/adr/001-stdlib-http.md`
- Create: `docs/adr/002-redis-streams.md`
- Create: `docs/adr/003-no-orm.md`

- [ ] **Step 1: Create `docs/adr/001-stdlib-http.md`**

```markdown
# ADR 001 — Use net/http over a third-party HTTP framework

**Status:** Accepted

## Context

Go 1.22 added method-and-path routing to `net/http.ServeMux`, including typed URL parameters via `r.PathValue("id")` and method-specific patterns (`GET /api/v1/assets/{id}`). The primary historical reasons to reach for chi, gin, or echo — typed parameters, method routing, middleware composition — are now covered by the standard library.

## Decision

Use `net/http` only. No external HTTP router or framework will be introduced.

Middleware is written as `func(http.Handler) http.Handler` closures. Routes are registered using Go 1.22 method+path syntax. URL parameters are read via `r.PathValue`.

## Consequences

**Positive:**
- Zero extra dependencies in the HTTP layer
- No breaking changes when a framework drops a major version
- Every Go developer can contribute without learning a framework-specific DSL
- Binary size stays minimal

**Negative:**
- No built-in request validation, group prefixes, or rate limiting — these must be written or pulled in as targeted single-purpose libraries (acceptable under the stdlib-first policy)
- Advanced middleware (JWT, distributed tracing) must be implemented manually or with a narrowly scoped library; document as a new ADR when needed
```

- [ ] **Step 2: Create `docs/adr/002-redis-streams.md`**

```markdown
# ADR 002 — Use Redis Streams as the event bus

**Status:** Accepted

## Context

Services need durable publish/subscribe for telemetry readings, alerts, and audit events. Candidates considered:

| Option | Notes |
|---|---|
| Redis Streams | Already in stack; consumer groups; durable; simple ops |
| NATS / JetStream | Excellent performance; requires a separate broker process |
| Kafka | High-throughput distributed log; operationally heavy; requires ZooKeeper or KRaft |
| In-process channel | No persistence; not viable once services are separate processes |

## Decision

Use Redis Streams via `XADD` (publish) and `XREADGROUP` with consumer groups (subscribe).

A `Bus` interface in `internal/bus` abstracts the transport. A `Stub` implementation allows services to run without Redis during development. All stream names use the `oxkern:` prefix.

## Consequences

**Positive:**
- One infra component instead of two — Redis serves as both the event bus and a potential caching layer
- Consumer groups provide at-least-once delivery with load distribution across multiple consumers
- Stream entries are retained until explicitly trimmed — replay is possible without additional tooling
- Operationally simple: single port, standard backup tooling, managed offerings from every cloud provider

**Negative:**
- Not designed for millions of events per second per stream — acceptable for factory-floor telemetry rates; Kafka is the migration path if throughput demands it
- No built-in schema registry or topic-pattern routing; consumers must filter by the `type` field in the event envelope
- Redis downtime causes telemetry gaps; HA Redis (Sentinel or Cluster) is the mitigation path for production deployments
```

- [ ] **Step 3: Create `docs/adr/003-no-orm.md`**

```markdown
# ADR 003 — Use raw SQL with database/sql, no ORM

**Status:** Accepted

## Context

The asset-registry service persists assets in PostgreSQL. Go data-access options considered:

| Option | Notes |
|---|---|
| GORM | Full-featured ORM; generates queries; reflection-heavy; magic behaviour at scale |
| sqlx | Thin layer over `database/sql`; named parameters; struct scanning |
| Raw `database/sql` | Explicit queries; no runtime reflection; schema managed manually |

## Decision

Use `database/sql` with raw SQL queries. Driver: `pgx/v5` via `jackc/pgx/v5/stdlib`.

Schema is managed via an embedded `.sql` file (`//go:embed schema.sql`) applied at startup with idempotent `CREATE TABLE IF NOT EXISTS`. No migration runner is required at this scale.

## Consequences

**Positive:**
- Every query is readable in PRs — no hidden N+1s or full-table scans generated by an ORM
- Schema changes are explicit SQL, not struct tag changes; reviewers see the exact DDL
- Startup migration is dependency-free — no Flyway, golang-migrate, or Atlas needed today
- `pgx/v5` exposes the stdlib `database/sql` interface; swapping the driver does not affect application code

**Negative:**
- `rows.Scan(...)` boilerplate must be written for every query
- Adding a column requires updating both the schema file and every scan call that reads the table
- As query complexity grows, a lightweight query builder (e.g. `squirrel`) may be worth introducing — that decision should be captured as a new ADR
```

- [ ] **Step 4: Verify all three files exist**

```bash
ls docs/adr/
```

Expected: `001-stdlib-http.md`, `002-redis-streams.md`, `003-no-orm.md`

- [ ] **Step 5: Commit**

```bash
git add docs/adr/
git commit -m "docs: add ADRs for stdlib HTTP, Redis Streams, and no-ORM decisions"
```

---

### Task 10: README fixes

**Files:**
- Modify: `README.md`

**Changes needed:**
1. Services table: `8080 → 9191` for asset-registry; `8082 → 9191` for telemetry-ingestor
2. asset-registry description: `REST CRUD` → `REST API (List, Create, Get)` + link to API reference
3. Development flow: add `task test:integration`
4. Getting started section: add link to API reference and HTTP examples file

- [ ] **Step 1: Fix asset-registry row in services table**

Find:
```
| `asset-registry` | 8080 | **done** | REST CRUD for machines, sensors, and production lines |
```
Replace with:
```
| `asset-registry` | 9191 | **done** | REST API (List, Create, Get) for machines, sensors, and production lines — [API reference](docs/api/asset-registry.md) |
```

- [ ] **Step 2: Fix telemetry-ingestor row in services table**

Find:
```
| `telemetry-ingestor` | 8082 | **done** | Modbus TCP poller → normalizes and publishes to Redis Streams |
```
Replace with:
```
| `telemetry-ingestor` | 9191 | **done** | Modbus TCP poller → normalizes and publishes to Redis Streams |
```

- [ ] **Step 3: Update development flow section**

Find:
```bash
# run tests
task test
```
Replace with:
```bash
# run unit tests (no Docker required)
task test

# run all tests including integration (requires Docker)
task test:integration
```

- [ ] **Step 4: Add API reference link in the Getting started section**

Find the line:
```
curl localhost:9191/healthz
# {"status":"ok","time":"..."}
```

Add after the closing curl block for the asset-registry section:
```
See [docs/api/asset-registry.md](docs/api/asset-registry.md) for the full API reference and [docs/examples/asset-registry.http](docs/examples/asset-registry.http) for a REST Client file usable in JetBrains and VS Code.
```

- [ ] **Step 5: Verify no old port numbers remain in the services table**

```bash
grep -n "| \`asset-registry\`\|| \`telemetry-ingestor\`" README.md
```

Expected output shows `9191` for both rows, no `8080` or `8082`.

- [ ] **Step 6: Verify no "REST CRUD" remains**

```bash
grep -n "REST CRUD" README.md
```

Expected: no output.

- [ ] **Step 7: Commit**

```bash
git add README.md
git commit -m "docs: fix README ports (8080/8082→9191), CRUD description, add test:integration and API reference links"
```
