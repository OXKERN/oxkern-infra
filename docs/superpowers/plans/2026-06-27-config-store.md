# config-store Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `config-store` (platform API) and `config-agent` (edge collector) to version machine configurations and expose a diff API for cross-machine and cross-time comparison.

**Architecture:** `config-agent` runs on the intranet server, polls machines via Modbus TCP and local file paths, detects changes by checksumming, and pushes snapshots to `config-store` via HTTP. `config-store` stores parameters as JSONB and file blobs as BYTEA in PostgreSQL, publishes a lightweight event to Redis Streams after each received snapshot, and exposes diff, list, and download endpoints.

**Tech Stack:** Go 1.25, PostgreSQL (pgx/v5), Redis Streams (go-redis/v9), goburrow/modbus, net/http stdlib, log/slog.

## Global Constraints

- Go module: `github.com/OXKERN/oxkern-infra`
- No ORM — raw SQL only via `database/sql`
- No HTTP framework — `net/http` stdlib with Go 1.22 method+path routing
- No external deps beyond what is already in go.mod (`pgx/v5`, `go-redis/v9`, `goburrow/modbus`)
- Every service exposes `GET /healthz` using `internal/health.Handler()`
- All IDs generated with `crypto/rand` 8 bytes → hex (same as asset-registry)
- Structured logging via `log/slog` JSON handler
- Config via env vars only — no config files except `machines.json` for config-agent
- Files stored as `BYTEA` in PostgreSQL — no external object storage
- API key auth: `Authorization: Bearer <key>` header on all agent→platform requests

---

## File Map

| File | Responsibility |
|---|---|
| `cmd/config-store/schema.sql` | PostgreSQL DDL for config_snapshots + config_files |
| `cmd/config-store/main.go` | Config loading, DB + bus wiring, start service |
| `cmd/config-store/service.go` | HTTP routes, all handlers, middleware |
| `cmd/config-store/diff.go` | Pure diff functions for parameters and files |
| `cmd/config-agent/main.go` | Config loading, wire collectors + agent + service |
| `cmd/config-agent/service.go` | /healthz HTTP server, graceful shutdown |
| `cmd/config-agent/collector.go` | Modbus parameter collector + local file collector |
| `cmd/config-agent/agent.go` | Per-machine goroutine: change detection, baseline, push |

---

## Task 1: config-store — schema, skeleton, healthz

**Files:**
- Create: `cmd/config-store/schema.sql`
- Create: `cmd/config-store/main.go`
- Create: `cmd/config-store/service.go`

**Interfaces:**
- Produces: `newService(cfg Config, db *sql.DB, b bus.Bus, log *slog.Logger) *Service`, `(s *Service) Run(ctx context.Context) error`

- [ ] **Step 1: Create schema.sql**

```sql
CREATE TABLE IF NOT EXISTS config_snapshots (
    id          TEXT        PRIMARY KEY,
    asset_id    TEXT        NOT NULL,
    agent_id    TEXT        NOT NULL,
    trigger     TEXT        NOT NULL,
    parameters  JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS config_snapshots_asset_idx
    ON config_snapshots(asset_id, created_at DESC);

CREATE TABLE IF NOT EXISTS config_files (
    id          TEXT        PRIMARY KEY,
    snapshot_id TEXT        NOT NULL REFERENCES config_snapshots(id),
    name        TEXT        NOT NULL,
    checksum    TEXT        NOT NULL,
    size        INTEGER     NOT NULL,
    content     BYTEA       NOT NULL
);
```

- [ ] **Step 2: Create main.go**

```go
package main

import (
	"context"
	_ "embed"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/config"
	"github.com/OXKERN/oxkern-infra/internal/db"
)

//go:embed schema.sql
var schema string

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg := loadConfig()
	if cfg.APIKey == "" {
		log.Error("CONFIG_STORE_API_KEY is required")
		os.Exit(1)
	}

	database, err := db.Open(cfg.DatabaseDSN)
	if err != nil {
		log.Error("db connect", "err", err)
		os.Exit(1)
	}
	defer database.Close()

	if _, err := database.Exec(schema); err != nil {
		log.Error("db migrate", "err", err)
		os.Exit(1)
	}

	b, err := bus.NewRedis(cfg.RedisAddr, log)
	if err != nil {
		log.Error("redis connect", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	svc := newService(cfg, database, b, log)
	log.Info("starting", "service", "config-store", "addr", cfg.HTTPAddr)

	if err := svc.Run(ctx); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

type Config struct {
	config.Base
	APIKey string
}

func loadConfig() Config {
	return Config{
		Base:   config.Load("CONFIG_STORE"),
		APIKey: config.Env("CONFIG_STORE_API_KEY", ""),
	}
}
```

- [ ] **Step 3: Create service.go skeleton (healthz only)**

```go
package main

import (
	"context"
	"database/sql"
	"log/slog"
	"net/http"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/health"
)

type Service struct {
	cfg Config
	db  *sql.DB
	bus bus.Bus
	log *slog.Logger
	mux *http.ServeMux
}

func newService(cfg Config, db *sql.DB, b bus.Bus, log *slog.Logger) *Service {
	s := &Service{cfg: cfg, db: db, bus: b, log: log, mux: http.NewServeMux()}
	s.routes()
	return s
}

func (s *Service) routes() {
	s.mux.HandleFunc("GET /healthz", health.Handler())
}

func (s *Service) Run(ctx context.Context) error {
	srv := &http.Server{
		Addr:         s.cfg.HTTPAddr,
		Handler:      s.logged(s.mux),
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), s.cfg.ShutdownTimeout)
		defer cancel()
		s.log.Info("shutting down gracefully")
		return srv.Shutdown(shutCtx)
	}
}

func (s *Service) logged(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.log.Info("request", "method", r.Method, "path", r.URL.Path)
		next.ServeHTTP(w, r)
	})
}

func (s *Service) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token := r.Header.Get("Authorization")
		if token != "Bearer "+s.cfg.APIKey {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func (s *Service) internalError(w http.ResponseWriter, err error) {
	s.log.Error("internal error", "err", err)
	http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
}

func newID() string {
	b := make([]byte, 8)
	_, _ = cryptoRand.Read(b)
	return hex.EncodeToString(b)
}
```

- [ ] **Step 4: Add missing imports to service.go**

Add at the top of service.go:

```go
import (
	"context"
	"crypto/rand"
	cryptoRand "crypto/rand"
	"database/sql"
	"encoding/hex"
	"log/slog"
	"net/http"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/health"
)
```

Actually simplify — use a single import alias:

```go
package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"log/slog"
	"net/http"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/health"
)
```

And change `cryptoRand.Read` to `rand.Read` in newID().

- [ ] **Step 5: Verify it compiles**

```bash
go build ./cmd/config-store/...
```

Expected: no output, exit 0.

- [ ] **Step 6: Commit**

```bash
git add cmd/config-store/
git commit -m "feat(config-store): skeleton, schema, healthz"
```

---

## Task 2: config-store — POST /api/v1/snapshots

**Files:**
- Modify: `cmd/config-store/service.go` — add domain types, POST handler, route

**Interfaces:**
- Consumes: `newID() string` from Task 1
- Produces: `POST /api/v1/snapshots` → 201 with `{"id":"...","asset_id":"...","created_at":"..."}`

- [ ] **Step 1: Add domain types to service.go**

Add after the `Service` struct:

```go
// SnapshotRequest is the body sent by config-agent.
type SnapshotRequest struct {
	AssetID    string            `json:"asset_id"`
	AgentID    string            `json:"agent_id"`
	Trigger    string            `json:"trigger"`
	Parameters map[string]any    `json:"parameters"`
	Files      []FileRequest     `json:"files"`
}

// FileRequest carries a single file with base64-encoded content.
type FileRequest struct {
	Name     string `json:"name"`
	Checksum string `json:"checksum"`
	Content  string `json:"content"` // base64-encoded
}

// SnapshotResponse is returned after a successful POST or GET by ID.
type SnapshotResponse struct {
	ID         string         `json:"id"`
	AssetID    string         `json:"asset_id"`
	AgentID    string         `json:"agent_id"`
	Trigger    string         `json:"trigger"`
	Parameters map[string]any `json:"parameters"`
	Files      []FileInfo     `json:"files"`
	CreatedAt  time.Time      `json:"created_at"`
}

// FileInfo is file metadata returned in snapshot responses (no blob).
type FileInfo struct {
	Name     string `json:"name"`
	Checksum string `json:"checksum"`
	Size     int    `json:"size"`
}
```

- [ ] **Step 2: Add createSnapshot handler to service.go**

```go
// createSnapshot POST /api/v1/snapshots
func (s *Service) createSnapshot(w http.ResponseWriter, r *http.Request) {
	var req SnapshotRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
		return
	}
	if req.AssetID == "" || req.AgentID == "" {
		http.Error(w, `{"error":"asset_id and agent_id are required"}`, http.StatusBadRequest)
		return
	}

	id := newID()

	paramsJSON, err := json.Marshal(req.Parameters)
	if err != nil {
		s.internalError(w, err)
		return
	}

	tx, err := s.db.BeginTx(r.Context(), nil)
	if err != nil {
		s.internalError(w, err)
		return
	}
	defer tx.Rollback()

	_, err = tx.ExecContext(r.Context(),
		`INSERT INTO config_snapshots (id, asset_id, agent_id, trigger, parameters)
		 VALUES ($1, $2, $3, $4, $5)`,
		id, req.AssetID, req.AgentID, req.Trigger, paramsJSON,
	)
	if err != nil {
		s.internalError(w, err)
		return
	}

	for _, f := range req.Files {
		content, err := base64.StdEncoding.DecodeString(f.Content)
		if err != nil {
			http.Error(w, `{"error":"invalid base64 in file content"}`, http.StatusBadRequest)
			return
		}
		fileID := newID()
		_, err = tx.ExecContext(r.Context(),
			`INSERT INTO config_files (id, snapshot_id, name, checksum, size, content)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			fileID, id, f.Name, f.Checksum, len(content), content,
		)
		if err != nil {
			s.internalError(w, err)
			return
		}
	}

	if err := tx.Commit(); err != nil {
		s.internalError(w, err)
		return
	}

	s.log.Info("snapshot received", "id", id, "asset_id", req.AssetID, "trigger", req.Trigger)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(map[string]string{
		"id":       id,
		"asset_id": req.AssetID,
	})
}
```

- [ ] **Step 3: Register route in routes()**

```go
func (s *Service) routes() {
	s.mux.HandleFunc("GET /healthz", health.Handler())
	s.mux.HandleFunc("POST /api/v1/snapshots", s.authMiddleware(s.createSnapshot))
}
```

- [ ] **Step 4: Add missing imports to service.go**

```go
import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/health"
)
```

- [ ] **Step 5: Build and verify**

```bash
go build ./cmd/config-store/...
```

Expected: no output, exit 0.

- [ ] **Step 6: Commit**

```bash
git add cmd/config-store/service.go
git commit -m "feat(config-store): POST /api/v1/snapshots"
```

---

## Task 3: config-store — GET endpoints

**Files:**
- Modify: `cmd/config-store/service.go` — add list, get, download handlers

**Interfaces:**
- Consumes: `SnapshotResponse`, `FileInfo` from Task 2
- Produces:
  - `GET /api/v1/snapshots?asset_id=X&limit=N` → `[]SnapshotResponse` (no file content)
  - `GET /api/v1/snapshots/{id}` → `SnapshotResponse` (no file content)
  - `GET /api/v1/snapshots/{id}/files/{name}` → raw file bytes

- [ ] **Step 1: Add listSnapshots handler**

```go
// listSnapshots GET /api/v1/snapshots?asset_id=X&limit=N
func (s *Service) listSnapshots(w http.ResponseWriter, r *http.Request) {
	assetID := r.URL.Query().Get("asset_id")
	if assetID == "" {
		http.Error(w, `{"error":"asset_id is required"}`, http.StatusBadRequest)
		return
	}
	limit := 20
	if l := r.URL.Query().Get("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 {
			limit = n
		}
	}

	rows, err := s.db.QueryContext(r.Context(),
		`SELECT id, asset_id, agent_id, trigger, parameters, created_at
		 FROM config_snapshots WHERE asset_id = $1
		 ORDER BY created_at DESC LIMIT $2`,
		assetID, limit,
	)
	if err != nil {
		s.internalError(w, err)
		return
	}
	defer rows.Close()

	snapshots := []SnapshotResponse{}
	for rows.Next() {
		var snap SnapshotResponse
		var paramsJSON []byte
		if err := rows.Scan(&snap.ID, &snap.AssetID, &snap.AgentID, &snap.Trigger, &paramsJSON, &snap.CreatedAt); err != nil {
			s.internalError(w, err)
			return
		}
		if err := json.Unmarshal(paramsJSON, &snap.Parameters); err != nil {
			s.internalError(w, err)
			return
		}
		snap.Files = s.snapshotFiles(r, snap.ID)
		snapshots = append(snapshots, snap)
	}
	if err := rows.Err(); err != nil {
		s.internalError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(snapshots)
}
```

- [ ] **Step 2: Add getSnapshot handler**

```go
// getSnapshot GET /api/v1/snapshots/{id}
func (s *Service) getSnapshot(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var snap SnapshotResponse
	var paramsJSON []byte
	err := s.db.QueryRowContext(r.Context(),
		`SELECT id, asset_id, agent_id, trigger, parameters, created_at
		 FROM config_snapshots WHERE id = $1`, id,
	).Scan(&snap.ID, &snap.AssetID, &snap.AgentID, &snap.Trigger, &paramsJSON, &snap.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	if err != nil {
		s.internalError(w, err)
		return
	}
	if err := json.Unmarshal(paramsJSON, &snap.Parameters); err != nil {
		s.internalError(w, err)
		return
	}
	snap.Files = s.snapshotFiles(r, id)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(snap)
}

// snapshotFiles fetches file metadata (no content) for a snapshot.
func (s *Service) snapshotFiles(r *http.Request, snapshotID string) []FileInfo {
	rows, err := s.db.QueryContext(r.Context(),
		`SELECT name, checksum, size FROM config_files WHERE snapshot_id = $1 ORDER BY name`, snapshotID,
	)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var files []FileInfo
	for rows.Next() {
		var f FileInfo
		if err := rows.Scan(&f.Name, &f.Checksum, &f.Size); err != nil {
			return files
		}
		files = append(files, f)
	}
	return files
}
```

- [ ] **Step 3: Add downloadFile handler**

```go
// downloadFile GET /api/v1/snapshots/{id}/files/{name}
func (s *Service) downloadFile(w http.ResponseWriter, r *http.Request) {
	snapshotID := r.PathValue("id")
	name := r.PathValue("name")

	var content []byte
	err := s.db.QueryRowContext(r.Context(),
		`SELECT content FROM config_files WHERE snapshot_id = $1 AND name = $2`,
		snapshotID, name,
	).Scan(&content)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	if err != nil {
		s.internalError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", `attachment; filename="`+name+`"`)
	w.Write(content)
}
```

- [ ] **Step 4: Register routes**

```go
func (s *Service) routes() {
	s.mux.HandleFunc("GET /healthz", health.Handler())
	s.mux.HandleFunc("POST /api/v1/snapshots", s.authMiddleware(s.createSnapshot))
	s.mux.HandleFunc("GET /api/v1/snapshots", s.listSnapshots)
	s.mux.HandleFunc("GET /api/v1/snapshots/{id}", s.getSnapshot)
	s.mux.HandleFunc("GET /api/v1/snapshots/{id}/files/{name}", s.downloadFile)
}
```

- [ ] **Step 5: Add missing imports**

Add `"errors"` and `"strconv"` to the import block in service.go.

- [ ] **Step 6: Build**

```bash
go build ./cmd/config-store/...
```

Expected: no output, exit 0.

- [ ] **Step 7: Commit**

```bash
git add cmd/config-store/service.go
git commit -m "feat(config-store): GET snapshots, list, download file"
```

---

## Task 4: config-store — diff endpoint + unit tests

**Files:**
- Create: `cmd/config-store/diff.go`
- Create: `cmd/config-store/diff_test.go`
- Modify: `cmd/config-store/service.go` — add diff handler and route

**Interfaces:**
- Produces:
  - `DiffParameters(a, b map[string]any) ParameterDiff`
  - `DiffFiles(a, b []FileInfo) FileDiff`
  - `GET /api/v1/diff?a={id}&b={id}` → `DiffResponse`

- [ ] **Step 1: Write diff_test.go**

```go
package main

import (
	"testing"
)

func TestDiffParameters_Changed(t *testing.T) {
	a := map[string]any{"kerf_width": 1.2, "pierce_delay": 0.3}
	b := map[string]any{"kerf_width": 1.3, "pierce_delay": 0.3}

	got := DiffParameters(a, b)

	if len(got.Changed) != 1 {
		t.Fatalf("expected 1 changed, got %d", len(got.Changed))
	}
	ch, ok := got.Changed["kerf_width"]
	if !ok {
		t.Fatal("expected kerf_width in changed")
	}
	if ch.From != 1.2 || ch.To != 1.3 {
		t.Fatalf("expected from=1.2 to=1.3, got from=%v to=%v", ch.From, ch.To)
	}
}

func TestDiffParameters_Added(t *testing.T) {
	a := map[string]any{"kerf_width": 1.2}
	b := map[string]any{"kerf_width": 1.2, "gas_pressure": 6.5}

	got := DiffParameters(a, b)

	if len(got.Added) != 1 {
		t.Fatalf("expected 1 added, got %d", len(got.Added))
	}
	if got.Added["gas_pressure"] != 6.5 {
		t.Fatalf("expected gas_pressure=6.5, got %v", got.Added["gas_pressure"])
	}
}

func TestDiffParameters_Removed(t *testing.T) {
	a := map[string]any{"kerf_width": 1.2, "old_param": 5.0}
	b := map[string]any{"kerf_width": 1.2}

	got := DiffParameters(a, b)

	if len(got.Removed) != 1 {
		t.Fatalf("expected 1 removed, got %d", len(got.Removed))
	}
	if got.Removed["old_param"] != 5.0 {
		t.Fatalf("expected old_param=5.0, got %v", got.Removed["old_param"])
	}
}

func TestDiffFiles_Changed(t *testing.T) {
	a := []FileInfo{{Name: "program.cnc", Checksum: "sha256:aaa", Size: 100}}
	b := []FileInfo{{Name: "program.cnc", Checksum: "sha256:bbb", Size: 110}}

	got := DiffFiles(a, b)

	if len(got.Changed) != 1 || got.Changed[0] != "program.cnc" {
		t.Fatalf("expected program.cnc changed, got %v", got.Changed)
	}
}

func TestDiffFiles_AddedRemoved(t *testing.T) {
	a := []FileInfo{{Name: "old.cnc", Checksum: "sha256:aaa", Size: 50}}
	b := []FileInfo{{Name: "new.cnc", Checksum: "sha256:bbb", Size: 60}}

	got := DiffFiles(a, b)

	if len(got.Added) != 1 || got.Added[0] != "new.cnc" {
		t.Fatalf("expected new.cnc added, got %v", got.Added)
	}
	if len(got.Removed) != 1 || got.Removed[0] != "old.cnc" {
		t.Fatalf("expected old.cnc removed, got %v", got.Removed)
	}
}
```

- [ ] **Step 2: Run tests — expect compile failure**

```bash
go test ./cmd/config-store/... 2>&1 | head -20
```

Expected: `undefined: DiffParameters` or similar.

- [ ] **Step 3: Create diff.go**

```go
package main

import "reflect"

// ParameterDiff holds the result of comparing two parameter maps.
type ParameterDiff struct {
	Changed map[string]Change `json:"changed"`
	Added   map[string]any    `json:"added"`
	Removed map[string]any    `json:"removed"`
}

// Change holds the before and after values of a changed parameter.
type Change struct {
	From any `json:"from"`
	To   any `json:"to"`
}

// FileDiff holds the result of comparing two file lists by checksum.
type FileDiff struct {
	Changed []string `json:"changed"`
	Added   []string `json:"added"`
	Removed []string `json:"removed"`
}

// DiffResponse is returned by GET /api/v1/diff.
type DiffResponse struct {
	A          SnapshotMeta   `json:"a"`
	B          SnapshotMeta   `json:"b"`
	Parameters ParameterDiff  `json:"parameters"`
	Files      FileDiff       `json:"files"`
}

// SnapshotMeta is the summary of a snapshot used in diff responses.
type SnapshotMeta struct {
	ID        string    `json:"id"`
	AssetID   string    `json:"asset_id"`
	CreatedAt time.Time `json:"created_at"`
}

// DiffParameters returns what changed, was added, or was removed
// between parameter maps a and b.
func DiffParameters(a, b map[string]any) ParameterDiff {
	diff := ParameterDiff{
		Changed: map[string]Change{},
		Added:   map[string]any{},
		Removed: map[string]any{},
	}
	for k, av := range a {
		if bv, ok := b[k]; ok {
			if !reflect.DeepEqual(av, bv) {
				diff.Changed[k] = Change{From: av, To: bv}
			}
		} else {
			diff.Removed[k] = av
		}
	}
	for k, bv := range b {
		if _, ok := a[k]; !ok {
			diff.Added[k] = bv
		}
	}
	return diff
}

// DiffFiles returns which files changed, were added, or were removed
// by comparing checksums between two file lists.
func DiffFiles(a, b []FileInfo) FileDiff {
	aMap := make(map[string]string)
	for _, f := range a {
		aMap[f.Name] = f.Checksum
	}
	bMap := make(map[string]string)
	for _, f := range b {
		bMap[f.Name] = f.Checksum
	}

	var diff FileDiff
	for name, acs := range aMap {
		if bcs, ok := bMap[name]; ok {
			if acs != bcs {
				diff.Changed = append(diff.Changed, name)
			}
		} else {
			diff.Removed = append(diff.Removed, name)
		}
	}
	for name := range bMap {
		if _, ok := aMap[name]; !ok {
			diff.Added = append(diff.Added, name)
		}
	}
	return diff
}
```

- [ ] **Step 4: Add `"time"` import to diff.go**

```go
import (
	"reflect"
	"time"
)
```

- [ ] **Step 5: Run tests — expect pass**

```bash
go test ./cmd/config-store/... -v -run TestDiff
```

Expected:
```
--- PASS: TestDiffParameters_Changed (0.00s)
--- PASS: TestDiffParameters_Added (0.00s)
--- PASS: TestDiffParameters_Removed (0.00s)
--- PASS: TestDiffFiles_Changed (0.00s)
--- PASS: TestDiffFiles_AddedRemoved (0.00s)
PASS
```

- [ ] **Step 6: Add diff handler to service.go**

```go
// diffSnapshots GET /api/v1/diff?a={id}&b={id}
func (s *Service) diffSnapshots(w http.ResponseWriter, r *http.Request) {
	aID := r.URL.Query().Get("a")
	bID := r.URL.Query().Get("b")
	if aID == "" || bID == "" {
		http.Error(w, `{"error":"a and b query params are required"}`, http.StatusBadRequest)
		return
	}

	snapA, err := s.loadSnapshot(r, aID)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, `{"error":"snapshot a not found"}`, http.StatusNotFound)
		return
	}
	if err != nil {
		s.internalError(w, err)
		return
	}

	snapB, err := s.loadSnapshot(r, bID)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, `{"error":"snapshot b not found"}`, http.StatusNotFound)
		return
	}
	if err != nil {
		s.internalError(w, err)
		return
	}

	resp := DiffResponse{
		A:          SnapshotMeta{ID: snapA.ID, AssetID: snapA.AssetID, CreatedAt: snapA.CreatedAt},
		B:          SnapshotMeta{ID: snapB.ID, AssetID: snapB.AssetID, CreatedAt: snapB.CreatedAt},
		Parameters: DiffParameters(snapA.Parameters, snapB.Parameters),
		Files:      DiffFiles(snapA.Files, snapB.Files),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// loadSnapshot fetches a full SnapshotResponse by ID.
func (s *Service) loadSnapshot(r *http.Request, id string) (SnapshotResponse, error) {
	var snap SnapshotResponse
	var paramsJSON []byte
	err := s.db.QueryRowContext(r.Context(),
		`SELECT id, asset_id, agent_id, trigger, parameters, created_at
		 FROM config_snapshots WHERE id = $1`, id,
	).Scan(&snap.ID, &snap.AssetID, &snap.AgentID, &snap.Trigger, &paramsJSON, &snap.CreatedAt)
	if err != nil {
		return snap, err
	}
	if err := json.Unmarshal(paramsJSON, &snap.Parameters); err != nil {
		return snap, err
	}
	snap.Files = s.snapshotFiles(r, id)
	return snap, nil
}
```

- [ ] **Step 7: Register diff route**

Add to `routes()`:
```go
s.mux.HandleFunc("GET /api/v1/diff", s.diffSnapshots)
```

- [ ] **Step 8: Build**

```bash
go build ./cmd/config-store/...
```

Expected: no output, exit 0.

- [ ] **Step 9: Commit**

```bash
git add cmd/config-store/diff.go cmd/config-store/diff_test.go cmd/config-store/service.go
git commit -m "feat(config-store): diff endpoint + unit tests"
```

---

## Task 5: config-store — bus publish after snapshot

**Files:**
- Modify: `cmd/config-store/service.go` — publish event after successful snapshot insert

**Interfaces:**
- Consumes: `bus.Bus.Publish`, `event.New` from `internal/event`
- Produces: `oxkern:configs` stream, event type `config.snapshot.received`

- [ ] **Step 1: Add bus publish call in createSnapshot**

After `tx.Commit()` succeeds, and before writing the HTTP response, add:

```go
ev, err := event.New("config-store", "config.snapshot.received", map[string]string{
    "snapshot_id": id,
    "asset_id":    req.AssetID,
    "trigger":     req.Trigger,
})
if err == nil {
    if err := s.bus.Publish(r.Context(), "oxkern:configs", ev); err != nil {
        s.log.Warn("bus publish failed", "err", err)
    }
}
```

- [ ] **Step 2: Add event import to service.go**

```go
"github.com/OXKERN/oxkern-infra/internal/event"
```

- [ ] **Step 3: Build**

```bash
go build ./cmd/config-store/...
```

Expected: no output, exit 0.

- [ ] **Step 4: Commit**

```bash
git add cmd/config-store/service.go
git commit -m "feat(config-store): publish config.snapshot.received to bus"
```

---

## Task 6: config-agent — collector.go

**Files:**
- Create: `cmd/config-agent/collector.go`
- Create: `cmd/config-agent/collector_test.go`

**Interfaces:**
- Produces:
  - `type RegisterConfig struct` — same shape as telemetry-ingestor
  - `type CollectedFile struct { Name, Checksum string; Content []byte; Size int }`
  - `collectModbus(host string, port int, slaveID byte, registers []RegisterConfig) (map[string]any, error)`
  - `collectFiles(patterns []string) ([]CollectedFile, error)`
  - `snapshotChecksum(params map[string]any, files []CollectedFile) string`

- [ ] **Step 1: Write collector_test.go**

```go
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestSnapshotChecksum_Deterministic(t *testing.T) {
	params := map[string]any{"kerf_width": 1.2, "pierce_delay": 0.3}
	files := []CollectedFile{
		{Name: "prog.cnc", Checksum: "sha256:abc", Content: []byte("data"), Size: 4},
	}

	c1 := snapshotChecksum(params, files)
	c2 := snapshotChecksum(params, files)

	if c1 != c2 {
		t.Fatalf("checksum not deterministic: %s != %s", c1, c2)
	}
	if c1 == "" {
		t.Fatal("checksum is empty")
	}
}

func TestSnapshotChecksum_ChangesOnParamChange(t *testing.T) {
	files := []CollectedFile{}
	a := snapshotChecksum(map[string]any{"kerf_width": 1.2}, files)
	b := snapshotChecksum(map[string]any{"kerf_width": 1.3}, files)

	if a == b {
		t.Fatal("checksum should differ when params change")
	}
}

func TestFileChecksum(t *testing.T) {
	content := []byte("hello")
	h := sha256.Sum256(content)
	want := "sha256:" + hex.EncodeToString(h[:])
	got := fileChecksum(content)
	if got != want {
		t.Fatalf("want %s, got %s", want, got)
	}
}
```

- [ ] **Step 2: Run tests — expect compile failure**

```bash
go test ./cmd/config-agent/... 2>&1 | head -20
```

Expected: `undefined: snapshotChecksum` or package not found.

- [ ] **Step 3: Create collector.go**

```go
package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/goburrow/modbus"
)

// RegisterConfig describes a single Modbus register to read.
type RegisterConfig struct {
	Address  uint16  `json:"address"`
	Type     string  `json:"type"`      // "holding" | "input"
	DataType string  `json:"data_type"` // "uint16" | "int16" | "uint32" | "int32" | "float32"
	Name     string  `json:"name"`
	Scale    float64 `json:"scale"`
}

// CollectedFile holds a file read from a local path.
type CollectedFile struct {
	Name     string
	Checksum string
	Content  []byte
	Size     int
}

// collectModbus reads registers from a Modbus TCP device and returns
// a map of parameter name → scaled float value.
func collectModbus(host string, port int, slaveID byte, registers []RegisterConfig) (map[string]any, error) {
	handler := modbus.NewTCPClientHandler(fmt.Sprintf("%s:%d", host, port))
	handler.SlaveId = slaveID
	handler.Timeout = 5 * time.Second
	if err := handler.Connect(); err != nil {
		return nil, fmt.Errorf("modbus connect: %w", err)
	}
	defer handler.Close()

	client := modbus.NewClient(handler)
	params := make(map[string]any, len(registers))

	for _, reg := range registers {
		count := registerCount(reg.DataType)
		var raw []byte
		var err error
		switch reg.Type {
		case "holding":
			raw, err = client.ReadHoldingRegisters(reg.Address, count)
		case "input":
			raw, err = client.ReadInputRegisters(reg.Address, count)
		default:
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", reg.Name, err)
		}
		scale := reg.Scale
		if scale == 0 {
			scale = 1.0
		}
		params[reg.Name] = convertRaw(raw, reg.DataType) * scale
	}
	return params, nil
}

// collectFiles reads all files matching the given glob patterns.
func collectFiles(patterns []string) ([]CollectedFile, error) {
	var files []CollectedFile
	for _, pattern := range patterns {
		matches, err := filepath.Glob(pattern)
		if err != nil {
			return nil, fmt.Errorf("glob %s: %w", pattern, err)
		}
		for _, path := range matches {
			content, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", path, err)
			}
			files = append(files, CollectedFile{
				Name:     filepath.Base(path),
				Checksum: fileChecksum(content),
				Content:  content,
				Size:     len(content),
			})
		}
	}
	return files, nil
}

// fileChecksum returns a SHA-256 hex digest prefixed with "sha256:".
func fileChecksum(content []byte) string {
	h := sha256.Sum256(content)
	return "sha256:" + hex.EncodeToString(h[:])
}

// snapshotChecksum produces a deterministic checksum of the full snapshot
// (params + file checksums) for change detection.
func snapshotChecksum(params map[string]any, files []CollectedFile) string {
	h := sha256.New()

	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(h, "%s=%v\n", k, params[k])
	}

	sorted := make([]CollectedFile, len(files))
	copy(sorted, files)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	for _, f := range sorted {
		fmt.Fprintf(h, "%s=%s\n", f.Name, f.Checksum)
	}

	return hex.EncodeToString(h.Sum(nil))
}

func registerCount(dataType string) uint16 {
	switch dataType {
	case "uint32", "int32", "float32":
		return 2
	default:
		return 1
	}
}

func convertRaw(data []byte, dataType string) float64 {
	switch dataType {
	case "int16":
		return float64(int16(binary.BigEndian.Uint16(data)))
	case "uint32":
		return float64(binary.BigEndian.Uint32(data))
	case "int32":
		return float64(int32(binary.BigEndian.Uint32(data)))
	case "float32":
		return float64(math.Float32frombits(binary.BigEndian.Uint32(data)))
	default:
		return float64(binary.BigEndian.Uint16(data))
	}
}
```

- [ ] **Step 4: Run tests — expect pass**

```bash
go test ./cmd/config-agent/... -v -run TestSnapshot
go test ./cmd/config-agent/... -v -run TestFileChecksum
```

Expected:
```
--- PASS: TestSnapshotChecksum_Deterministic (0.00s)
--- PASS: TestSnapshotChecksum_ChangesOnParamChange (0.00s)
--- PASS: TestFileChecksum (0.00s)
PASS
```

- [ ] **Step 5: Commit**

```bash
git add cmd/config-agent/collector.go cmd/config-agent/collector_test.go
git commit -m "feat(config-agent): modbus + local file collectors"
```

---

## Task 7: config-agent — agent.go

**Files:**
- Create: `cmd/config-agent/agent.go`

**Interfaces:**
- Consumes: `collectModbus`, `collectFiles`, `snapshotChecksum`, `CollectedFile` from Task 6
- Produces: `type Agent struct`, `newAgent(...) *Agent`, `(a *Agent) Start(ctx context.Context)`

- [ ] **Step 1: Create agent.go**

```go
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"
)

// MachineConfig is one entry in machines.json.
type MachineConfig struct {
	ID             string          `json:"id"`
	ChangeInterval string          `json:"change_interval"`
	Parameters     *ModbusSource   `json:"parameters"`
	Files          *LocalSource    `json:"files"`
}

// ModbusSource describes how to collect parameters via Modbus TCP.
type ModbusSource struct {
	Host      string           `json:"host"`
	Port      int              `json:"port"`
	SlaveID   byte             `json:"slave_id"`
	Registers []RegisterConfig `json:"registers"`
}

// LocalSource describes how to collect files from the local filesystem.
type LocalSource struct {
	Paths []string `json:"paths"`
}

// snapshotPushRequest matches the config-store POST /api/v1/snapshots body.
type snapshotPushRequest struct {
	AssetID    string         `json:"asset_id"`
	AgentID    string         `json:"agent_id"`
	Trigger    string         `json:"trigger"`
	Parameters map[string]any `json:"parameters"`
	Files      []filePayload  `json:"files"`
}

type filePayload struct {
	Name     string `json:"name"`
	Checksum string `json:"checksum"`
	Content  string `json:"content"` // base64
}

// Agent manages per-machine goroutines.
type Agent struct {
	machines        []MachineConfig
	platformURL     string
	apiKey          string
	agentID         string
	baselineInterval time.Duration
	log             *slog.Logger
	client          *http.Client
}

func newAgent(machines []MachineConfig, platformURL, apiKey, agentID string, baselineInterval time.Duration, log *slog.Logger) *Agent {
	return &Agent{
		machines:        machines,
		platformURL:     platformURL,
		apiKey:          apiKey,
		agentID:         agentID,
		baselineInterval: baselineInterval,
		log:             log,
		client:          &http.Client{Timeout: 30 * time.Second},
	}
}

// Start spawns one goroutine per machine. Returns immediately.
func (a *Agent) Start(ctx context.Context) {
	for _, m := range a.machines {
		go a.runMachine(ctx, m)
	}
}

func (a *Agent) runMachine(ctx context.Context, m MachineConfig) {
	changeInterval, err := time.ParseDuration(m.ChangeInterval)
	if err != nil {
		a.log.Error("invalid change_interval", "machine", m.ID, "err", err)
		return
	}

	lastChecksum := ""
	changeTicker := time.NewTicker(changeInterval)
	baselineTicker := time.NewTicker(a.baselineInterval)
	defer changeTicker.Stop()
	defer baselineTicker.Stop()

	for {
		select {
		case <-changeTicker.C:
			params, files, err := a.collect(m)
			if err != nil {
				a.log.Warn("collect failed", "machine", m.ID, "err", err)
				continue
			}
			current := snapshotChecksum(params, files)
			if current == lastChecksum {
				continue
			}
			if err := a.push(ctx, m.ID, params, files, "change"); err != nil {
				a.log.Error("push failed", "machine", m.ID, "err", err)
				continue
			}
			lastChecksum = current

		case <-baselineTicker.C:
			params, files, err := a.collect(m)
			if err != nil {
				a.log.Warn("collect failed", "machine", m.ID, "err", err)
				continue
			}
			if err := a.push(ctx, m.ID, params, files, "scheduled"); err != nil {
				a.log.Error("push failed", "machine", m.ID, "err", err)
				continue
			}
			lastChecksum = snapshotChecksum(params, files)

		case <-ctx.Done():
			return
		}
	}
}

func (a *Agent) collect(m MachineConfig) (map[string]any, []CollectedFile, error) {
	params := map[string]any{}
	if m.Parameters != nil {
		p, err := collectModbus(m.Parameters.Host, m.Parameters.Port, m.Parameters.SlaveID, m.Parameters.Registers)
		if err != nil {
			return nil, nil, fmt.Errorf("modbus: %w", err)
		}
		params = p
	}

	var files []CollectedFile
	if m.Files != nil {
		f, err := collectFiles(m.Files.Paths)
		if err != nil {
			return nil, nil, fmt.Errorf("files: %w", err)
		}
		files = f
	}
	return params, files, nil
}

func (a *Agent) push(ctx context.Context, machineID string, params map[string]any, files []CollectedFile, trigger string) error {
	req := snapshotPushRequest{
		AssetID:    machineID,
		AgentID:    a.agentID,
		Trigger:    trigger,
		Parameters: params,
	}
	for _, f := range files {
		req.Files = append(req.Files, filePayload{
			Name:     f.Name,
			Checksum: f.Checksum,
			Content:  base64.StdEncoding.EncodeToString(f.Content),
		})
	}

	body, err := json.Marshal(req)
	if err != nil {
		return err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		a.platformURL+"/api/v1/snapshots", bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+a.apiKey)

	resp, err := a.client.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("config-store returned HTTP %d", resp.StatusCode)
	}

	a.log.Info("snapshot pushed", "machine", machineID, "trigger", trigger)
	return nil
}
```

- [ ] **Step 2: Build**

```bash
go build ./cmd/config-agent/...
```

Expected: compile error — no main.go yet. That's expected.

- [ ] **Step 3: Commit**

```bash
git add cmd/config-agent/agent.go
git commit -m "feat(config-agent): per-machine goroutine, change detection, push"
```

---

## Task 8: config-agent — main.go + service.go

**Files:**
- Create: `cmd/config-agent/main.go`
- Create: `cmd/config-agent/service.go`

**Interfaces:**
- Consumes: `newAgent` from Task 7, `MachineConfig` from Task 7
- Produces: working `config-agent` binary

- [ ] **Step 1: Create service.go**

```go
package main

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/health"
)

type Service struct {
	cfg Config
	log *slog.Logger
	mux *http.ServeMux
}

func newService(cfg Config, log *slog.Logger) *Service {
	s := &Service{cfg: cfg, log: log, mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /healthz", health.Handler())
	return s
}

func (s *Service) Run(ctx context.Context) error {
	srv := &http.Server{
		Addr:         s.cfg.HTTPAddr,
		Handler:      s.mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), s.cfg.ShutdownTimeout)
		defer cancel()
		s.log.Info("shutting down gracefully")
		return srv.Shutdown(shutCtx)
	}
}
```

- [ ] **Step 2: Create main.go**

```go
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/config"
)

type Config struct {
	config.Base
	MachinesFile string
}

func loadConfig() Config {
	return Config{
		Base:         config.Load("CONFIG_AGENT"),
		MachinesFile: config.Env("CONFIG_AGENT_MACHINES_FILE", "./machines.json"),
	}
}

type machinesFile struct {
	PlatformURL      string          `json:"platform_url"`
	APIKey           string          `json:"api_key"`
	BaselineInterval string          `json:"baseline_interval"`
	Machines         []MachineConfig `json:"machines"`
}

func loadMachines(path string) (machinesFile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return machinesFile{}, err
	}
	var mf machinesFile
	if err := json.Unmarshal(data, &mf); err != nil {
		return machinesFile{}, err
	}
	return mf, nil
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg := loadConfig()

	mf, err := loadMachines(cfg.MachinesFile)
	if err != nil {
		log.Error("load machines", "err", err)
		os.Exit(1)
	}

	baselineInterval, err := time.ParseDuration(mf.BaselineInterval)
	if err != nil {
		log.Error("invalid baseline_interval", "err", err)
		os.Exit(1)
	}

	hostname, _ := os.Hostname()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	agent := newAgent(mf.Machines, mf.PlatformURL, mf.APIKey, hostname, baselineInterval, log)
	agent.Start(ctx)

	svc := newService(cfg, log)
	log.Info("starting", "service", "config-agent", "addr", cfg.HTTPAddr, "machines", len(mf.Machines))

	if err := svc.Run(ctx); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}
```

- [ ] **Step 3: Build**

```bash
go build ./cmd/config-agent/...
go build ./cmd/config-store/...
```

Expected: both exit 0.

- [ ] **Step 4: Run all tests**

```bash
go test ./...
```

Expected:
```
ok   github.com/OXKERN/oxkern-infra/cmd/config-store
ok   github.com/OXKERN/oxkern-infra/cmd/config-agent
```

- [ ] **Step 5: Commit**

```bash
git add cmd/config-agent/main.go cmd/config-agent/service.go
git commit -m "feat(config-agent): main, service, wire all components"
```

---

## Task 9: docker-compose + Taskfile + machines.json

**Files:**
- Modify: `docker-compose.yml`
- Modify: `Taskfile.yml`
- Create: `machines.json`

- [ ] **Step 1: Add to docker-compose.yml**

Add under the `asset-registry` service block:

```yaml
  config-store:
    build:
      context: .
      args:
        SERVICE: config-store
    environment:
      CONFIG_STORE_HTTP_ADDR: ":8083"
      CONFIG_STORE_DATABASE_DSN: "postgres://oxkern:oxkern@postgres:5432/config_store?sslmode=disable"
      CONFIG_STORE_API_KEY: "changeme"
      REDIS_ADDR: "redis:6379"
    ports: ["8083:8083"]
    depends_on: [redis, postgres]

  config-agent:
    build:
      context: .
      args:
        SERVICE: config-agent
    environment:
      CONFIG_AGENT_HTTP_ADDR: ":8088"
      CONFIG_AGENT_MACHINES_FILE: "/etc/oxkern/machines.json"
    volumes:
      - ./machines.json:/etc/oxkern/machines.json:ro
    ports: ["8088:8088"]
    depends_on: [config-store]
```

- [ ] **Step 2: Add to Taskfile.yml SERVICES list**

```yaml
  SERVICES:
    - asset-registry
    - telemetry-ingestor
    - config-store
    - config-agent
```

- [ ] **Step 3: Create machines.json**

```json
{
  "platform_url": "http://config-store:8083",
  "api_key": "changeme",
  "baseline_interval": "1h",
  "machines": [
    {
      "id": "plasma-01",
      "change_interval": "30s",
      "parameters": {
        "collector": "modbus",
        "host": "192.168.1.10",
        "port": 502,
        "slave_id": 1,
        "registers": [
          { "address": 300, "type": "holding", "data_type": "uint16", "name": "kerf_width",   "scale": 0.01  },
          { "address": 301, "type": "holding", "data_type": "uint16", "name": "pierce_delay", "scale": 0.001 },
          { "address": 302, "type": "holding", "data_type": "uint16", "name": "gas_pressure", "scale": 0.1   }
        ]
      },
      "files": {
        "collector": "local",
        "paths": [
          "/mnt/plasma-01/programs/*.cnc"
        ]
      }
    }
  ]
}
```

- [ ] **Step 4: Build all**

```bash
task build
```

Expected: binaries in `./bin/` for all four services, exit 0.

- [ ] **Step 5: Commit**

```bash
git add docker-compose.yml Taskfile.yml machines.json
git commit -m "feat: wire config-store and config-agent into compose + taskfile"
```

---

## Self-Review Checklist

- [x] POST /api/v1/snapshots — Task 2
- [x] GET /api/v1/snapshots list — Task 3
- [x] GET /api/v1/snapshots/{id} — Task 3
- [x] GET /api/v1/snapshots/{id}/files/{name} — Task 3
- [x] GET /api/v1/diff — Task 4
- [x] Bus publish after snapshot — Task 5
- [x] API key auth (401 on missing/wrong key) — Task 1 authMiddleware
- [x] CONFIG_STORE_API_KEY fatal at startup if unset — Task 1 main.go
- [x] Modbus collector — Task 6
- [x] Local file collector — Task 6
- [x] Change detection via checksum — Task 7
- [x] Baseline interval push — Task 7
- [x] Per-machine goroutine — Task 7
- [x] config-store database: config_snapshots + config_files — Task 1
- [x] Index on (asset_id, created_at DESC) — Task 1 schema.sql
- [x] Unit tests: DiffParameters, DiffFiles — Task 4
- [x] Unit tests: snapshotChecksum, fileChecksum — Task 6
- [x] docker-compose entries — Task 9
- [x] Taskfile SERVICES — Task 9
- [x] machines.json example — Task 9
