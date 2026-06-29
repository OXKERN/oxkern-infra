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
