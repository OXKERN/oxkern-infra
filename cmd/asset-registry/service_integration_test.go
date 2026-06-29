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
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatalf("decode POST response: %v", err)
	}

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
	if err := json.NewDecoder(resp2.Body).Decode(&fetched); err != nil {
		t.Fatalf("decode GET response: %v", err)
	}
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
	if err := json.NewDecoder(resp3.Body).Decode(&assets); err != nil {
		t.Fatalf("decode LIST response: %v", err)
	}
	if len(assets) != 1 {
		t.Fatalf("got %d assets in list, want 1", len(assets))
	}
	if assets[0].Name != "laser-01" {
		t.Errorf("Name: got %q, want %q", assets[0].Name, "laser-01")
	}
}
