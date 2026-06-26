package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/yourname/oxkern-infra/internal/bus"
	"github.com/yourname/oxkern-infra/internal/health"
)

// Service wires together the HTTP server, bus, and domain logic.
type Service struct {
	cfg Config
	bus bus.Bus
	log *slog.Logger
	mux *http.ServeMux
}

func newService(cfg Config, b bus.Bus, log *slog.Logger) *Service {
	s := &Service{
		cfg: cfg,
		bus: b,
		log: log,
		mux: http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Service) routes() {
	s.mux.HandleFunc("GET /healthz", health.Handler())
	s.mux.HandleFunc("GET /api/v1/assets", s.listAssets)
	s.mux.HandleFunc("POST /api/v1/assets", s.createAsset)
	s.mux.HandleFunc("GET /api/v1/assets/{id}", s.getAsset)
}

// Run starts the HTTP server and blocks until ctx is cancelled.
func (s *Service) Run(ctx context.Context) error {
	srv := &http.Server{
		Addr:         s.cfg.HTTPAddr,
		Handler:      s.logged(s.mux),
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

// logged is a minimal request-logging middleware.
func (s *Service) logged(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.log.Info("request", "method", r.Method, "path", r.URL.Path)
		next.ServeHTTP(w, r)
	})
}

// ----------------------------------------------------------------
// Handlers — stubs. Replace with real DB logic when you wire SQLite.
// ----------------------------------------------------------------

// Asset is the domain type. Expand fields as needed.
type Asset struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Type string `json:"type"` // "machine" | "sensor" | "line"
}

// listAssets GET /api/v1/assets
func (s *Service) listAssets(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	// TODO: query DB
	json.NewEncoder(w).Encode([]Asset{})
}

// createAsset POST /api/v1/assets
func (s *Service) createAsset(w http.ResponseWriter, r *http.Request) {
	var a Asset
	if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
		http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
		return
	}
	s.log.Info("create asset", "name", a.Name, "type", a.Type)
	// TODO: insert into DB
	// TODO: publish event to bus
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(a)
}

// getAsset GET /api/v1/assets/{id}
func (s *Service) getAsset(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id") // Go 1.22+
	s.log.Info("get asset", "id", id)
	// TODO: query DB by id
	http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
}
