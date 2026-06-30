package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/event"
	"github.com/OXKERN/oxkern-infra/internal/health"
)

// Service wires together the HTTP server, bus, and domain logic.
type Service struct {
	cfg Config
	db  *sql.DB
	bus bus.Bus
	log *slog.Logger
	mux *http.ServeMux
}

func newService(cfg Config, db *sql.DB, b bus.Bus, log *slog.Logger) *Service {
	s := &Service{
		cfg: cfg,
		db:  db,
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
// Domain type
// ----------------------------------------------------------------

// Asset is the domain type.
type Asset struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Type string `json:"type"` // "machine" | "sensor" | "line"
}

// ----------------------------------------------------------------
// Handlers
// ----------------------------------------------------------------

// listAssets GET /api/v1/assets
func (s *Service) listAssets(w http.ResponseWriter, r *http.Request) {
	rows, err := s.db.QueryContext(r.Context(), `SELECT id, name, type FROM assets ORDER BY created_at`)
	if err != nil {
		s.internalError(w, err)
		return
	}
	defer rows.Close()

	assets := []Asset{}
	for rows.Next() {
		var a Asset
		if err := rows.Scan(&a.ID, &a.Name, &a.Type); err != nil {
			s.internalError(w, err)
			return
		}
		assets = append(assets, a)
	}
	if err := rows.Err(); err != nil {
		s.internalError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(assets)
}

// createAsset POST /api/v1/assets
func (s *Service) createAsset(w http.ResponseWriter, r *http.Request) {
	var a Asset
	if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
		http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
		return
	}
	a.ID = newID()

	_, err := s.db.ExecContext(r.Context(),
		`INSERT INTO assets (id, name, type) VALUES ($1, $2, $3)`,
		a.ID, a.Name, a.Type,
	)
	if err != nil {
		s.internalError(w, err)
		return
	}

	s.log.Info("asset created", "id", a.ID, "name", a.Name, "type", a.Type)

	if ev, err := event.New("asset-registry", "asset.created", a); err == nil {
		if err := s.bus.Publish(r.Context(), "oxkern:audit", ev); err != nil {
			s.log.Error("bus publish asset.created", "err", err)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(a)
}

// getAsset GET /api/v1/assets/{id}
func (s *Service) getAsset(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var a Asset
	err := s.db.QueryRowContext(r.Context(),
		`SELECT id, name, type FROM assets WHERE id = $1`, id,
	).Scan(&a.ID, &a.Name, &a.Type)

	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	if err != nil {
		s.internalError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(a)
}

// ----------------------------------------------------------------
// Helpers
// ----------------------------------------------------------------

func (s *Service) internalError(w http.ResponseWriter, err error) {
	s.log.Error("internal error", "err", err)
	http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
}

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
