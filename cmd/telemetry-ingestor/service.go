package main

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/health"
)

// Service runs the HTTP server for the telemetry-ingestor.
type Service struct {
	cfg Config
	log *slog.Logger
	mux *http.ServeMux
}

func newService(cfg Config, log *slog.Logger) *Service {
	s := &Service{
		cfg: cfg,
		log: log,
		mux: http.NewServeMux(),
	}
	s.mux.HandleFunc("GET /healthz", health.Handler())
	return s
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

func (s *Service) logged(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.log.Info("request", "method", r.Method, "path", r.URL.Path)
		next.ServeHTTP(w, r)
	})
}
