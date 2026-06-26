package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/yourname/oxkern-infra/internal/bus"
	"github.com/yourname/oxkern-infra/internal/config"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg := loadConfig()
	b := bus.NewStub(log) // swap for bus.NewRedis(cfg.RedisAddr, log) when ready

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	svc := newService(cfg, b, log)
	log.Info("starting", "service", "asset-registry", "addr", cfg.HTTPAddr)

	if err := svc.Run(ctx); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

// Config embeds Base and adds asset-registry-specific fields.
type Config struct {
	config.Base
	// DBPath string  ← add SQLite path here when you wire the DB
}

func loadConfig() Config {
	return Config{
		Base: config.Load("ASSET_REGISTRY"),
	}
}
