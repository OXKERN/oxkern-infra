package main

import (
	"context"
	_ "embed"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/yourname/oxkern-infra/internal/bus"
	"github.com/yourname/oxkern-infra/internal/config"
	"github.com/yourname/oxkern-infra/internal/db"
)

//go:embed schema.sql
var schema string

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg := loadConfig()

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

	b := bus.NewStub(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	svc := newService(cfg, database, b, log)
	log.Info("starting", "service", "asset-registry", "addr", cfg.HTTPAddr)

	if err := svc.Run(ctx); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

// Config embeds Base and adds asset-registry-specific fields.
type Config struct {
	config.Base
}

func loadConfig() Config {
	return Config{
		Base: config.Load("ASSET_REGISTRY"),
	}
}
