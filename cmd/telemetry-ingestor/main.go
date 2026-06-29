package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/config"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg := loadConfig()

	b, err := bus.NewRedis(cfg.RedisAddr, log)
	if err != nil {
		log.Error("redis connect", "err", err)
		os.Exit(1)
	}

	devices, err := loadDevices(cfg.DevicesFile)
	if err != nil {
		log.Error("load devices", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	poller := newPoller(devices, b, log)
	poller.Start(ctx)

	svc := newService(cfg, log)
	log.Info("starting", "service", "telemetry-ingestor", "addr", cfg.HTTPAddr, "devices", len(devices))

	if err := svc.Run(ctx); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

// Config embeds Base and adds telemetry-ingestor-specific fields.
type Config struct {
	config.Base
	DevicesFile string
}

func loadConfig() Config {
	return Config{
		Base:        config.Load("TELEMETRY_INGESTOR"),
		DevicesFile: config.Env("TELEMETRY_INGESTOR_DEVICES_FILE", "./devices.json"),
	}
}
