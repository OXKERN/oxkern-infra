package config

import (
	"os"
	"time"
)

// Base holds fields every service needs.
// Each service embeds this and adds its own fields.
type Base struct {
	HTTPAddr        string
	RedisAddr       string
	DatabaseDSN     string
	ShutdownTimeout time.Duration
}

// Load reads env vars using prefix, e.g. "ASSET_REGISTRY" → ASSET_REGISTRY_HTTP_ADDR.
func Load(prefix string) Base {
	return Base{
		HTTPAddr:        Env(prefix+"_HTTP_ADDR", ":9191"),
		RedisAddr:       Env("REDIS_ADDR", "localhost:6379"),
		DatabaseDSN:     Env(prefix+"_DATABASE_DSN", "postgres://oxkern:oxkern@localhost:5433/asset_registry?sslmode=disable"),
		ShutdownTimeout: 5 * time.Second,
	}
}

// Env returns the value of key, or def if unset.
func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
