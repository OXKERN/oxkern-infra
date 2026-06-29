package config_test

import (
	"os"
	"testing"

	"github.com/OXKERN/oxkern-infra/internal/config"
)

func TestEnv_returnsDefault(t *testing.T) {
	got := config.Env("OXKERN_TEST_DEFINITELY_UNSET_XYZ", "fallback")
	if got != "fallback" {
		t.Fatalf("got %q, want %q", got, "fallback")
	}
}

func TestEnv_returnsSetValue(t *testing.T) {
	const key = "OXKERN_TEST_VAR_ALPHA"
	os.Setenv(key, "value123")
	defer os.Unsetenv(key)

	got := config.Env(key, "fallback")
	if got != "value123" {
		t.Fatalf("got %q, want %q", got, "value123")
	}
}

func TestLoad_defaultHTTPAddr(t *testing.T) {
	cfg := config.Load("OXKERN_TEST_SVC")
	if cfg.HTTPAddr != ":9191" {
		t.Fatalf("HTTPAddr: got %q, want %q", cfg.HTTPAddr, ":9191")
	}
}

func TestLoad_defaultRedisAddr(t *testing.T) {
	cfg := config.Load("OXKERN_TEST_SVC")
	if cfg.RedisAddr != "localhost:6379" {
		t.Fatalf("RedisAddr: got %q, want %q", cfg.RedisAddr, "localhost:6379")
	}
}

func TestLoad_overridesHTTPAddr(t *testing.T) {
	const key = "OXKERN_TEST_SVC_HTTP_ADDR"
	os.Setenv(key, ":8080")
	defer os.Unsetenv(key)

	cfg := config.Load("OXKERN_TEST_SVC")
	if cfg.HTTPAddr != ":8080" {
		t.Fatalf("HTTPAddr: got %q, want %q", cfg.HTTPAddr, ":8080")
	}
}
