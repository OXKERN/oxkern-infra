package testutil

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// StartRedis starts a Redis 7 container and returns a connected *bus.Redis.
// Skips the test if Docker is unavailable. Registers t.Cleanup to terminate the container.
func StartRedis(t *testing.T) *bus.Redis {
	t.Helper()
	ctx := context.Background()

	req := testcontainers.ContainerRequest{
		Image:        "redis:7-alpine",
		ExposedPorts: []string{"6379/tcp"},
		WaitingFor: wait.ForLog("Ready to accept connections").
			WithStartupTimeout(30 * time.Second),
	}

	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Skipf("docker unavailable: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })

	host, err := c.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := c.MappedPort(ctx, "6379")
	if err != nil {
		t.Fatal(err)
	}

	addr := fmt.Sprintf("%s:%s", host, port.Port())
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	b, err := bus.NewRedis(addr, log)
	if err != nil {
		t.Fatalf("redis connect: %v", err)
	}
	return b
}
