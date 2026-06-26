// Package bus defines the message bus interface and provides a Stub
// implementation for local development without Redis.
//
// To use Redis Streams:
//   1. go get github.com/redis/go-redis/v9
//   2. implement Bus in redis.go (see guide)
//   3. swap NewStub for NewRedis in main.go
package bus

import (
	"context"
	"log/slog"

	"github.com/yourname/oxkern-infra/internal/event"
)

// Handler is the function signature for event consumers.
type Handler func(ctx context.Context, ev event.Event) error

// Bus is the publish/subscribe contract.
// Both Stub and the future Redis implementation satisfy this interface.
type Bus interface {
	Publish(ctx context.Context, stream string, ev event.Event) error
	Subscribe(ctx context.Context, stream, group, consumer string, h Handler) error
}

// ------------------------------------------------------------------
// Stub — logs publishes, blocks on Subscribe until ctx is cancelled.
// ------------------------------------------------------------------

// Stub is a no-op Bus for running services without Redis.
type Stub struct {
	log *slog.Logger
}

func NewStub(log *slog.Logger) *Stub {
	return &Stub{log: log}
}

func (s *Stub) Publish(_ context.Context, stream string, ev event.Event) error {
	s.log.Info("bus.publish [stub]",
		"stream", stream,
		"type", ev.Type,
		"id", ev.ID,
	)
	return nil
}

func (s *Stub) Subscribe(ctx context.Context, stream, group, consumer string, _ Handler) error {
	s.log.Info("bus.subscribe [stub — no messages will arrive]",
		"stream", stream,
		"group", group,
		"consumer", consumer,
	)
	<-ctx.Done()
	return ctx.Err()
}
