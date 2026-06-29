package bus_test

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/event"
)

func TestStub_PublishReturnsNil(t *testing.T) {
	b := bus.NewStub(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	ev, _ := event.New("test", "test.event", nil)
	if err := b.Publish(context.Background(), "test:stream", ev); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestStub_SubscribeBlocksUntilCancel(t *testing.T) {
	b := bus.NewStub(slog.New(slog.NewTextHandler(os.Stderr, nil)))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := b.Subscribe(ctx, "stream", "group", "consumer", func(_ context.Context, _ event.Event) error {
		return nil
	})
	if err != context.DeadlineExceeded {
		t.Fatalf("got %v, want context.DeadlineExceeded", err)
	}
}
