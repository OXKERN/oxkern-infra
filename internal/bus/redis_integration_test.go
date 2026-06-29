//go:build integration

package bus_test

import (
	"context"
	"testing"
	"time"

	"github.com/OXKERN/oxkern-infra/internal/bus"
	"github.com/OXKERN/oxkern-infra/internal/event"
	"github.com/OXKERN/oxkern-infra/internal/testutil"
)

func TestRedis_PublishSubscribeRoundtrip(t *testing.T) {
	b := testutil.StartRedis(t)

	ev, err := event.New("test-source", "test.event", map[string]string{"key": "val"})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	received := make(chan event.Event, 1)
	go func() {
		_ = b.Subscribe(ctx, "test:pubsub:stream", "test-group", "consumer-1",
			func(_ context.Context, got event.Event) error {
				received <- got
				return nil
			},
		)
	}()

	time.Sleep(100 * time.Millisecond) // wait for Subscribe to register the consumer group

	if err := b.Publish(ctx, "test:pubsub:stream", ev); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-received:
		if got.ID != ev.ID {
			t.Errorf("ID: got %q, want %q", got.ID, ev.ID)
		}
		if got.Source != ev.Source {
			t.Errorf("Source: got %q, want %q", got.Source, ev.Source)
		}
		if got.Type != ev.Type {
			t.Errorf("Type: got %q, want %q", got.Type, ev.Type)
		}
	case <-ctx.Done():
		t.Fatal("timeout: no event received within 10s")
	}
}

func TestRedis_SubscribeReturnsOnCtxCancel(t *testing.T) {
	b := testutil.StartRedis(t)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	err := b.Subscribe(ctx, "test:cancel:stream", "grp", "c1", func(_ context.Context, _ event.Event) error {
		return nil
	})
	if err != context.DeadlineExceeded && err != context.Canceled {
		t.Fatalf("got %v, want context error", err)
	}
}

// Ensure the bus.Redis type satisfies the Bus interface (compile-time check).
var _ bus.Bus = (*bus.Redis)(nil)
