package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/OXKERN/oxkern-infra/internal/event"
)

// Redis implements Bus using Redis Streams.
type Redis struct {
	client *goredis.Client
	log    *slog.Logger
}

// NewRedis connects to Redis and returns a Bus backed by Redis Streams.
func NewRedis(addr string, log *slog.Logger) (*Redis, error) {
	client := goredis.NewClient(&goredis.Options{Addr: addr})
	if err := client.Ping(context.Background()).Err(); err != nil {
		return nil, fmt.Errorf("redis ping: %w", err)
	}
	return &Redis{client: client, log: log}, nil
}

// Publish serialises ev and appends it to stream via XADD.
func (r *Redis) Publish(ctx context.Context, stream string, ev event.Event) error {
	data, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	return r.client.XAdd(ctx, &goredis.XAddArgs{
		Stream: stream,
		Values: map[string]any{"data": string(data)},
	}).Err()
}

// Subscribe creates a consumer group and reads messages in a blocking loop.
// It calls h for every message and ACKs on success.
func (r *Redis) Subscribe(ctx context.Context, stream, group, consumer string, h Handler) error {
	err := r.client.XGroupCreateMkStream(ctx, stream, group, "0").Err()
	if err != nil && err.Error() != "BUSYGROUP Consumer Group name already exists" {
		return fmt.Errorf("xgroup create: %w", err)
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		results, err := r.client.XReadGroup(ctx, &goredis.XReadGroupArgs{
			Group:    group,
			Consumer: consumer,
			Streams:  []string{stream, ">"},
			Count:    10,
			Block:    2 * time.Second, // finite so ctx.Err() is checked each iteration
		}).Result()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !errors.Is(err, goredis.Nil) {
				r.log.Error("xreadgroup", "stream", stream, "err", err)
			}
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}

		for _, result := range results {
			for _, msg := range result.Messages {
				raw, ok := msg.Values["data"].(string)
				if !ok {
					continue
				}
				var ev event.Event
				if err := json.Unmarshal([]byte(raw), &ev); err != nil {
					r.log.Error("unmarshal event", "err", err)
					continue
				}
				if err := h(ctx, ev); err != nil {
					r.log.Error("handler error", "err", err)
					continue
				}
				r.client.XAck(ctx, result.Stream, group, msg.ID)
			}
		}
	}
}
