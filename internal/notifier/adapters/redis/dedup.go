// Package redis implements ports.Deduplicator backed by go-redis/v9 SET NX EX
// for idempotent notif:dedup:<event_id> tracking.
package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// Deduplicator implements ports.Deduplicator over a *goredis.Client.
type Deduplicator struct {
	client *goredis.Client
}

// NewDeduplicator constructs a Redis Deduplicator bound to client.
func NewDeduplicator(client *goredis.Client) (*Deduplicator, error) {
	if client == nil {
		return nil, errors.New("redis: client must not be nil")
	}
	return &Deduplicator{client: client}, nil
}

// Acquire claims key with SET NX EX for ttl. Returns true if newly claimed, false if already set.
func (d *Deduplicator) Acquire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	ok, err := d.client.SetNX(ctx, key, "1", ttl).Result()
	if err != nil {
		return false, fmt.Errorf("redis: setnx %s: %w", key, err)
	}
	return ok, nil
}

// Release deletes key so a failed notification can be retried or replayed.
func (d *Deduplicator) Release(ctx context.Context, key string) error {
	if err := d.client.Del(ctx, key).Err(); err != nil {
		return fmt.Errorf("redis: del %s: %w", key, err)
	}
	return nil
}
