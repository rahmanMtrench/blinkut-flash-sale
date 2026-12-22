package cleanup

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PgDeletePublishedOutbox returns a PruneTask callback that deletes published rows from
// outbox_events whose published_at timestamp is strictly older than cutoff.
func PgDeletePublishedOutbox(pool *pgxpool.Pool) func(context.Context, time.Time) (int64, error) {
	return func(ctx context.Context, cutoff time.Time) (int64, error) {
		if pool == nil {
			return 0, errors.New("cleanup: pgxpool must not be nil")
		}
		tag, err := pool.Exec(ctx,
			`DELETE FROM outbox_events WHERE published_at IS NOT NULL AND published_at < $1`,
			cutoff,
		)
		if err != nil {
			return 0, fmt.Errorf("cleanup: delete outbox_events: %w", err)
		}
		return tag.RowsAffected(), nil
	}
}

// PgDeleteExpiredIdempotency returns a PruneTask callback that deletes rows from
// idempotency_keys whose created_at timestamp is strictly older than cutoff.
func PgDeleteExpiredIdempotency(pool *pgxpool.Pool) func(context.Context, time.Time) (int64, error) {
	return func(ctx context.Context, cutoff time.Time) (int64, error) {
		if pool == nil {
			return 0, errors.New("cleanup: pgxpool must not be nil")
		}
		tag, err := pool.Exec(ctx,
			`DELETE FROM idempotency_keys WHERE created_at < $1`,
			cutoff,
		)
		if err != nil {
			return 0, fmt.Errorf("cleanup: delete idempotency_keys: %w", err)
		}
		return tag.RowsAffected(), nil
	}
}

// PgDeleteProcessedWebhooks returns a PruneTask callback that deletes rows from
// processed_webhooks whose received_at timestamp is strictly older than cutoff.
func PgDeleteProcessedWebhooks(pool *pgxpool.Pool) func(context.Context, time.Time) (int64, error) {
	return func(ctx context.Context, cutoff time.Time) (int64, error) {
		if pool == nil {
			return 0, errors.New("cleanup: pgxpool must not be nil")
		}
		tag, err := pool.Exec(ctx,
			`DELETE FROM processed_webhooks WHERE received_at < $1`,
			cutoff,
		)
		if err != nil {
			return 0, fmt.Errorf("cleanup: delete processed_webhooks: %w", err)
		}
		return tag.RowsAffected(), nil
	}
}
