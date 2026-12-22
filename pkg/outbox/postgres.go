package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
)

const (
	querySelectPendingOutbox = `
		SELECT id::text, topic, partition_key, event_type, payload, headers, created_at
		FROM outbox_events
		WHERE published_at IS NULL
		ORDER BY created_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED`

	queryMarkPublished = `
		UPDATE outbox_events
		SET published_at = NOW()
		WHERE id = ANY($1::uuid[])`

	queryOldestUnpublished = `
		SELECT COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at))), 0)::double precision
		FROM outbox_events
		WHERE published_at IS NULL`
)

// PgStore implements Store backed by a PostgreSQL pgxpool.Pool using
// FOR UPDATE SKIP LOCKED for safe concurrent multi-replica polling.
type PgStore struct {
	pool  *pgxpool.Pool
	topic string
}

// NewPgStore constructs a PgStore bound to pool and default Kafka topic.
// Returns an error if pool is nil.
func NewPgStore(pool *pgxpool.Pool, defaultTopic string) (*PgStore, error) {
	if pool == nil {
		return nil, errors.New("outbox: pgxpool must not be nil")
	}
	return &PgStore{pool: pool, topic: defaultTopic}, nil
}

// WithPendingBatch starts a PostgreSQL transaction, locks up to limit unpublished rows
// using FOR UPDATE SKIP LOCKED, invokes fn, and marks only broker-acked event IDs with
// published_at = NOW() before committing.
func (s *PgStore) WithPendingBatch(ctx context.Context, limit int, fn BatchProcessor) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("outbox: begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	rows, err := tx.Query(ctx, querySelectPendingOutbox, limit)
	if err != nil {
		return fmt.Errorf("outbox: select pending: %w", err)
	}

	batch := make([]Event, 0, min(limit, 64))
	for rows.Next() {
		var evt Event
		var rawHeaders []byte
		if err := rows.Scan(
			&evt.ID,
			&evt.Topic,
			&evt.PartitionKey,
			&evt.EventType,
			&evt.Payload,
			&rawHeaders,
			&evt.CreatedAt,
		); err != nil {
			rows.Close()
			return fmt.Errorf("outbox: scan row: %w", err)
		}
		if evt.Topic == "" {
			evt.Topic = s.topic
		}
		if len(rawHeaders) > 0 {
			var hdrs map[string]string
			if err := json.Unmarshal(rawHeaders, &hdrs); err == nil {
				evt.CorrelationID = hdrs[correlation.HeaderXCorrelationID]
			}
		}
		batch = append(batch, evt)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("outbox: iterate rows: %w", err)
	}
	rows.Close()

	if len(batch) == 0 {
		return tx.Commit(ctx)
	}

	ackedIDs, procErr := fn(ctx, batch)
	if len(ackedIDs) > 0 {
		if _, err := tx.Exec(ctx, queryMarkPublished, ackedIDs); err != nil {
			return fmt.Errorf("outbox: mark published: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("outbox: commit tx: %w", err)
	}
	return procErr
}

// OldestUnpublishedAge returns the age of the oldest unpublished row in outbox_events,
// or 0 if all events have been published.
func (s *PgStore) OldestUnpublishedAge(ctx context.Context) (time.Duration, error) {
	var seconds float64
	if err := s.pool.QueryRow(ctx, queryOldestUnpublished).Scan(&seconds); err != nil {
		return 0, fmt.Errorf("outbox: query lag: %w", err)
	}
	if seconds <= 0 {
		return 0, nil
	}
	return time.Duration(seconds * float64(time.Second)), nil
}
