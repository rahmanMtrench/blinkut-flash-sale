// Package postgres implements the Blinkut Checkout Service OrderRepository and
// IdempotencyStore ports backed by PostgreSQL and pgxpool.Pool.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
)

const (
	queryInsertOrder = `
		INSERT INTO orders (
			id, reservation_id, user_id, store_id, product_id, qty, amount_cents,
			status, payment_intent_id, failure_reason, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, ''), NULLIF($10, ''), $11, $12)`

	queryInsertOutbox = `
		INSERT INTO outbox_events (id, topic, partition_key, event_type, payload, headers)
		VALUES ($1, $2, $3, $4, $5, $6)`

	querySelectOrder = `
		SELECT id::text, reservation_id::text, user_id, store_id, product_id, qty, amount_cents,
		       status, COALESCE(payment_intent_id, ''), COALESCE(failure_reason, ''),
		       created_at, updated_at
		FROM orders
		WHERE id = $1`

	queryUpdatePaymentIntent = `
		UPDATE orders
		SET payment_intent_id = $2, updated_at = NOW()
		WHERE id = $1`

	queryAcquireIdempotency = `
		INSERT INTO idempotency_keys (key, request_hash, status, expires_at)
		VALUES ($1, $2, 'IN_PROGRESS', NOW() + ($3 * INTERVAL '1 millisecond'))
		ON CONFLICT (key) DO NOTHING`

	querySelectIdempotency = `
		SELECT key, request_hash, status, COALESCE(response_status, 0), response_body, created_at, expires_at
		FROM idempotency_keys
		WHERE key = $1`

	queryCompleteIdempotency = `
		UPDATE idempotency_keys
		SET status = 'COMPLETED', response_status = $2, response_body = $3
		WHERE key = $1 AND status = 'IN_PROGRESS'`

	queryReleaseIdempotency = `
		DELETE FROM idempotency_keys
		WHERE key = $1 AND status = 'IN_PROGRESS'`
)

// Repository implements ports.OrderRepository and ports.IdempotencyStore over a PostgreSQL pool.
// Safe for concurrent use across goroutines.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository constructs a PostgreSQL Checkout Repository bound to pool.
// Returns an error if pool is nil.
func NewRepository(pool *pgxpool.Pool) (*Repository, error) {
	if pool == nil {
		return nil, errors.New("postgres: pgxpool must not be nil")
	}
	return &Repository{pool: pool}, nil
}

// CreateOrderWithOutbox inserts the order and its OrderCreated outbox event within a single
// ACID PostgreSQL transaction. Translates unique reservation_id conflicts into domain.ErrOrderAlreadyExists.
func (r *Repository) CreateOrderWithOutbox(ctx context.Context, order domain.Order, outbox ports.OutboxMessage) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("postgres: create order begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	if _, err := tx.Exec(ctx, queryInsertOrder,
		order.ID,
		order.ReservationID,
		order.UserID,
		order.StoreID,
		order.ProductID,
		order.Qty,
		order.AmountCents,
		string(order.Status),
		order.PaymentIntentID,
		order.FailureReason,
		order.CreatedAt,
		order.UpdatedAt,
	); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return domain.ErrOrderAlreadyExists
		}
		return fmt.Errorf("postgres: insert order: %w", err)
	}

	headers := outbox.Headers
	if len(headers) == 0 {
		headers = []byte(`{}`)
	}
	if _, err := tx.Exec(ctx, queryInsertOutbox,
		outbox.ID,
		outbox.Topic,
		outbox.PartitionKey,
		outbox.EventType,
		outbox.Payload,
		headers,
	); err != nil {
		return fmt.Errorf("postgres: insert outbox_event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("postgres: create order commit: %w", err)
	}
	return nil
}

// GetOrder fetches a single order by ID, returning domain.ErrOrderNotFound when absent.
func (r *Repository) GetOrder(ctx context.Context, orderID string) (domain.Order, error) {
	var ord domain.Order
	var statusStr string
	err := r.pool.QueryRow(ctx, querySelectOrder, orderID).Scan(
		&ord.ID,
		&ord.ReservationID,
		&ord.UserID,
		&ord.StoreID,
		&ord.ProductID,
		&ord.Qty,
		&ord.AmountCents,
		&statusStr,
		&ord.PaymentIntentID,
		&ord.FailureReason,
		&ord.CreatedAt,
		&ord.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Order{}, domain.ErrOrderNotFound
		}
		return domain.Order{}, fmt.Errorf("postgres: get order: %w", err)
	}
	ord.Status = domain.OrderStatus(statusStr)
	return ord, nil
}

// UpdatePaymentIntent records the provider-assigned payment_intent_id on orderID.
func (r *Repository) UpdatePaymentIntent(ctx context.Context, orderID, paymentIntentID string) error {
	tag, err := r.pool.Exec(ctx, queryUpdatePaymentIntent, orderID, paymentIntentID)
	if err != nil {
		return fmt.Errorf("postgres: update payment_intent_id: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrOrderNotFound
	}
	return nil
}

// Acquire atomically inserts an IN_PROGRESS row into idempotency_keys using ON CONFLICT DO NOTHING.
// If a concurrent request already holds or completed the key, it returns (false, existingRecord, nil).
func (r *Repository) Acquire(ctx context.Context, key, requestHash string, ttl time.Duration) (bool, domain.IdempotencyRecord, error) {
	ttlMs := ttl.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = (24 * time.Hour).Milliseconds()
	}

	// Retry once if a concurrent crashing caller releases its IN_PROGRESS row between INSERT and SELECT.
	for attempt := 0; attempt < 2; attempt++ {
		tag, err := r.pool.Exec(ctx, queryAcquireIdempotency, key, requestHash, ttlMs)
		if err != nil {
			return false, domain.IdempotencyRecord{}, fmt.Errorf("postgres: acquire idempotency key: %w", err)
		}
		if tag.RowsAffected() == 1 {
			now := time.Now().UTC()
			return true, domain.IdempotencyRecord{
				Key:         key,
				RequestHash: requestHash,
				Status:      domain.IdempotencyInProgress,
				CreatedAt:   now,
				ExpiresAt:   now.Add(ttl),
			}, nil
		}

		var rec domain.IdempotencyRecord
		var statusStr string
		var respStatus sql.NullInt32
		var respBody []byte
		err = r.pool.QueryRow(ctx, querySelectIdempotency, key).Scan(
			&rec.Key,
			&rec.RequestHash,
			&statusStr,
			&respStatus,
			&respBody,
			&rec.CreatedAt,
			&rec.ExpiresAt,
		)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			return false, domain.IdempotencyRecord{}, fmt.Errorf("postgres: select idempotency key: %w", err)
		}
		rec.Status = domain.IdempotencyStatus(statusStr)
		if respStatus.Valid {
			rec.ResponseStatus = int(respStatus.Int32)
		}
		rec.ResponseBody = respBody
		return false, rec, nil
	}

	return false, domain.IdempotencyRecord{}, errors.New("postgres: idempotency key contended during concurrent release")
}

// Complete updates an IN_PROGRESS idempotency_keys row to COMPLETED with its HTTP status and JSON body.
func (r *Repository) Complete(ctx context.Context, key string, statusCode int, responseBody []byte) error {
	if len(responseBody) == 0 {
		responseBody = []byte(`{}`)
	}
	if _, err := r.pool.Exec(ctx, queryCompleteIdempotency, key, statusCode, responseBody); err != nil {
		return fmt.Errorf("postgres: complete idempotency key: %w", err)
	}
	return nil
}

// Release deletes an IN_PROGRESS idempotency_keys row so a failed/crashed request can be safely retried.
func (r *Repository) Release(ctx context.Context, key string) error {
	if _, err := r.pool.Exec(ctx, queryReleaseIdempotency, key); err != nil {
		return fmt.Errorf("postgres: release idempotency key: %w", err)
	}
	return nil
}
