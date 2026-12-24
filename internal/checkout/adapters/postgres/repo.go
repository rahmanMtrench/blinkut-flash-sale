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

	queryInsertProcessedWebhook = `
		INSERT INTO processed_webhooks (webhook_id)
		VALUES ($1)
		ON CONFLICT (webhook_id) DO NOTHING`

	querySelectOrderForUpdate = `
		SELECT id::text, reservation_id::text, user_id, store_id, product_id, qty, amount_cents,
		       status, COALESCE(payment_intent_id, ''), COALESCE(failure_reason, ''),
		       created_at, updated_at
		FROM orders
		WHERE id = $1
		FOR UPDATE`

	queryUpdateOrderConfirmed = `
		UPDATE orders
		SET status = 'CONFIRMED',
		    payment_intent_id = COALESCE(NULLIF($2, ''), payment_intent_id),
		    updated_at = $3
		WHERE id = $1`

	queryUpdateOrderStatusReason = `
		UPDATE orders
		SET status = $2, failure_reason = NULLIF($3, ''), updated_at = $4
		WHERE id = $1`

	queryListTimedOutOrders = `
		SELECT id::text, reservation_id::text, user_id, store_id, product_id, qty, amount_cents,
		       status, COALESCE(payment_intent_id, ''), COALESCE(failure_reason, ''),
		       created_at, updated_at
		FROM orders
		WHERE status = 'PAYMENT_PENDING' AND created_at < $1
		ORDER BY created_at ASC
		LIMIT $2
		FOR UPDATE SKIP LOCKED`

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

// ProcessSucceededWebhook atomically deduplicates webhook_id in processed_webhooks, locks
// the order FOR UPDATE, confirms Inventory, and writes CONFIRMED + OrderConfirmed (or
// COMPENSATING -> CANCELLED + OrderCancelled on ErrReservationExpired) in one transaction.
// Transient Inventory errors roll back the transaction so webhook retries are not lost.
func (r *Repository) ProcessSucceededWebhook(ctx context.Context, params ports.SucceededWebhookParams) (ports.SucceededWebhookResult, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return ports.SucceededWebhookResult{}, fmt.Errorf("postgres: succeeded webhook begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	tag, err := tx.Exec(ctx, queryInsertProcessedWebhook, params.WebhookID)
	if err != nil {
		return ports.SucceededWebhookResult{}, fmt.Errorf("postgres: insert processed_webhook: %w", err)
	}
	if tag.RowsAffected() == 0 {
		if err := tx.Commit(ctx); err != nil {
			return ports.SucceededWebhookResult{}, fmt.Errorf("postgres: commit duplicate webhook: %w", err)
		}
		return ports.SucceededWebhookResult{Duplicate: true}, nil
	}

	ord, err := lockOrder(ctx, tx, params.OrderID)
	if err != nil {
		return ports.SucceededWebhookResult{}, err
	}
	if ord.Status == domain.StatusConfirmed {
		if err := tx.Commit(ctx); err != nil {
			return ports.SucceededWebhookResult{}, fmt.Errorf("postgres: commit already confirmed webhook: %w", err)
		}
		return ports.SucceededWebhookResult{AlreadyConfirmed: true, Order: ord}, nil
	}

	if err := params.ConfirmInventory(ctx, ord); err != nil {
		if errors.Is(err, domain.ErrReservationExpired) || errors.Is(err, domain.ErrReservationReleased) {
			const expiredReason = "reservation_expired_refunded"
			// Transition through COMPENSATING -> CANCELLED inside the ACID transaction.
			if _, uErr := tx.Exec(ctx, queryUpdateOrderStatusReason, ord.ID, string(domain.StatusCompensating), expiredReason, params.Now); uErr != nil {
				return ports.SucceededWebhookResult{}, fmt.Errorf("postgres: mark order compensating: %w", uErr)
			}
			if _, uErr := tx.Exec(ctx, queryUpdateOrderStatusReason, ord.ID, string(domain.StatusCancelled), expiredReason, params.Now); uErr != nil {
				return ports.SucceededWebhookResult{}, fmt.Errorf("postgres: mark order cancelled: %w", uErr)
			}
			ord.Status = domain.StatusCancelled
			ord.FailureReason = expiredReason
			ord.UpdatedAt = params.Now

			msg, mErr := params.BuildCancelledMsg(ord, expiredReason)
			if mErr != nil {
				return ports.SucceededWebhookResult{}, mErr
			}
			if iErr := insertOutbox(ctx, tx, msg); iErr != nil {
				return ports.SucceededWebhookResult{}, iErr
			}
			if cErr := tx.Commit(ctx); cErr != nil {
				return ports.SucceededWebhookResult{}, fmt.Errorf("postgres: commit expired cancellation: %w", cErr)
			}
			return ports.SucceededWebhookResult{ExpiredAndRefund: true, Order: ord}, nil
		}
		return ports.SucceededWebhookResult{}, err
	}

	if _, err := tx.Exec(ctx, queryUpdateOrderConfirmed, ord.ID, params.PaymentID, params.Now); err != nil {
		return ports.SucceededWebhookResult{}, fmt.Errorf("postgres: update order confirmed: %w", err)
	}
	ord.Status = domain.StatusConfirmed
	if params.PaymentID != "" && ord.PaymentIntentID == "" {
		ord.PaymentIntentID = params.PaymentID
	}
	ord.UpdatedAt = params.Now

	msg, err := params.BuildConfirmedMsg(ord)
	if err != nil {
		return ports.SucceededWebhookResult{}, err
	}
	if err := insertOutbox(ctx, tx, msg); err != nil {
		return ports.SucceededWebhookResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return ports.SucceededWebhookResult{}, fmt.Errorf("postgres: commit confirmed order: %w", err)
	}
	return ports.SucceededWebhookResult{Order: ord}, nil
}

// BeginFailedWebhookCompensation atomically deduplicates webhook_id, locks the order
// FOR UPDATE, transitions PAYMENT_PENDING -> COMPENSATING, and returns a CompensationJob.
func (r *Repository) BeginFailedWebhookCompensation(ctx context.Context, params ports.FailedWebhookParams) (ports.CompensationJob, bool, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return ports.CompensationJob{}, false, fmt.Errorf("postgres: failed webhook begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	tag, err := tx.Exec(ctx, queryInsertProcessedWebhook, params.WebhookID)
	if err != nil {
		return ports.CompensationJob{}, false, fmt.Errorf("postgres: insert processed_webhook: %w", err)
	}
	if tag.RowsAffected() == 0 {
		if err := tx.Commit(ctx); err != nil {
			return ports.CompensationJob{}, false, fmt.Errorf("postgres: commit duplicate failed webhook: %w", err)
		}
		return ports.CompensationJob{}, false, nil
	}

	ord, err := lockOrder(ctx, tx, params.OrderID)
	if err != nil {
		return ports.CompensationJob{}, false, err
	}
	if ord.Status == domain.StatusConfirmed || ord.Status == domain.StatusFailed || ord.Status == domain.StatusCancelled {
		if err := tx.Commit(ctx); err != nil {
			return ports.CompensationJob{}, false, fmt.Errorf("postgres: commit finalized failed webhook: %w", err)
		}
		return ports.CompensationJob{}, false, nil
	}

	if _, err := tx.Exec(ctx, queryUpdateOrderStatusReason, ord.ID, string(domain.StatusCompensating), params.Reason, params.Now); err != nil {
		return ports.CompensationJob{}, false, fmt.Errorf("postgres: update order compensating: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return ports.CompensationJob{}, false, fmt.Errorf("postgres: commit compensating order: %w", err)
	}

	return ports.CompensationJob{
		OrderID:       ord.ID,
		ReservationID: ord.ReservationID,
		UserID:        ord.UserID,
		StoreID:       ord.StoreID,
		ProductID:     ord.ProductID,
		Reason:        params.Reason,
	}, true, nil
}

// FinalizeCompensation locks a COMPENSATING order FOR UPDATE, transitions it to TargetStatus,
// and writes OrderCancelled into outbox_events in one ACID transaction.
func (r *Repository) FinalizeCompensation(ctx context.Context, params ports.FinalizeCompensationParams) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("postgres: finalize compensation begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	ord, err := lockOrder(ctx, tx, params.OrderID)
	if err != nil {
		return err
	}
	if ord.Status == domain.StatusConfirmed || ord.Status == params.TargetStatus {
		return tx.Commit(ctx)
	}

	if _, err := tx.Exec(ctx, queryUpdateOrderStatusReason, ord.ID, string(params.TargetStatus), params.Reason, params.Now); err != nil {
		return fmt.Errorf("postgres: update finalized order: %w", err)
	}
	ord.Status = params.TargetStatus
	ord.FailureReason = params.Reason
	ord.UpdatedAt = params.Now

	msg, err := params.BuildOutbox(ord)
	if err != nil {
		return err
	}
	if err := insertOutbox(ctx, tx, msg); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("postgres: commit finalized compensation: %w", err)
	}
	return nil
}

// ListTimedOutPaymentPendingOrders returns up to limit orders in PAYMENT_PENDING status
// created before cutoff using FOR UPDATE SKIP LOCKED.
func (r *Repository) ListTimedOutPaymentPendingOrders(ctx context.Context, cutoff time.Time, limit int) ([]domain.Order, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("postgres: list timed out orders begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	rows, err := tx.Query(ctx, queryListTimedOutOrders, cutoff, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: query timed out orders: %w", err)
	}

	var orders []domain.Order
	for rows.Next() {
		var ord domain.Order
		var statusStr string
		if err := rows.Scan(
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
		); err != nil {
			rows.Close()
			return nil, fmt.Errorf("postgres: scan timed out order: %w", err)
		}
		ord.Status = domain.OrderStatus(statusStr)
		orders = append(orders, ord)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("postgres: iterate timed out orders: %w", err)
	}
	rows.Close()

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("postgres: commit list timed out orders: %w", err)
	}
	return orders, nil
}

// FailTimedOutOrder locks a PAYMENT_PENDING order FOR UPDATE, transitions it to FAILED
// with Reason, and writes OrderCancelled into outbox_events in one ACID transaction.
func (r *Repository) FailTimedOutOrder(ctx context.Context, params ports.TimeoutFailParams) (bool, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, fmt.Errorf("postgres: fail timed out order begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	ord, err := lockOrder(ctx, tx, params.OrderID)
	if err != nil {
		if errors.Is(err, domain.ErrOrderNotFound) {
			return false, nil
		}
		return false, err
	}
	if ord.Status != domain.StatusPaymentPending {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("postgres: commit noop timeout: %w", err)
		}
		return false, nil
	}

	if _, err := tx.Exec(ctx, queryUpdateOrderStatusReason, ord.ID, string(domain.StatusFailed), params.Reason, params.Now); err != nil {
		return false, fmt.Errorf("postgres: update timed out order: %w", err)
	}
	ord.Status = domain.StatusFailed
	ord.FailureReason = params.Reason
	ord.UpdatedAt = params.Now

	msg, err := params.BuildOutbox(ord)
	if err != nil {
		return false, err
	}
	if err := insertOutbox(ctx, tx, msg); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("postgres: commit fail timed out order: %w", err)
	}
	return true, nil
}

func lockOrder(ctx context.Context, tx pgx.Tx, orderID string) (domain.Order, error) {
	var ord domain.Order
	var statusStr string
	err := tx.QueryRow(ctx, querySelectOrderForUpdate, orderID).Scan(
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
		return domain.Order{}, fmt.Errorf("postgres: lock order: %w", err)
	}
	ord.Status = domain.OrderStatus(statusStr)
	return ord, nil
}

func insertOutbox(ctx context.Context, tx pgx.Tx, msg ports.OutboxMessage) error {
	headers := msg.Headers
	if len(headers) == 0 {
		headers = []byte(`{}`)
	}
	if _, err := tx.Exec(ctx, queryInsertOutbox,
		msg.ID,
		msg.Topic,
		msg.PartitionKey,
		msg.EventType,
		msg.Payload,
		headers,
	); err != nil {
		return fmt.Errorf("postgres: insert outbox_event: %w", err)
	}
	return nil
}

// GetOrderStats returns checkout order counts grouped by status for (storeID, productID).
func (r *Repository) GetOrderStats(ctx context.Context, storeID, productID string) (ports.OrderStats, error) {
	stats := ports.OrderStats{
		StoreID:   storeID,
		ProductID: productID,
	}
	err := r.pool.QueryRow(ctx, `
		SELECT
			COALESCE(SUM(CASE WHEN status = 'CONFIRMED' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'PAYMENT_PENDING' THEN 1 ELSE 0 END), 0)
		FROM orders
		WHERE store_id = $1 AND product_id = $2
	`, storeID, productID).Scan(
		&stats.ConfirmedOrders,
		&stats.FailedOrders,
		&stats.CancelledOrders,
		&stats.PaymentPendingOrders,
	)
	if err != nil {
		return ports.OrderStats{}, fmt.Errorf("postgres: get order stats: %w", err)
	}
	return stats, nil
}
