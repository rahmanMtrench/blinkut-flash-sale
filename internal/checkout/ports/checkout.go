// Package ports defines outbound interface contracts required by the Blinkut Checkout
// application layer for order/outbox persistence, idempotency locking, inventory verification,
// asynchronous payment initiation, webhook settlement, compensation, ID generation, and time.
package ports

import (
	"context"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
)

type forceFailCtxKey struct{}

// WithForcePaymentFail attaches a per-request flag instructing MockProvider to simulate
// a declined/failed payment callback (driven by X-Mock-Payment-Fail: true).
func WithForcePaymentFail(ctx context.Context, fail bool) context.Context {
	return context.WithValue(ctx, forceFailCtxKey{}, fail)
}

// ForcePaymentFailFromContext returns true if the caller requested simulated payment failure.
func ForcePaymentFailFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(forceFailCtxKey{}).(bool)
	return v
}

// OutboxMessage represents a domain event row to be inserted into checkout_db.outbox_events
// inside the same ACID database transaction as the order mutation.
type OutboxMessage struct {
	ID           string
	Topic        string
	PartitionKey string
	EventType    string
	Payload      []byte
	Headers      []byte
}

// OutboxOrderFactory constructs an OutboxMessage once a transactional row lock has revealed
// the exact Order fields inside the database transaction.
type OutboxOrderFactory func(ord domain.Order) (OutboxMessage, error)

// SucceededWebhookParams carries inputs for ProcessSucceededWebhook.
type SucceededWebhookParams struct {
	WebhookID         string
	OrderID           string
	PaymentID         string
	Now               time.Time
	ConfirmInventory  func(ctx context.Context, ord domain.Order) error
	BuildConfirmedMsg OutboxOrderFactory
	BuildCancelledMsg func(ord domain.Order, reason string) (OutboxMessage, error)
}

// SucceededWebhookResult describes the outcome of processing a SUCCEEDED payment webhook.
type SucceededWebhookResult struct {
	Duplicate         bool
	AlreadyConfirmed  bool
	ExpiredAndRefund  bool
	Order             domain.Order
}

// FailedWebhookParams carries inputs for BeginFailedWebhookCompensation.
type FailedWebhookParams struct {
	WebhookID string
	OrderID   string
	Reason    string
	Now       time.Time
}

// CompensationJob carries the order metadata required to release an Inventory reservation
// and finalize an order cancellation/failure asynchronously.
type CompensationJob struct {
	OrderID       string
	ReservationID string
	UserID        string
	StoreID       string
	ProductID     string
	Reason        string
	CorrelationID string
}

// FinalizeCompensationParams carries inputs to transition a COMPENSATING order to FAILED
// (or CANCELLED) and emit OrderCancelled into outbox_events in one ACID transaction.
type FinalizeCompensationParams struct {
	OrderID      string
	TargetStatus domain.OrderStatus
	Reason       string
	Now          time.Time
	BuildOutbox  OutboxOrderFactory
}

// TimeoutFailParams carries inputs for FailTimedOutOrder.
type TimeoutFailParams struct {
	OrderID     string
	Reason      string
	Now         time.Time
	BuildOutbox OutboxOrderFactory
}

// OrderRepository abstracts ACID transactional persistence for checkout orders, webhook
// deduplication, and outbox events.
type OrderRepository interface {
	// CreateOrderWithOutbox inserts order and outbox into checkout_db within a single ACID
	// transaction. Returns domain.ErrOrderAlreadyExists if reservation_id is already checked out.
	CreateOrderWithOutbox(ctx context.Context, order domain.Order, outbox OutboxMessage) error

	// GetOrder fetches an order by its UUID, returning domain.ErrOrderNotFound when absent.
	GetOrder(ctx context.Context, orderID string) (domain.Order, error)

	// UpdatePaymentIntent records the external payment_intent_id on an existing order.
	UpdatePaymentIntent(ctx context.Context, orderID, paymentIntentID string) error

	// ProcessSucceededWebhook atomically deduplicates webhook_id in processed_webhooks,
	// locks the order FOR UPDATE, invokes ConfirmInventory, and updates the order to CONFIRMED
	// (+ OrderConfirmed outbox) or CANCELLED (+ OrderCancelled outbox on ErrReservationExpired).
	ProcessSucceededWebhook(ctx context.Context, params SucceededWebhookParams) (SucceededWebhookResult, error)

	// BeginFailedWebhookCompensation atomically deduplicates webhook_id, locks the order
	// FOR UPDATE, transitions PAYMENT_PENDING -> COMPENSATING, and returns (job, true, nil).
	// Returns (zero, false, nil) if duplicate or already finalized.
	BeginFailedWebhookCompensation(ctx context.Context, params FailedWebhookParams) (CompensationJob, bool, error)

	// FinalizeCompensation transitions a COMPENSATING order to TargetStatus and writes
	// OrderCancelled into outbox_events in one ACID transaction.
	FinalizeCompensation(ctx context.Context, params FinalizeCompensationParams) error

	// ListTimedOutPaymentPendingOrders returns up to limit orders in PAYMENT_PENDING status
	// whose created_at < cutoff, using FOR UPDATE SKIP LOCKED.
	ListTimedOutPaymentPendingOrders(ctx context.Context, cutoff time.Time, limit int) ([]domain.Order, error)

	// FailTimedOutOrder locks a PAYMENT_PENDING order FOR UPDATE, transitions it to FAILED
	// with failure_reason, and writes OrderCancelled into outbox_events in one transaction.
	FailTimedOutOrder(ctx context.Context, params TimeoutFailParams) (transitioned bool, err error)
}

// IdempotencyStore abstracts atomic idempotency lock acquisition, completion, and crash release
// backed by checkout_db.idempotency_keys.
type IdempotencyStore interface {
	// Acquire attempts to atomically insert an IN_PROGRESS idempotency record with ttl.
	// If inserted, returns (true, newlyCreatedRecord, nil).
	// If a key already exists, returns (false, existingRecord, nil).
	Acquire(ctx context.Context, key, requestHash string, ttl time.Duration) (acquired bool, existing domain.IdempotencyRecord, err error)

	// Complete transitions an IN_PROGRESS idempotency key to COMPLETED and persists the
	// exact HTTP status code and JSON response body for deterministic replay.
	Complete(ctx context.Context, key string, statusCode int, responseBody []byte) error

	// Release deletes an IN_PROGRESS idempotency key after an unexpected transient failure
	// or panic prior to completion so the client can safely retry with the same key.
	Release(ctx context.Context, key string) error
}

// InventoryClient abstracts synchronous internal calls to the Inventory service.
type InventoryClient interface {
	// GetReservation fetches reservation details via GET /internal/reservations/:id,
	// propagating X-Correlation-ID and X-Internal-Auth within ctx's deadline.
	GetReservation(ctx context.Context, reservationID string) (domain.ReservationSnapshot, error)

	// ConfirmReservation commits a HELD reservation via POST /internal/reservations/:id/confirm.
	ConfirmReservation(ctx context.Context, reservationID, orderID string) error

	// ReleaseReservation releases a HELD reservation via POST /internal/reservations/:id/release.
	ReleaseReservation(ctx context.Context, reservationID, reason string) error
}

// PaymentInitiationRequest carries the order details needed to start asynchronous payment capture.
type PaymentInitiationRequest struct {
	OrderID        string
	ReservationID  string
	UserID         string
	AmountCents    int64
	IdempotencyKey string
	ForceFail      bool
}

// PaymentInitiationResult carries the provider-assigned payment intent identifier.
type PaymentInitiationResult struct {
	PaymentIntentID string
}

// RefundRequest carries the order and payment details for an asynchronous refund.
type RefundRequest struct {
	OrderID         string
	PaymentIntentID string
	AmountCents     int64
	Reason          string
}

// PaymentProvider abstracts outbound payment initiation and refunds with the payment gateway.
type PaymentProvider interface {
	// InitiatePayment starts payment processing for an order and returns the provider intent ID.
	InitiatePayment(ctx context.Context, req PaymentInitiationRequest) (PaymentInitiationResult, error)

	// InitiateRefund enqueues an asynchronous refund for a late-captured expired reservation.
	InitiateRefund(ctx context.Context, req RefundRequest) error
}

// IDGenerator abstracts UUID generation for orders and outbox events.
type IDGenerator interface {
	NewID() string
}

// Clock abstracts current UTC time retrieval for deterministic testing.
type Clock interface {
	Now() time.Time
}

// OrderStats summarizes checkout order counts by status for a (store_id, product_id) pair.
type OrderStats struct {
	StoreID              string `json:"store_id"`
	ProductID            string `json:"product_id"`
	ConfirmedOrders      int    `json:"confirmed_orders"`
	FailedOrders         int    `json:"failed_orders"`
	CancelledOrders      int    `json:"cancelled_orders"`
	PaymentPendingOrders int    `json:"payment_pending_orders"`
}

// OrderStatsReader is an optional read-only port for querying checkout order counts.
type OrderStatsReader interface {
	GetOrderStats(ctx context.Context, storeID, productID string) (OrderStats, error)
}
