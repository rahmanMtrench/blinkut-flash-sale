// Package ports defines outbound interface contracts required by the Blinkut Checkout
// application layer for order/outbox persistence, idempotency locking, inventory verification,
// asynchronous payment initiation, ID generation, and time.
package ports

import (
	"context"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
)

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

// OrderRepository abstracts ACID transactional persistence for checkout orders and outbox events.
type OrderRepository interface {
	// CreateOrderWithOutbox inserts order and outbox into checkout_db within a single ACID
	// transaction. Returns domain.ErrOrderAlreadyExists if reservation_id is already checked out.
	CreateOrderWithOutbox(ctx context.Context, order domain.Order, outbox OutboxMessage) error

	// GetOrder fetches an order by its UUID, returning domain.ErrOrderNotFound when absent.
	GetOrder(ctx context.Context, orderID string) (domain.Order, error)

	// UpdatePaymentIntent records the external payment_intent_id on an existing order.
	UpdatePaymentIntent(ctx context.Context, orderID, paymentIntentID string) error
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
}

// PaymentInitiationRequest carries the order details needed to start asynchronous payment capture.
type PaymentInitiationRequest struct {
	OrderID        string
	ReservationID  string
	UserID         string
	AmountCents    int64
	IdempotencyKey string
}

// PaymentInitiationResult carries the provider-assigned payment intent identifier.
type PaymentInitiationResult struct {
	PaymentIntentID string
}

// PaymentProvider abstracts outbound payment initiation with the external payment gateway.
type PaymentProvider interface {
	// InitiatePayment starts payment processing for an order and returns the provider intent ID.
	InitiatePayment(ctx context.Context, req PaymentInitiationRequest) (PaymentInitiationResult, error)
}

// IDGenerator abstracts UUID generation for orders and outbox events.
type IDGenerator interface {
	NewID() string
}

// Clock abstracts current UTC time retrieval for deterministic testing.
type Clock interface {
	Now() time.Time
}
