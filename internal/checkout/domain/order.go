package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// OrderStatus represents the lifecycle state of a Checkout order in the saga.
type OrderStatus string

const (
	// StatusPending is the initial transient order state before payment initiation.
	StatusPending OrderStatus = "PENDING"
	// StatusPaymentPending indicates the order is awaiting asynchronous payment settlement.
	StatusPaymentPending OrderStatus = "PAYMENT_PENDING"
	// StatusConfirmed indicates payment succeeded and inventory was permanently confirmed.
	StatusConfirmed OrderStatus = "CONFIRMED"
	// StatusCompensating indicates a failure occurred and inventory release compensation is underway.
	StatusCompensating OrderStatus = "COMPENSATING"
	// StatusFailed indicates payment or confirmation failed permanently.
	StatusFailed OrderStatus = "FAILED"
	// StatusCancelled indicates the order was cancelled and inventory hold released.
	StatusCancelled OrderStatus = "CANCELLED"
)

// IdempotencyStatus represents the execution state of an idempotency lock row.
type IdempotencyStatus string

const (
	// IdempotencyInProgress indicates a request holding the key is actively running the saga.
	IdempotencyInProgress IdempotencyStatus = "IN_PROGRESS"
	// IdempotencyCompleted indicates the request finished and cached its HTTP response.
	IdempotencyCompleted IdempotencyStatus = "COMPLETED"
)

// Order represents a persisted checkout order row in checkout_db.orders.
type Order struct {
	ID              string
	ReservationID   string
	UserID          string
	StoreID         string
	ProductID       string
	Qty             int
	AmountCents     int64
	Status          OrderStatus
	PaymentIntentID string
	FailureReason   string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// CheckoutResult is the canonical response payload returned by StartCheckout / POST /api/checkout.
type CheckoutResult struct {
	ID            string      `json:"id"`
	ReservationID string      `json:"reservation_id"`
	Status        OrderStatus `json:"status"`
}

// OrderView is the canonical read projection returned by GetOrder / GET /api/orders/{id}.
type OrderView struct {
	ID            string      `json:"id"`
	ReservationID string      `json:"reservation_id"`
	StoreID       string      `json:"store_id"`
	ProductID     string      `json:"product_id"`
	Qty           int         `json:"qty"`
	Status        OrderStatus `json:"status"`
	FailureReason string      `json:"failure_reason,omitempty"`
	CreatedAt     time.Time   `json:"created_at"`
	UpdatedAt     time.Time   `json:"updated_at"`
}

// ToView converts an Order entity into its external OrderView representation.
func (o Order) ToView() OrderView {
	return OrderView{
		ID:            o.ID,
		ReservationID: o.ReservationID,
		StoreID:       o.StoreID,
		ProductID:     o.ProductID,
		Qty:           o.Qty,
		Status:        o.Status,
		FailureReason: o.FailureReason,
		CreatedAt:     o.CreatedAt,
		UpdatedAt:     o.UpdatedAt,
	}
}

// IdempotencyRecord represents a stored row in checkout_db.idempotency_keys.
type IdempotencyRecord struct {
	Key            string
	RequestHash    string
	Status         IdempotencyStatus
	ResponseStatus int
	ResponseBody   []byte
	CreatedAt      time.Time
	ExpiresAt      time.Time
}

// ReservationSnapshot represents the reservation state fetched from the Inventory service.
type ReservationSnapshot struct {
	ReservationID string
	UserID        string
	StoreID       string
	ProductID     string
	Qty           int
	PriceCents    int64
	Status        string
	ExpiresAt     time.Time
}

// ValidateForCheckout verifies that the reservation belongs to userID, is currently in HELD
// status, has positive quantity, and has not expired at time now.
// Returns ErrReservationForbidden, ErrReservationNotHeld, or ErrInvalidInput on violation.
func (r ReservationSnapshot) ValidateForCheckout(userID string, now time.Time) error {
	if strings.TrimSpace(r.UserID) == "" || r.UserID != userID {
		return ErrReservationForbidden
	}
	if r.Status != "HELD" {
		return fmt.Errorf("%w: status is %s", ErrReservationNotHeld, r.Status)
	}
	if !r.ExpiresAt.IsZero() && !r.ExpiresAt.After(now) {
		return fmt.Errorf("%w: reservation expired at %s", ErrReservationNotHeld, r.ExpiresAt.UTC().Format(time.RFC3339))
	}
	if r.Qty <= 0 || strings.TrimSpace(r.StoreID) == "" || strings.TrimSpace(r.ProductID) == "" {
		return fmt.Errorf("%w: incomplete reservation metadata", ErrInvalidInput)
	}
	return nil
}

// ValidateCheckoutInput validates required identifiers for StartCheckout.
// Returns ErrMissingIdempotencyKey if idempotencyKey is blank, or ErrInvalidInput if userID or reservationID is blank.
func ValidateCheckoutInput(userID, reservationID, idempotencyKey string) error {
	if strings.TrimSpace(idempotencyKey) == "" {
		return ErrMissingIdempotencyKey
	}
	if strings.TrimSpace(userID) == "" {
		return fmt.Errorf("%w: user_id is required", ErrInvalidInput)
	}
	if strings.TrimSpace(reservationID) == "" {
		return fmt.Errorf("%w: reservation_id is required", ErrInvalidInput)
	}
	return nil
}

// ValidateOrderID validates that orderID is non-blank.
// Returns ErrInvalidInput when empty or whitespace.
func ValidateOrderID(orderID string) error {
	if strings.TrimSpace(orderID) == "" {
		return fmt.Errorf("%w: order_id is required", ErrInvalidInput)
	}
	return nil
}

// WebhookOutcome represents the normalized payment settlement outcome from a webhook.
type WebhookOutcome string

const (
	// WebhookSucceeded indicates payment authorization and capture succeeded.
	WebhookSucceeded WebhookOutcome = "SUCCEEDED"
	// WebhookFailed indicates payment authorization or capture failed or was declined.
	WebhookFailed WebhookOutcome = "FAILED"
)

// PaymentWebhook represents a normalized, verified payment provider webhook event.
type PaymentWebhook struct {
	WebhookID string
	OrderID   string
	PaymentID string
	Outcome   WebhookOutcome
	Reason    string
}

// ParsePaymentWebhook flexibly unmarshals a payment webhook JSON payload, accepting
// order_id/orderId (including nested data.*), status/event/type variants, and
// webhook_id/id/event_id (falling back to hex(sha256(rawBody)) when omitted).
func ParsePaymentWebhook(rawBody []byte) (PaymentWebhook, error) {
	if len(strings.TrimSpace(string(rawBody))) == 0 {
		return PaymentWebhook{}, fmt.Errorf("%w: empty webhook body", ErrInvalidInput)
	}

	var root map[string]any
	if err := json.Unmarshal(rawBody, &root); err != nil || root == nil {
		return PaymentWebhook{}, fmt.Errorf("%w: invalid webhook json", ErrInvalidInput)
	}

	var data map[string]any
	if nested, ok := root["data"].(map[string]any); ok {
		data = nested
	}

	orderID := firstStringField(root, data, "order_id", "orderId")
	if orderID == "" {
		return PaymentWebhook{}, fmt.Errorf("%w: order_id is required", ErrInvalidInput)
	}

	rawStatus := strings.ToLower(firstStringField(root, data, "status", "event", "type"))
	var outcome WebhookOutcome
	switch rawStatus {
	case "succeeded", "paid", "confirmed", "payment.succeeded", "payment_succeeded":
		outcome = WebhookSucceeded
	case "failed", "declined", "cancelled", "canceled", "payment.failed", "payment_failed":
		outcome = WebhookFailed
	default:
		return PaymentWebhook{}, fmt.Errorf("%w: unsupported webhook status %q", ErrInvalidInput, rawStatus)
	}

	webhookID := firstStringField(root, data, "webhook_id", "id", "event_id")
	if webhookID == "" {
		sum := sha256.Sum256(rawBody)
		webhookID = hex.EncodeToString(sum[:])
	}

	paymentID := firstStringField(root, data, "payment_id", "payment_intent_id", "paymentId")
	reason := firstStringField(root, data, "reason", "failure_reason")
	if outcome == WebhookFailed && reason == "" {
		reason = "payment_failed"
	}

	return PaymentWebhook{
		WebhookID: webhookID,
		OrderID:   orderID,
		PaymentID: paymentID,
		Outcome:   outcome,
		Reason:    reason,
	}, nil
}

func firstStringField(root, data map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := root[k].(string); ok {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				return trimmed
			}
		}
	}
	if data != nil {
		for _, k := range keys {
			if s, ok := data[k].(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					return trimmed
				}
			}
		}
	}
	return ""
}
