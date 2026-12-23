// Package events defines canonical Redpanda/Kafka topic names, the shared
// domain event envelope contract, and strongly-typed event payloads across Blinkut services.
package events

import (
	"encoding/json"
	"fmt"
	"time"
)

const (
	// TopicInventoryEvents carries stock seeding, reservation, confirmation, release, and expiry events.
	TopicInventoryEvents = "inventory.events"
	// TopicCheckoutEvents carries saga order creation, payment outcome, and cancellation events.
	TopicCheckoutEvents = "checkout.events"
	// TopicNotificationEvents carries asynchronous customer notification jobs.
	TopicNotificationEvents = "notification.events"
	// TopicDLQ stores unprocessable or poison messages routed to the dead-letter queue.
	TopicDLQ = "blinkut.dlq"

	// SchemaVersionV1 is the current semantic contract version for all Blinkut domain events.
	SchemaVersionV1 = "1.0"

	// HeaderSimulateFail triggers a simulated transient/poison-pill failure in Notifier for DLQ testing.
	HeaderSimulateFail = "X-Simulate-Fail"
	// HeaderReplayed marks records re-published from blinkut.dlq by the replay CLI.
	HeaderReplayed = "X-Replayed"
	// HeaderOriginalTopic records the source topic on DLQ messages.
	HeaderOriginalTopic = "X-Original-Topic"
	// HeaderOriginalPartition records the source partition on DLQ messages.
	HeaderOriginalPartition = "X-Original-Partition"
	// HeaderOriginalOffset records the source offset on DLQ messages.
	HeaderOriginalOffset = "X-Original-Offset"
	// HeaderFailureReason records the terminal error reason on DLQ messages.
	HeaderFailureReason = "X-Failure-Reason"
	// HeaderFailedAt records the RFC3339 failure timestamp on DLQ messages.
	HeaderFailedAt = "X-Failed-At"
)

const (
	// EventTypeInventorySeeded is emitted when store/product stock is seeded or reset.
	EventTypeInventorySeeded = "InventorySeeded"
	// EventTypeInventoryReserved is emitted when stock is atomically held for a cart reservation.
	EventTypeInventoryReserved = "InventoryReserved"
	// EventTypeInventoryConfirmed is emitted when a reserved hold is permanently committed to an order.
	EventTypeInventoryConfirmed = "InventoryConfirmed"
	// EventTypeInventoryReleased is emitted when a user or compensator explicitly releases a hold.
	EventTypeInventoryReleased = "InventoryReleased"
	// EventTypeInventoryExpired is emitted when the TTL reaper reclaims an expired reservation hold.
	EventTypeInventoryExpired = "InventoryExpired"

	// EventTypeOrderCreated is emitted when a checkout saga creates a pending order.
	EventTypeOrderCreated = "OrderCreated"
	// EventTypePaymentSucceeded is emitted when a verified payment webhook confirms settlement.
	EventTypePaymentSucceeded = "PaymentSucceeded"
	// EventTypePaymentFailed is emitted when payment authorization or settlement fails.
	EventTypePaymentFailed = "PaymentFailed"
	// EventTypeOrderConfirmed is emitted when inventory confirmation completes for a paid order.
	EventTypeOrderConfirmed = "OrderConfirmed"
	// EventTypeOrderCancelled is emitted when a saga compensates and cancels an unpaid or failed order.
	EventTypeOrderCancelled = "OrderCancelled"
)

// Envelope is the canonical JSON wrapper published to Redpanda via the transactional outbox.
// Every domain event carries correlation, partition, and schema metadata alongside its payload.
type Envelope struct {
	EventID       string          `json:"event_id"`
	EventType     string          `json:"event_type"`
	AggregateID   string          `json:"aggregate_id"`
	ProductID     string          `json:"product_id"`
	StoreID       string          `json:"store_id"`
	CorrelationID string          `json:"correlation_id"`
	OccurredAt    time.Time       `json:"occurred_at"`
	SchemaVersion string          `json:"schema_version"`
	Payload       json.RawMessage `json:"payload"`
}

// PartitionKey returns the Kafka partition key used to guarantee strict per-product ordering,
// falling back to AggregateID when ProductID is empty.
func (e Envelope) PartitionKey() string {
	if e.ProductID != "" {
		return e.ProductID
	}
	return e.AggregateID
}

// NewEnvelope marshals payload into JSON and constructs a versioned Envelope at occurredAt.
// Returns an error if payload cannot be marshaled to JSON.
func NewEnvelope(
	eventID, eventType, aggregateID, productID, storeID, correlationID string,
	occurredAt time.Time,
	payload any,
) (Envelope, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, fmt.Errorf("events: marshal %s payload: %w", eventType, err)
	}
	return Envelope{
		EventID:       eventID,
		EventType:     eventType,
		AggregateID:   aggregateID,
		ProductID:     productID,
		StoreID:       storeID,
		CorrelationID: correlationID,
		OccurredAt:    occurredAt.UTC(),
		SchemaVersion: SchemaVersionV1,
		Payload:       raw,
	}, nil
}

// InventorySeeded is the payload for EventTypeInventorySeeded.
type InventorySeeded struct {
	StoreID        string `json:"store_id"`
	ProductID      string `json:"product_id"`
	Stock          int    `json:"stock"`
	PricePaise     int64  `json:"price_paise,omitempty"`
	Name           string `json:"name,omitempty"`
	IsFlashSale    *bool  `json:"is_flash_sale,omitempty"`
	AvailableStock *int   `json:"available_stock,omitempty"`
	Version        int64  `json:"version,omitempty"`
}

// InventoryReserved is the payload for EventTypeInventoryReserved.
type InventoryReserved struct {
	ReservationID  string    `json:"reservation_id"`
	UserID         string    `json:"user_id"`
	StoreID        string    `json:"store_id"`
	ProductID      string    `json:"product_id"`
	Quantity       int       `json:"quantity"`
	ExpiresAt      time.Time `json:"expires_at"`
	AvailableStock *int      `json:"available_stock,omitempty"`
	Version        int64     `json:"version,omitempty"`
}

// InventoryConfirmed is the payload for EventTypeInventoryConfirmed.
type InventoryConfirmed struct {
	ReservationID  string `json:"reservation_id"`
	OrderID        string `json:"order_id"`
	StoreID        string `json:"store_id"`
	ProductID      string `json:"product_id"`
	Quantity       int    `json:"quantity"`
	AvailableStock *int   `json:"available_stock,omitempty"`
	Version        int64  `json:"version,omitempty"`
}

// InventoryReleased is the payload for EventTypeInventoryReleased.
type InventoryReleased struct {
	ReservationID  string `json:"reservation_id"`
	StoreID        string `json:"store_id"`
	ProductID      string `json:"product_id"`
	Quantity       int    `json:"quantity"`
	Reason         string `json:"reason"`
	AvailableStock *int   `json:"available_stock,omitempty"`
	Version        int64  `json:"version,omitempty"`
}

// InventoryExpired is the payload for EventTypeInventoryExpired.
type InventoryExpired struct {
	ReservationID  string    `json:"reservation_id"`
	StoreID        string    `json:"store_id"`
	ProductID      string    `json:"product_id"`
	Quantity       int       `json:"quantity"`
	ExpiredAt      time.Time `json:"expired_at"`
	AvailableStock *int      `json:"available_stock,omitempty"`
	Version        int64     `json:"version,omitempty"`
}

// OrderCreated is the payload for EventTypeOrderCreated.
type OrderCreated struct {
	OrderID       string `json:"order_id"`
	ReservationID string `json:"reservation_id"`
	UserID        string `json:"user_id"`
	StoreID       string `json:"store_id"`
	ProductID     string `json:"product_id"`
	Quantity      int    `json:"quantity"`
	AmountPaise   int64  `json:"amount_paise"`
}

// PaymentSucceeded is the payload for EventTypePaymentSucceeded.
type PaymentSucceeded struct {
	OrderID     string `json:"order_id"`
	PaymentID   string `json:"payment_id"`
	AmountPaise int64  `json:"amount_paise"`
}

// PaymentFailed is the payload for EventTypePaymentFailed.
type PaymentFailed struct {
	OrderID   string `json:"order_id"`
	PaymentID string `json:"payment_id"`
	Reason    string `json:"reason"`
}

// OrderConfirmed is the payload for EventTypeOrderConfirmed.
type OrderConfirmed struct {
	OrderID   string `json:"order_id"`
	UserID    string `json:"user_id"`
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Quantity  int    `json:"quantity"`
}

// OrderCancelled is the payload for EventTypeOrderCancelled.
type OrderCancelled struct {
	OrderID       string `json:"order_id"`
	ReservationID string `json:"reservation_id"`
	UserID        string `json:"user_id"`
	StoreID       string `json:"store_id"`
	ProductID     string `json:"product_id"`
	Reason        string `json:"reason"`
}

// DLQMessage wraps a dead-lettered Kafka record published to blinkut.dlq with failure
// provenance metadata and the original message payload for inspection and replay.
type DLQMessage struct {
	OriginalTopic     string          `json:"original_topic"`
	OriginalPartition int32           `json:"original_partition"`
	OriginalOffset    int64           `json:"original_offset"`
	PartitionKey      string          `json:"partition_key"`
	EventType         string          `json:"event_type,omitempty"`
	EventID           string          `json:"event_id,omitempty"`
	ErrorReason       string          `json:"error_reason"`
	FailedAt          time.Time       `json:"failed_at"`
	OriginalMessage   json.RawMessage `json:"original_message,omitempty"`
	OriginalRawBase64 string          `json:"original_raw_base64,omitempty"`
}
