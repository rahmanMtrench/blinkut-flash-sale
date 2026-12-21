// Package events defines canonical Redpanda/Kafka topic names and the shared
// domain event JSON envelope contract used across Blinkut services.
package events

import (
	"encoding/json"
	"time"
)

const (
	// TopicInventoryEvents carries stock reservation, release, and confirmation events.
	TopicInventoryEvents = "inventory.events"
	// TopicCheckoutEvents carries saga order creation, payment, and compensation events.
	TopicCheckoutEvents = "checkout.events"
	// TopicNotificationEvents carries asynchronous customer notification jobs.
	TopicNotificationEvents = "notification.events"
	// TopicDLQ stores unprocessable or poison messages routed to the dead-letter queue.
	TopicDLQ = "blinkut.dlq"
)

// Envelope is the canonical JSON wrapper published to Redpanda via the transactional outbox.
type Envelope struct {
	EventID       string          `json:"event_id"`
	EventType     string          `json:"event_type"`
	AggregateID   string          `json:"aggregate_id"`
	PartitionKey  string          `json:"partition_key"`
	CorrelationID string          `json:"correlation_id"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Payload       json.RawMessage `json:"payload"`
}
