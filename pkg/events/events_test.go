package events_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

// TestEnvelopeJSONRoundTrip verifies canonical topic constants and JSON serialization.
func TestEnvelopeJSONRoundTrip(t *testing.T) {
	t.Parallel()

	if events.TopicInventoryEvents != "inventory.events" ||
		events.TopicCheckoutEvents != "checkout.events" ||
		events.TopicNotificationEvents != "notification.events" ||
		events.TopicDLQ != "blinkut.dlq" {
		t.Fatal("unexpected Kafka topic constant")
	}

	in := events.Envelope{
		EventID:       "evt-1",
		EventType:     "inventory.reserved",
		AggregateID:   "res-9",
		PartitionKey:  "prod-5",
		CorrelationID: "corr-123",
		OccurredAt:    time.Unix(1_700_000_000, 0).UTC(),
		Payload:       json.RawMessage(`{"qty":1}`),
	}

	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}
	var out events.Envelope
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	if out.EventID != in.EventID || out.PartitionKey != in.PartitionKey || out.CorrelationID != in.CorrelationID {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", out, in)
	}
}
