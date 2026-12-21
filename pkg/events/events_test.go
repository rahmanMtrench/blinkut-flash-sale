package events_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

// TestEnvelopeAndEventTypesRoundTrip verifies canonical topic constants, common Envelope
// fields (including product_id, store_id, schema_version), and JSON round-trips for all
// 10 inventory and checkout domain event payloads.
func TestEnvelopeAndEventTypesRoundTrip(t *testing.T) {
	t.Parallel()

	if events.TopicInventoryEvents != "inventory.events" ||
		events.TopicCheckoutEvents != "checkout.events" ||
		events.TopicNotificationEvents != "notification.events" ||
		events.TopicDLQ != "blinkut.dlq" {
		t.Fatal("unexpected Kafka topic constant")
	}

	occurred := time.Unix(1_700_000_000, 0).UTC()
	cases := []struct {
		name      string
		eventType string
		payload   any
	}{
		{
			name:      "InventorySeeded",
			eventType: events.EventTypeInventorySeeded,
			payload:   events.InventorySeeded{StoreID: "store-1", ProductID: "prod-1", Stock: 100, PricePaise: 49900},
		},
		{
			name:      "InventoryReserved",
			eventType: events.EventTypeInventoryReserved,
			payload:   events.InventoryReserved{ReservationID: "res-1", UserID: "u1", StoreID: "store-1", ProductID: "prod-1", Quantity: 2, ExpiresAt: occurred.Add(5 * time.Minute)},
		},
		{
			name:      "InventoryConfirmed",
			eventType: events.EventTypeInventoryConfirmed,
			payload:   events.InventoryConfirmed{ReservationID: "res-1", OrderID: "ord-1", StoreID: "store-1", ProductID: "prod-1", Quantity: 2},
		},
		{
			name:      "InventoryReleased",
			eventType: events.EventTypeInventoryReleased,
			payload:   events.InventoryReleased{ReservationID: "res-1", StoreID: "store-1", ProductID: "prod-1", Quantity: 2, Reason: "user_cancelled"},
		},
		{
			name:      "InventoryExpired",
			eventType: events.EventTypeInventoryExpired,
			payload:   events.InventoryExpired{ReservationID: "res-1", StoreID: "store-1", ProductID: "prod-1", Quantity: 2, ExpiredAt: occurred},
		},
		{
			name:      "OrderCreated",
			eventType: events.EventTypeOrderCreated,
			payload:   events.OrderCreated{OrderID: "ord-1", ReservationID: "res-1", UserID: "u1", StoreID: "store-1", ProductID: "prod-1", Quantity: 2, AmountPaise: 99800},
		},
		{
			name:      "PaymentSucceeded",
			eventType: events.EventTypePaymentSucceeded,
			payload:   events.PaymentSucceeded{OrderID: "ord-1", PaymentID: "pay-1", AmountPaise: 99800},
		},
		{
			name:      "PaymentFailed",
			eventType: events.EventTypePaymentFailed,
			payload:   events.PaymentFailed{OrderID: "ord-1", PaymentID: "pay-1", Reason: "insufficient_funds"},
		},
		{
			name:      "OrderConfirmed",
			eventType: events.EventTypeOrderConfirmed,
			payload:   events.OrderConfirmed{OrderID: "ord-1", UserID: "u1", StoreID: "store-1", ProductID: "prod-1", Quantity: 2},
		},
		{
			name:      "OrderCancelled",
			eventType: events.EventTypeOrderCancelled,
			payload:   events.OrderCancelled{OrderID: "ord-1", ReservationID: "res-1", UserID: "u1", StoreID: "store-1", ProductID: "prod-1", Reason: "payment_timeout"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			env, err := events.NewEnvelope("evt-1", tc.eventType, "agg-1", "prod-1", "store-1", "corr-123", occurred, tc.payload)
			if err != nil {
				t.Fatalf("NewEnvelope() error: %v", err)
			}
			if env.SchemaVersion != events.SchemaVersionV1 {
				t.Fatalf("expected schema_version %q, got %q", events.SchemaVersionV1, env.SchemaVersion)
			}
			if env.PartitionKey() != "prod-1" {
				t.Fatalf("expected PartitionKey prod-1, got %q", env.PartitionKey())
			}

			raw, err := json.Marshal(env)
			if err != nil {
				t.Fatalf("Marshal() error: %v", err)
			}

			var decoded events.Envelope
			if err := json.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("Unmarshal() error: %v", err)
			}
			if decoded.EventID != "evt-1" ||
				decoded.EventType != tc.eventType ||
				decoded.AggregateID != "agg-1" ||
				decoded.ProductID != "prod-1" ||
				decoded.StoreID != "store-1" ||
				decoded.CorrelationID != "corr-123" ||
				decoded.SchemaVersion != events.SchemaVersionV1 {
				t.Fatalf("envelope field mismatch: %+v", decoded)
			}
		})
	}
}
