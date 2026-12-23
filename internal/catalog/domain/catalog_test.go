package domain_test

import (
	"errors"
	"testing"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
)

func TestParseInventoryEvent(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		raw       string
		wantType  string
		wantStock *int
		wantDelta int
		wantVer   int64
		wantErr   bool
	}{
		{
			name: "seeded with authoritative stock and version",
			raw: `{
				"event_id":"00000000-0000-4000-8000-000000000001",
				"event_type":"InventorySeeded",
				"store_id":"store-1",
				"product_id":"prod-1",
				"occurred_at":"2026-01-01T00:00:00Z",
				"payload":{"store_id":"store-1","product_id":"prod-1","stock":25,"price_paise":149900,"name":"VoltCharge","available_stock":25,"version":2}
			}`,
			wantType:  domain.EventTypeInventorySeeded,
			wantStock: intPtr(25),
			wantVer:   2,
		},
		{
			name: "reserved with version and delta",
			raw: `{
				"event_id":"00000000-0000-4000-8000-000000000002",
				"event_type":"InventoryReserved",
				"store_id":"store-1",
				"product_id":"prod-1",
				"occurred_at":"2026-01-01T00:01:00Z",
				"payload":{"reservation_id":"r1","user_id":"u1","store_id":"store-1","product_id":"prod-1","quantity":3,"expires_at":"2026-01-01T00:06:00Z","available_stock":22,"version":3}
			}`,
			wantType:  domain.EventTypeInventoryReserved,
			wantStock: intPtr(22),
			wantDelta: -3,
			wantVer:   3,
		},
		{
			name: "released legacy without version",
			raw: `{
				"event_id":"00000000-0000-4000-8000-000000000003",
				"event_type":"InventoryReleased",
				"store_id":"store-1",
				"product_id":"prod-1",
				"occurred_at":"2026-01-01T00:02:00Z",
				"payload":{"reservation_id":"r1","store_id":"store-1","product_id":"prod-1","quantity":2,"reason":"cancel"}
			}`,
			wantType:  domain.EventTypeInventoryReleased,
			wantDelta: 2,
			wantVer:   0,
		},
		{
			name:    "missing event_id",
			raw:     `{"event_type":"InventorySeeded","store_id":"store-1","product_id":"prod-1","payload":{"stock":5}}`,
			wantErr: true,
		},
		{
			name:    "unsupported event_type",
			raw:     `{"event_id":"e1","event_type":"OrderCreated","store_id":"store-1","product_id":"prod-1","payload":{}}`,
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := domain.ParseInventoryEvent([]byte(tc.raw))
			if tc.wantErr {
				if !errors.Is(err, domain.ErrInvalidInput) {
					t.Fatalf("expected ErrInvalidInput, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseInventoryEvent() error: %v", err)
			}
			if got.EventType != tc.wantType {
				t.Fatalf("EventType = %q, want %q", got.EventType, tc.wantType)
			}
			if got.Delta != tc.wantDelta {
				t.Fatalf("Delta = %d, want %d", got.Delta, tc.wantDelta)
			}
			if got.Version != tc.wantVer {
				t.Fatalf("Version = %d, want %d", got.Version, tc.wantVer)
			}
			if tc.wantStock != nil {
				if got.AuthoritativeStock == nil || *got.AuthoritativeStock != *tc.wantStock {
					t.Fatalf("AuthoritativeStock = %v, want %d", got.AuthoritativeStock, *tc.wantStock)
				}
			}
		})
	}
}

func intPtr(v int) *int { return &v }
