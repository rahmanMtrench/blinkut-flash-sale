package domain_test

import (
	"errors"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
)

func TestValidateCheckoutInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		userID         string
		reservationID  string
		idempotencyKey string
		wantErr        error
	}{
		{
			name:           "valid inputs",
			userID:         "user-1",
			reservationID:  "res-1",
			idempotencyKey: "key-1",
			wantErr:        nil,
		},
		{
			name:           "missing idempotency key",
			userID:         "user-1",
			reservationID:  "res-1",
			idempotencyKey: "   ",
			wantErr:        domain.ErrMissingIdempotencyKey,
		},
		{
			name:           "missing user id",
			userID:         "",
			reservationID:  "res-1",
			idempotencyKey: "key-1",
			wantErr:        domain.ErrInvalidInput,
		},
		{
			name:           "missing reservation id",
			userID:         "user-1",
			reservationID:  "",
			idempotencyKey: "key-1",
			wantErr:        domain.ErrInvalidInput,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := domain.ValidateCheckoutInput(tc.userID, tc.reservationID, tc.idempotencyKey)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("expected nil error, got %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got error %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestReservationSnapshot_ValidateForCheckout(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name     string
		snapshot domain.ReservationSnapshot
		userID   string
		wantErr  error
	}{
		{
			name: "valid held reservation",
			snapshot: domain.ReservationSnapshot{
				ReservationID: "res-1",
				UserID:        "user-1",
				StoreID:       "store-1",
				ProductID:     "prod-1",
				Qty:           2,
				Status:        "HELD",
				ExpiresAt:     now.Add(5 * time.Minute),
			},
			userID:  "user-1",
			wantErr: nil,
		},
		{
			name: "wrong user",
			snapshot: domain.ReservationSnapshot{
				ReservationID: "res-1",
				UserID:        "user-2",
				StoreID:       "store-1",
				ProductID:     "prod-1",
				Qty:           2,
				Status:        "HELD",
				ExpiresAt:     now.Add(5 * time.Minute),
			},
			userID:  "user-1",
			wantErr: domain.ErrReservationForbidden,
		},
		{
			name: "already confirmed",
			snapshot: domain.ReservationSnapshot{
				ReservationID: "res-1",
				UserID:        "user-1",
				StoreID:       "store-1",
				ProductID:     "prod-1",
				Qty:           2,
				Status:        "CONFIRMED",
				ExpiresAt:     now.Add(5 * time.Minute),
			},
			userID:  "user-1",
			wantErr: domain.ErrReservationNotHeld,
		},
		{
			name: "expired timestamp",
			snapshot: domain.ReservationSnapshot{
				ReservationID: "res-1",
				UserID:        "user-1",
				StoreID:       "store-1",
				ProductID:     "prod-1",
				Qty:           2,
				Status:        "HELD",
				ExpiresAt:     now.Add(-1 * time.Second),
			},
			userID:  "user-1",
			wantErr: domain.ErrReservationNotHeld,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := tc.snapshot.ValidateForCheckout(tc.userID, now)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("expected nil error, got %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got error %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestParsePaymentWebhook(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		body        string
		wantOrderID string
		wantOutcome domain.WebhookOutcome
		wantHasID   bool
		wantErr     error
	}{
		{
			name:        "standard payload",
			body:        `{"webhook_id":"wh-1","order_id":"ord-1","payment_id":"pi-1","status":"succeeded"}`,
			wantOrderID: "ord-1",
			wantOutcome: domain.WebhookSucceeded,
			wantHasID:   true,
		},
		{
			name:        "camelCase orderId and event without webhook_id",
			body:        `{"orderId":"ord-2","event":"payment.succeeded"}`,
			wantOrderID: "ord-2",
			wantOutcome: domain.WebhookSucceeded,
			wantHasID:   true,
		},
		{
			name:        "nested data failed",
			body:        `{"id":"evt-3","type":"payment_failed","data":{"order_id":"ord-3","reason":"insufficient_funds"}}`,
			wantOrderID: "ord-3",
			wantOutcome: domain.WebhookFailed,
			wantHasID:   true,
		},
		{
			name:    "unsupported status",
			body:    `{"order_id":"ord-4","status":"pending"}`,
			wantErr: domain.ErrInvalidInput,
		},
		{
			name:    "missing order_id",
			body:    `{"status":"succeeded"}`,
			wantErr: domain.ErrInvalidInput,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := domain.ParsePaymentWebhook([]byte(tc.body))
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got err=%v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.OrderID != tc.wantOrderID || got.Outcome != tc.wantOutcome {
				t.Fatalf("got %+v, want order=%s outcome=%s", got, tc.wantOrderID, tc.wantOutcome)
			}
			if tc.wantHasID && got.WebhookID == "" {
				t.Fatal("expected non-empty WebhookID")
			}
		})
	}

	// Verify deterministic sha256 fallback for identical raw payloads without webhook_id
	raw := []byte(`{"orderId":"ord-det","event":"payment.succeeded"}`)
	w1, _ := domain.ParsePaymentWebhook(raw)
	w2, _ := domain.ParsePaymentWebhook(raw)
	if w1.WebhookID != w2.WebhookID || len(w1.WebhookID) != 64 {
		t.Fatalf("expected deterministic 64-char sha256 webhook_id, got %q vs %q", w1.WebhookID, w2.WebhookID)
	}
}
