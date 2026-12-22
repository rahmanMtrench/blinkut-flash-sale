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
