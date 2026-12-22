package domain_test

import (
	"errors"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
)

// TestValidateSeedInput verifies pure domain validation for Seed requests.
func TestValidateSeedInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		storeID   string
		productID string
		stock     int
		wantErr   error
	}{
		{name: "valid positive stock", storeID: "store-1", productID: "prod-1", stock: 50},
		{name: "valid zero stock", storeID: "store-1", productID: "prod-1", stock: 0},
		{name: "blank store_id", storeID: "  ", productID: "prod-1", stock: 10, wantErr: domain.ErrInvalidInput},
		{name: "blank product_id", storeID: "store-1", productID: "", stock: 10, wantErr: domain.ErrInvalidInput},
		{name: "negative stock", storeID: "store-1", productID: "prod-1", stock: -1, wantErr: domain.ErrInvalidInput},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := domain.ValidateSeedInput(tc.storeID, tc.productID, tc.stock)
			if tc.wantErr == nil && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// TestValidateReserveInput verifies pure domain validation for Reserve requests.
func TestValidateReserveInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		storeID   string
		productID string
		userID    string
		qty       int
		ttl       time.Duration
		wantErr   error
	}{
		{name: "valid", storeID: "store-1", productID: "prod-1", userID: "u-1", qty: 2, ttl: 5 * time.Minute},
		{name: "empty store", storeID: "", productID: "prod-1", userID: "u-1", qty: 1, ttl: time.Minute, wantErr: domain.ErrInvalidInput},
		{name: "empty product", storeID: "store-1", productID: " ", userID: "u-1", qty: 1, ttl: time.Minute, wantErr: domain.ErrInvalidInput},
		{name: "empty user", storeID: "store-1", productID: "prod-1", userID: "", qty: 1, ttl: time.Minute, wantErr: domain.ErrInvalidInput},
		{name: "zero qty", storeID: "store-1", productID: "prod-1", userID: "u-1", qty: 0, ttl: time.Minute, wantErr: domain.ErrInvalidInput},
		{name: "negative qty", storeID: "store-1", productID: "prod-1", userID: "u-1", qty: -3, ttl: time.Minute, wantErr: domain.ErrInvalidInput},
		{name: "zero ttl", storeID: "store-1", productID: "prod-1", userID: "u-1", qty: 1, ttl: 0, wantErr: domain.ErrInvalidInput},
		{name: "negative ttl", storeID: "store-1", productID: "prod-1", userID: "u-1", qty: 1, ttl: -time.Second, wantErr: domain.ErrInvalidInput},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := domain.ValidateReserveInput(tc.storeID, tc.productID, tc.userID, tc.qty, tc.ttl)
			if tc.wantErr == nil && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// TestReservation_CanConfirm verifies the reservation confirmation state machine.
func TestReservation_CanConfirm(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name     string
		res      domain.Reservation
		wantNoop bool
		wantErr  error
	}{
		{
			name:     "active HELD can confirm",
			res:      domain.Reservation{Status: domain.StatusHeld, ExpiresAt: now.Add(time.Minute)},
			wantNoop: false,
		},
		{
			name:     "already CONFIRMED is idempotent noop",
			res:      domain.Reservation{Status: domain.StatusConfirmed, ExpiresAt: now.Add(-time.Hour)},
			wantNoop: true,
		},
		{
			name:    "RELEASED returns ErrReservationReleased",
			res:     domain.Reservation{Status: domain.StatusReleased, ExpiresAt: now.Add(time.Minute)},
			wantErr: domain.ErrReservationReleased,
		},
		{
			name:    "EXPIRED returns ErrReservationExpired",
			res:     domain.Reservation{Status: domain.StatusExpired, ExpiresAt: now.Add(-time.Minute)},
			wantErr: domain.ErrReservationExpired,
		},
		{
			name:    "HELD past expires_at returns ErrReservationExpired",
			res:     domain.Reservation{Status: domain.StatusHeld, ExpiresAt: now},
			wantErr: domain.ErrReservationExpired,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			noop, err := tc.res.CanConfirm(now)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got err %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if noop != tc.wantNoop {
				t.Fatalf("got noop=%v, want %v", noop, tc.wantNoop)
			}
		})
	}
}

// TestReservation_CanRelease verifies the reservation release state machine.
func TestReservation_CanRelease(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		status   domain.ReservationStatus
		wantNoop bool
		wantErr  error
	}{
		{name: "HELD can release", status: domain.StatusHeld, wantNoop: false},
		{name: "RELEASED is idempotent noop", status: domain.StatusReleased, wantNoop: true},
		{name: "EXPIRED is idempotent noop", status: domain.StatusExpired, wantNoop: true},
		{name: "CONFIRMED returns ErrAlreadyConfirmed", status: domain.StatusConfirmed, wantErr: domain.ErrAlreadyConfirmed},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			noop, err := (domain.Reservation{Status: tc.status}).CanRelease()
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got err %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if noop != tc.wantNoop {
				t.Fatalf("got noop=%v, want %v", noop, tc.wantNoop)
			}
		})
	}
}

// TestInventoryItem_CheckInvariant verifies stock conservation bounds.
func TestInventoryItem_CheckInvariant(t *testing.T) {
	t.Parallel()

	valid := domain.InventoryItem{TotalStock: 10, AvailableStock: 4, ReservedStock: 3}
	if err := valid.CheckInvariant(); err != nil {
		t.Fatalf("expected valid invariant, got %v", err)
	}

	badNeg := domain.InventoryItem{TotalStock: 10, AvailableStock: -1, ReservedStock: 3}
	if err := badNeg.CheckInvariant(); err == nil {
		t.Fatal("expected error for negative available_stock")
	}

	badSum := domain.InventoryItem{TotalStock: 10, AvailableStock: 6, ReservedStock: 5}
	if err := badSum.CheckInvariant(); err == nil {
		t.Fatal("expected error when available + reserved > total_stock")
	}
}

// TestReservation_CanExpire verifies TTL expiration state transitions.
func TestReservation_CanExpire(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name     string
		res      domain.Reservation
		wantNoop bool
		wantErr  bool
	}{
		{
			name:     "HELD at expires_at can expire",
			res:      domain.Reservation{Status: domain.StatusHeld, ExpiresAt: now},
			wantNoop: false,
		},
		{
			name:     "HELD past expires_at can expire",
			res:      domain.Reservation{Status: domain.StatusHeld, ExpiresAt: now.Add(-time.Second)},
			wantNoop: false,
		},
		{
			name:     "HELD before expires_at is noop",
			res:      domain.Reservation{Status: domain.StatusHeld, ExpiresAt: now.Add(time.Second)},
			wantNoop: true,
		},
		{
			name:     "CONFIRMED is noop",
			res:      domain.Reservation{Status: domain.StatusConfirmed, ExpiresAt: now.Add(-time.Second)},
			wantNoop: true,
		},
		{
			name:     "RELEASED is noop",
			res:      domain.Reservation{Status: domain.StatusReleased, ExpiresAt: now.Add(-time.Second)},
			wantNoop: true,
		},
		{
			name:     "EXPIRED is noop",
			res:      domain.Reservation{Status: domain.StatusExpired, ExpiresAt: now.Add(-time.Second)},
			wantNoop: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			noop, err := tc.res.CanExpire(now)
			if tc.wantErr && err == nil {
				t.Fatal("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if noop != tc.wantNoop {
				t.Fatalf("got noop=%v, want %v", noop, tc.wantNoop)
			}
		})
	}
}
