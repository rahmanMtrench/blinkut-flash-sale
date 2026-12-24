package domain

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// ReservationStatus represents the lifecycle state of a stock reservation hold.
type ReservationStatus string

const (
	// StatusHeld denotes an active, unconfirmed stock hold bounded by ExpiresAt.
	StatusHeld ReservationStatus = "HELD"
	// StatusConfirmed denotes a hold permanently committed to a paid order.
	StatusConfirmed ReservationStatus = "CONFIRMED"
	// StatusReleased denotes a hold explicitly returned to available_stock.
	StatusReleased ReservationStatus = "RELEASED"
	// StatusExpired denotes a hold reclaimed by a seed reset or TTL reaper.
	StatusExpired ReservationStatus = "EXPIRED"
)

// Store represents a physical Blinkut micro-fulfillment dark store.
type Store struct {
	StoreID string
	Name    string
	City    string
	Lat     float64
	Lng     float64
}

// InventoryItem represents the stock ledger for a single (StoreID, ProductID) pair.
// Business invariant: TotalStock >= 0, AvailableStock >= 0, ReservedStock >= 0,
// and AvailableStock + ReservedStock <= TotalStock (the difference equals confirmed units).
type InventoryItem struct {
	StoreID        string
	ProductID      string
	Name           string
	PriceCents     int
	IsFlashSale    bool
	TotalStock     int
	AvailableStock int
	ReservedStock  int
	Version        int64
	UpdatedAt      time.Time
}

// CheckInvariant verifies that stock counters are non-negative and do not exceed TotalStock.
// Returns an error describing the violated invariant if any bound fails.
func (i InventoryItem) CheckInvariant() error {
	if i.TotalStock < 0 || i.AvailableStock < 0 || i.ReservedStock < 0 {
		return fmt.Errorf("inventory: negative stock counter (total=%d, avail=%d, reserved=%d)",
			i.TotalStock, i.AvailableStock, i.ReservedStock)
	}
	if i.AvailableStock+i.ReservedStock > i.TotalStock {
		return fmt.Errorf("inventory: stock conservation violated (avail=%d + reserved=%d > total=%d)",
			i.AvailableStock, i.ReservedStock, i.TotalStock)
	}
	return nil
}

// Reservation represents an individual user's stock hold on a dark store product.
type Reservation struct {
	ID        string
	StoreID   string
	ProductID string
	UserID    string
	Qty       int
	Status    ReservationStatus
	ExpiresAt time.Time
	CreatedAt time.Time
	UpdatedAt time.Time
}

// CanConfirm evaluates whether a Reservation can transition to StatusConfirmed at time now.
// Returns (true, nil) when already CONFIRMED (idempotent no-op), (false, nil) when HELD and
// not yet expired, ErrReservationReleased when RELEASED, or ErrReservationExpired when EXPIRED
// or past ExpiresAt.
func (r Reservation) CanConfirm(now time.Time) (noop bool, err error) {
	switch r.Status {
	case StatusConfirmed:
		return true, nil
	case StatusReleased:
		return false, ErrReservationReleased
	case StatusExpired:
		return false, ErrReservationExpired
	case StatusHeld:
		if !r.ExpiresAt.After(now) {
			return false, ErrReservationExpired
		}
		return false, nil
	default:
		return false, fmt.Errorf("%w: unknown status %q", ErrInvalidInput, r.Status)
	}
}

// CanRelease evaluates whether a Reservation can transition to StatusReleased.
// Returns (true, nil) when already RELEASED or EXPIRED (idempotent no-op), (false, nil)
// when HELD, or ErrAlreadyConfirmed when CONFIRMED.
func (r Reservation) CanRelease() (noop bool, err error) {
	switch r.Status {
	case StatusReleased, StatusExpired:
		return true, nil
	case StatusConfirmed:
		return false, ErrAlreadyConfirmed
	case StatusHeld:
		return false, nil
	default:
		return false, fmt.Errorf("%w: unknown status %q", ErrInvalidInput, r.Status)
	}
}

// CanExpire evaluates whether a Reservation can be reclaimed by the TTL reaper at time now.
// Returns (false, nil) when HELD and past or at ExpiresAt, or (true, nil) when already
// finalized (CONFIRMED, RELEASED, EXPIRED) or not yet expired.
func (r Reservation) CanExpire(now time.Time) (noop bool, err error) {
	switch r.Status {
	case StatusConfirmed, StatusReleased, StatusExpired:
		return true, nil
	case StatusHeld:
		if r.ExpiresAt.After(now) {
			return true, nil
		}
		return false, nil
	default:
		return false, fmt.Errorf("%w: unknown status %q", ErrInvalidInput, r.Status)
	}
}

// ValidateSeedInput validates arguments for seeding or resetting a (storeID, productID) pair.
// Returns ErrInvalidInput if storeID or productID is blank, or if stock is negative.
func ValidateSeedInput(storeID, productID string, stock int) error {
	if strings.TrimSpace(storeID) == "" {
		return fmt.Errorf("%w: store_id is required", ErrInvalidInput)
	}
	if strings.TrimSpace(productID) == "" {
		return fmt.Errorf("%w: product_id is required", ErrInvalidInput)
	}
	if stock < 0 {
		return fmt.Errorf("%w: stock must be >= 0", ErrInvalidInput)
	}
	return nil
}

// ValidateReserveInput validates arguments for reserving inventory at a dark store.
// Returns ErrInvalidInput if any identifier is blank, qty <= 0, or ttl <= 0.
func ValidateReserveInput(storeID, productID, userID string, qty int, ttl time.Duration) error {
	if strings.TrimSpace(storeID) == "" {
		return fmt.Errorf("%w: store_id is required", ErrInvalidInput)
	}
	if strings.TrimSpace(productID) == "" {
		return fmt.Errorf("%w: product_id is required", ErrInvalidInput)
	}
	if strings.TrimSpace(userID) == "" {
		return fmt.Errorf("%w: user_id is required", ErrInvalidInput)
	}
	if qty <= 0 {
		return fmt.Errorf("%w: qty must be > 0", ErrInvalidInput)
	}
	if ttl <= 0 {
		return fmt.Errorf("%w: ttl must be > 0", ErrInvalidInput)
	}
	return nil
}

// ValidateReservationID validates that reservationID is non-blank.
// Returns ErrInvalidInput when empty or whitespace.
func ValidateReservationID(reservationID string) error {
	if strings.TrimSpace(reservationID) == "" {
		return fmt.Errorf("%w: reservation_id is required", ErrInvalidInput)
	}
	return nil
}

// StoreCandidate represents a dark store with coordinates and sufficient stock for
// nearest-store fallback evaluation.
type StoreCandidate struct {
	StoreID        string
	Lat            float64
	Lng            float64
	AvailableStock int
}

// SmartReserveResult wraps a successful reservation with nearest-store fulfillment metadata.
type SmartReserveResult struct {
	Reservation      Reservation
	FulfilledStoreID string
	FallbackUsed     bool
	DistanceKm       float64
}

// HaversineKm computes the great-circle distance in kilometers between two WGS84
// coordinates (lat1, lng1) and (lat2, lng2).
func HaversineKm(lat1, lng1, lat2, lng2 float64) float64 {
	const earthRadiusKm = 6371.0
	toRad := func(deg float64) float64 { return deg * math.Pi / 180.0 }
	dLat := toRad(lat2 - lat1)
	dLng := toRad(lng2 - lng1)
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(toRad(lat1))*math.Cos(toRad(lat2))*math.Sin(dLng/2)*math.Sin(dLng/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
	return earthRadiusKm * c
}
