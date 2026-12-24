// Package ports defines outbound interface contracts required by the Blinkut Inventory
// application layer for atomic stock persistence, outbox recording, ID generation, and time.
package ports

import (
	"context"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
)

// OutboxMessage represents a domain event row to be inserted into outbox_events inside
// the same ACID database transaction as the inventory state mutation.
type OutboxMessage struct {
	ID           string
	Topic        string
	PartitionKey string
	EventType    string
	Payload      []byte
	Headers      []byte
}

// StockSnapshot captures post-mutation inventory_items columns inside a transaction
// so outbox events embed authoritative version, stock, and product metadata.
type StockSnapshot struct {
	Name           string
	PriceCents     int
	IsFlashSale    bool
	AvailableStock int
	Version        int64
}

// SeedParams carries validated inputs and the outbox builder/record
// for an atomic store/product stock reset.
type SeedParams struct {
	StoreID     string
	StoreName   string
	StoreCity   string
	ProductID   string
	Stock       int
	Outbox      OutboxMessage
	BuildOutbox func(StockSnapshot) (OutboxMessage, error)
}

// SeedResult reports the resulting stock ledger state after an atomic Seed transaction.
type SeedResult struct {
	StoreID        string
	ProductID      string
	TotalStock     int
	AvailableStock int
	Version        int64
}

// ReserveParams carries validated inputs, reservation metadata, and the outbox builder/record
// for an atomic reservation hold.
type ReserveParams struct {
	ReservationID string
	StoreID       string
	ProductID     string
	UserID        string
	Qty           int
	ExpiresAt     time.Time
	Now           time.Time
	Outbox        OutboxMessage
	BuildOutbox   func(StockSnapshot) (OutboxMessage, error)
}

// OutboxFactory constructs an OutboxMessage once a transactional row lock has revealed
// the exact StoreID, ProductID, and Qty of the locked reservation.
type OutboxFactory func(res domain.Reservation) (OutboxMessage, error)

// OutboxWithStockFactory constructs an OutboxMessage using both the locked reservation
// and the post-mutation StockSnapshot (authoritative available_stock and version).
type OutboxWithStockFactory func(res domain.Reservation, stock StockSnapshot) (OutboxMessage, error)

// ConfirmParams carries inputs required to transition a HELD reservation to CONFIRMED
// inside a FOR UPDATE transaction.
type ConfirmParams struct {
	ReservationID       string
	OrderID             string
	Now                 time.Time
	BuildOutbox         OutboxFactory
	BuildOutboxWithStock OutboxWithStockFactory
}

// ReleaseParams carries inputs required to transition a HELD reservation to RELEASED
// inside a FOR UPDATE transaction.
type ReleaseParams struct {
	ReservationID       string
	Reason              string
	Now                 time.Time
	BuildOutbox         OutboxFactory
	BuildOutboxWithStock OutboxWithStockFactory
}

// ExpireParams carries inputs required to transition an expired HELD reservation to
// EXPIRED inside a FOR UPDATE transaction.
type ExpireParams struct {
	ReservationID       string
	Now                 time.Time
	BuildOutbox         OutboxFactory
	BuildOutboxWithStock OutboxWithStockFactory
}

// InventoryRepository abstracts ACID transactional persistence for dark store inventory
// and outbox event emission. Implementations must enforce zero-oversell and row-level
// locking invariants.
type InventoryRepository interface {
	// Seed upserts the store and inventory item, resets total_stock/available_stock to Stock
	// and reserved_stock to 0, bumps version, expires prior HELD reservations for that pair,
	// and inserts InventorySeeded into outbox_events in one ACID transaction.
	Seed(ctx context.Context, params SeedParams) (SeedResult, error)

	// Reserve atomically decrements available_stock, increments reserved_stock, creates a HELD
	// reservation, and inserts InventoryReserved into outbox_events in one ACID transaction.
	// Returns domain.ErrOutOfStock if available_stock < Qty or the item does not exist.
	Reserve(ctx context.Context, params ReserveParams) (domain.Reservation, error)

	// Confirm locks the reservation FOR UPDATE, validates state via CanConfirm, marks CONFIRMED,
	// decrements reserved_stock, bumps version, and inserts InventoryConfirmed into outbox_events.
	// Repeated calls on an already CONFIRMED reservation succeed idempotently as a no-op.
	Confirm(ctx context.Context, params ConfirmParams) (domain.Reservation, error)

	// Release locks the reservation FOR UPDATE, validates state via CanRelease, marks RELEASED,
	// restores available_stock, decrements reserved_stock, bumps version, and inserts
	// InventoryReleased into outbox_events. Repeated calls on RELEASED/EXPIRED are no-ops.
	Release(ctx context.Context, params ReleaseParams) (domain.Reservation, error)

	// GetReservation fetches a single reservation by ID, returning domain.ErrReservationNotFound
	// when no matching row exists.
	GetReservation(ctx context.Context, reservationID string) (domain.Reservation, error)
}

// ReaperRepository abstracts batch discovery and atomic expiration of timed-out HELD
// reservations for the concurrent TTL Reaper worker pool.
type ReaperRepository interface {
	// ListExpiredReservationIDs returns up to limit reservation IDs whose status is HELD
	// and expires_at <= now, skipping rows locked by concurrent transactions.
	ListExpiredReservationIDs(ctx context.Context, now time.Time, limit int) ([]string, error)

	// ExpireReservation locks the reservation FOR UPDATE, validates CanExpire(params.Now),
	// transitions HELD -> EXPIRED, restores available_stock, decrements reserved_stock,
	// bumps version, and writes InventoryExpired to outbox_events in one transaction.
	// Returns (true, nil) if this call transitioned the row, or (false, nil) if already finalized.
	ExpireReservation(ctx context.Context, params ExpireParams) (expired bool, err error)
}

// IDGenerator abstracts UUID generation for reservations and outbox events.
type IDGenerator interface {
	NewID() string
}

// Clock abstracts current UTC time retrieval for deterministic testing of TTLs.
type Clock interface {
	Now() time.Time
}

// StockStats summarizes authoritative stock ledger and reservation counts for a
// (store_id, product_id) pair, used by internal evaluation stats hooks.
type StockStats struct {
	StoreID               string `json:"store_id"`
	ProductID             string `json:"product_id"`
	TotalStock            int    `json:"total_stock"`
	AvailableStock        int    `json:"available_stock"`
	ReservedStock         int    `json:"reserved_stock"`
	Version               int64  `json:"version"`
	HeldReservations      int    `json:"held_reservations"`
	ConfirmedReservations int    `json:"confirmed_reservations"`
	ReleasedReservations  int    `json:"released_reservations"`
	ExpiredReservations   int    `json:"expired_reservations"`
}

// StockStatsReader is an optional read-only port for querying authoritative stock
// and reservation counts for a (store_id, product_id) pair.
type StockStatsReader interface {
	GetStockStats(ctx context.Context, storeID, productID string) (StockStats, error)
}

// StoreLookupRepository is an optional port for resolving dark store coordinates and
// discovering candidate stores with sufficient available stock for nearest-store fallback.
type StoreLookupRepository interface {
	GetStoreCoordinates(ctx context.Context, storeID string) (lat, lng float64, found bool, err error)
	ListCandidateStoresWithStock(ctx context.Context, productID string, minQty int) ([]domain.StoreCandidate, error)
}
