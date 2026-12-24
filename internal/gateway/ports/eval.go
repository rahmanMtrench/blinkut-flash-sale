// Package ports defines outbound interface contracts required by the Blinkut API Gateway
// application layer for inventory seeding, catalog verification, and JWT issuance.
package ports

import (
	"context"
	"time"
)

// InventorySeeder abstracts resetting stock and clearing stale reservations for a
// (store_id, product_id) pair in the Inventory service.
type InventorySeeder interface {
	SeedStock(ctx context.Context, storeID, productID string, stock int) error
}

// CatalogReader abstracts reading the current product stock projected in the Catalog
// CQRS read model for a specific dark store.
type CatalogReader interface {
	GetProductStock(ctx context.Context, storeID, productID string) (stock int, found bool, err error)
}

// TokenSigner abstracts stateless JWT issuance for authenticated evaluation users.
type TokenSigner interface {
	Sign(userID string, ttl time.Duration) (string, error)
}

// InventoryStats holds authoritative stock and reservation counters from Inventory.
type InventoryStats struct {
	AvailableStock int `json:"available_stock"`
	ReservedStock  int `json:"reserved_stock"`
	TotalStock     int `json:"total_stock"`
}

// CheckoutStats holds authoritative order counts from Checkout.
type CheckoutStats struct {
	ConfirmedOrders      int `json:"confirmed_orders"`
	FailedOrders         int `json:"failed_orders"`
	CancelledOrders      int `json:"cancelled_orders"`
	PaymentPendingOrders int `json:"payment_pending_orders"`
}

// InventoryStatsReader queries Inventory /internal/stats.
type InventoryStatsReader interface {
	GetStockStats(ctx context.Context, storeID, productID string) (InventoryStats, error)
}

// CheckoutStatsReader queries Checkout /internal/stats.
type CheckoutStatsReader interface {
	GetOrderStats(ctx context.Context, storeID, productID string) (CheckoutStats, error)
}
