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
