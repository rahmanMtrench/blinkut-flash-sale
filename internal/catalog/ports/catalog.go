// Package ports defines outbound interface contracts for the Blinkut Catalog CQRS service:
// transactional projection persistence, Redis read caching/invalidation, and Kafka record metadata.
package ports

import (
	"context"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
)

// RecordHeader represents a Kafka/Redpanda record header key-value pair.
type RecordHeader struct {
	Key   string
	Value []byte
}

// IncomingRecord represents a single Kafka message delivered to the Catalog projector.
type IncomingRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []RecordHeader
}

// CatalogRepository abstracts ACID projection updates and read queries against catalog_db.
// Implementations must deduplicate event_id in processed_events and guard against stale
// out-of-order replays using last_event_version inside a single PostgreSQL transaction.
type CatalogRepository interface {
	// ApplyInventoryEvent atomically inserts event_id into processed_events ON CONFLICT DO NOTHING
	// and updates product_catalog_view when last_event_version < evt.Version (or applies legacy delta).
	ApplyInventoryEvent(ctx context.Context, evt domain.InventoryEventDelta) (domain.ApplyResult, error)

	// ListStoreProducts returns all projected products for storeID ordered by product_id.
	// Returns an empty slice (not an error) when storeID has no projected rows.
	ListStoreProducts(ctx context.Context, storeID string) ([]domain.ProductView, error)
}

// BatchCatalogRepository is an optional extension of CatalogRepository that applies
// a batch of inventory events inside a single PostgreSQL transaction.
type BatchCatalogRepository interface {
	ApplyInventoryEventsBatch(ctx context.Context, evts []domain.InventoryEventDelta) ([]domain.ApplyResult, error)
}

// CatalogCache abstracts Redis read caching and active invalidation for Catalog projections.
type CatalogCache interface {
	// GetStoreProducts fetches cached store products from catalog:store:<store_id>.
	// Returns (nil, false, nil) on cache miss.
	GetStoreProducts(ctx context.Context, storeID string) ([]domain.ProductView, bool, error)

	// SetStoreProducts caches store products at catalog:store:<store_id> with ttl.
	SetStoreProducts(ctx context.Context, storeID string, products []domain.ProductView, ttl time.Duration) error

	// InvalidateStoreAndUpsertProduct deletes catalog:store:<store_id> and updates
	// catalog:store:<store_id>:product:<product_id> (when product != nil) with ttl.
	InvalidateStoreAndUpsertProduct(ctx context.Context, storeID string, product *domain.ProductView, ttl time.Duration) error
}

// BatchCatalogCache is an optional extension of CatalogCache that invalidates store keys
// and upserts product cache entries in a single Redis pipeline.
type BatchCatalogCache interface {
	InvalidateAndUpsertBatch(ctx context.Context, products []*domain.ProductView, ttl time.Duration) error
}
