// Package redis implements ports.CatalogCache backed by go-redis/v9, managing
// catalog:store:<store_id> and catalog:store:<store_id>:product:<product_id> keys with 30s TTL.
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
)

// Cache implements ports.CatalogCache using a *goredis.Client.
// Safe for concurrent use across goroutines.
type Cache struct {
	client *goredis.Client
}

// NewCache constructs a Redis CatalogCache bound to client.
// Returns an error if client is nil.
func NewCache(client *goredis.Client) (*Cache, error) {
	if client == nil {
		return nil, errors.New("redis: client must not be nil")
	}
	return &Cache{client: client}, nil
}

// StoreKey returns the canonical Redis key for a dark store's product list.
func StoreKey(storeID string) string {
	return "catalog:store:" + storeID
}

// ProductKey returns the canonical Redis key for a single product projection at a store.
func ProductKey(storeID, productID string) string {
	return fmt.Sprintf("catalog:store:%s:product:%s", storeID, productID)
}

// GetStoreProducts reads and unmarshals catalog:store:<store_id> from Redis.
// Returns (nil, false, nil) on cache miss.
func (c *Cache) GetStoreProducts(ctx context.Context, storeID string) ([]domain.ProductView, bool, error) {
	raw, err := c.client.Get(ctx, StoreKey(storeID)).Bytes()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("redis: get %s: %w", StoreKey(storeID), err)
	}
	var products []domain.ProductView
	if err := json.Unmarshal(raw, &products); err != nil {
		return nil, false, fmt.Errorf("redis: unmarshal %s: %w", StoreKey(storeID), err)
	}
	return products, true, nil
}

// SetStoreProducts marshals and stores products under catalog:store:<store_id> with ttl.
func (c *Cache) SetStoreProducts(ctx context.Context, storeID string, products []domain.ProductView, ttl time.Duration) error {
	raw, err := json.Marshal(products)
	if err != nil {
		return fmt.Errorf("redis: marshal store products: %w", err)
	}
	if err := c.client.Set(ctx, StoreKey(storeID), raw, ttl).Err(); err != nil {
		return fmt.Errorf("redis: set %s: %w", StoreKey(storeID), err)
	}
	return nil
}

// InvalidateStoreAndUpsertProduct deletes catalog:store:<store_id> and updates
// catalog:store:<store_id>:product:<product_id> with ttl in a single Redis pipeline.
func (c *Cache) InvalidateStoreAndUpsertProduct(ctx context.Context, storeID string, product *domain.ProductView, ttl time.Duration) error {
	pipe := c.client.Pipeline()
	pipe.Del(ctx, StoreKey(storeID))
	if product != nil {
		raw, err := json.Marshal(product)
		if err != nil {
			return fmt.Errorf("redis: marshal product cache: %w", err)
		}
		pipe.Set(ctx, ProductKey(storeID, product.ProductID), raw, ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis: invalidate/update pipeline: %w", err)
	}
	return nil
}

// InvalidateAndUpsertBatch deduplicates store keys and updates all product cache entries
// in a single Redis pipeline.
func (c *Cache) InvalidateAndUpsertBatch(ctx context.Context, products []*domain.ProductView, ttl time.Duration) error {
	if len(products) == 0 {
		return nil
	}
	pipe := c.client.Pipeline()
	seenStores := make(map[string]struct{}, len(products))
	for _, p := range products {
		if p == nil {
			continue
		}
		if _, ok := seenStores[p.StoreID]; !ok {
			seenStores[p.StoreID] = struct{}{}
			pipe.Del(ctx, StoreKey(p.StoreID))
		}
		raw, err := json.Marshal(p)
		if err != nil {
			return fmt.Errorf("redis: marshal product cache: %w", err)
		}
		pipe.Set(ctx, ProductKey(p.StoreID, p.ProductID), raw, ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis: batch invalidate/update pipeline: %w", err)
	}
	return nil
}
