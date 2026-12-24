// Package postgres implements ports.CatalogRepository backed by PostgreSQL and pgxpool.Pool
// using single-transaction event deduplication (processed_events) and last_event_version
// monotonic projection guards (product_catalog_view).
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
)

const (
	queryInsertProcessedEvent = `
		INSERT INTO processed_events (event_id)
		VALUES ($1::uuid)
		ON CONFLICT (event_id) DO NOTHING`

	queryUpsertAuthoritativeView = `
		INSERT INTO product_catalog_view (
			store_id, product_id, name, price_cents, available_stock, is_flash_sale, last_event_version, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
		ON CONFLICT (store_id, product_id) DO UPDATE
		SET name               = CASE WHEN $8 <> '' THEN EXCLUDED.name ELSE product_catalog_view.name END,
		    price_cents        = CASE WHEN $9 THEN EXCLUDED.price_cents ELSE product_catalog_view.price_cents END,
		    available_stock    = EXCLUDED.available_stock,
		    is_flash_sale      = CASE WHEN $10 THEN EXCLUDED.is_flash_sale ELSE product_catalog_view.is_flash_sale END,
		    last_event_version = EXCLUDED.last_event_version,
		    updated_at         = NOW()
		WHERE product_catalog_view.last_event_version < EXCLUDED.last_event_version
		RETURNING store_id, product_id, name, price_cents, available_stock, is_flash_sale, last_event_version, updated_at`

	queryUpsertLegacyDeltaView = `
		INSERT INTO product_catalog_view (
			store_id, product_id, name, price_cents, available_stock, is_flash_sale, last_event_version, updated_at
		)
		VALUES ($1, $2, $3, $4, GREATEST(0, $5), $6, 0, NOW())
		ON CONFLICT (store_id, product_id) DO UPDATE
		SET available_stock = GREATEST(0, product_catalog_view.available_stock + $7),
		    updated_at      = NOW()
		RETURNING store_id, product_id, name, price_cents, available_stock, is_flash_sale, last_event_version, updated_at`

	queryListStoreProducts = `
		SELECT store_id, product_id, name, price_cents, available_stock, is_flash_sale, last_event_version, updated_at
		FROM product_catalog_view
		WHERE store_id = $1
		ORDER BY product_id ASC`
)

// Repository implements ports.CatalogRepository over a PostgreSQL connection pool.
// All methods are safe for concurrent use across goroutines.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository constructs a PostgreSQL Catalog Repository bound to pool.
// Returns an error if pool is nil.
func NewRepository(pool *pgxpool.Pool) (*Repository, error) {
	if pool == nil {
		return nil, errors.New("postgres: pgxpool must not be nil")
	}
	return &Repository{pool: pool}, nil
}

// ApplyInventoryEvent atomically records event_id in processed_events (skipping duplicates)
// and updates product_catalog_view when last_event_version < evt.Version inside a single
// PostgreSQL transaction.
func (r *Repository) ApplyInventoryEvent(ctx context.Context, evt domain.InventoryEventDelta) (domain.ApplyResult, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.ApplyResult{}, fmt.Errorf("postgres: catalog apply begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	tag, err := tx.Exec(ctx, queryInsertProcessedEvent, evt.EventID)
	if err != nil {
		return domain.ApplyResult{}, fmt.Errorf("postgres: insert processed_event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		if err := tx.Commit(ctx); err != nil {
			return domain.ApplyResult{}, fmt.Errorf("postgres: commit duplicate event: %w", err)
		}
		return domain.ApplyResult{Duplicate: true}, nil
	}

	name := evt.Name
	if name == "" {
		name = "Flash Product"
	}
	price := evt.PriceCents
	if price <= 0 {
		price = 99900
	}
	flash := true
	if evt.HasIsFlashSale {
		flash = evt.IsFlashSale
	}

	var out domain.ProductView
	if evt.Version > 0 && evt.AuthoritativeStock != nil {
		err = tx.QueryRow(ctx, queryUpsertAuthoritativeView,
			evt.StoreID,
			evt.ProductID,
			name,
			price,
			*evt.AuthoritativeStock,
			flash,
			evt.Version,
			evt.Name,
			evt.HasPrice,
			evt.HasIsFlashSale,
		).Scan(
			&out.StoreID,
			&out.ProductID,
			&out.Name,
			&out.PriceCents,
			&out.AvailableStock,
			&out.IsFlashSale,
			&out.LastEventVersion,
			&out.UpdatedAt,
		)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				if cErr := tx.Commit(ctx); cErr != nil {
					return domain.ApplyResult{}, fmt.Errorf("postgres: commit stale event: %w", cErr)
				}
				return domain.ApplyResult{Stale: true}, nil
			}
			return domain.ApplyResult{}, fmt.Errorf("postgres: upsert authoritative catalog view: %w", err)
		}
	} else {
		initStock := evt.Delta
		if evt.AuthoritativeStock != nil {
			initStock = *evt.AuthoritativeStock
			err = tx.QueryRow(ctx, queryUpsertAuthoritativeView,
				evt.StoreID,
				evt.ProductID,
				name,
				price,
				initStock,
				flash,
				max(evt.Version, 1),
				evt.Name,
				evt.HasPrice,
				evt.HasIsFlashSale,
			).Scan(
				&out.StoreID,
				&out.ProductID,
				&out.Name,
				&out.PriceCents,
				&out.AvailableStock,
				&out.IsFlashSale,
				&out.LastEventVersion,
				&out.UpdatedAt,
			)
		} else {
			err = tx.QueryRow(ctx, queryUpsertLegacyDeltaView,
				evt.StoreID,
				evt.ProductID,
				name,
				price,
				initStock,
				flash,
				evt.Delta,
			).Scan(
				&out.StoreID,
				&out.ProductID,
				&out.Name,
				&out.PriceCents,
				&out.AvailableStock,
				&out.IsFlashSale,
				&out.LastEventVersion,
				&out.UpdatedAt,
			)
		}
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				if cErr := tx.Commit(ctx); cErr != nil {
					return domain.ApplyResult{}, fmt.Errorf("postgres: commit stale legacy event: %w", cErr)
				}
				return domain.ApplyResult{Stale: true}, nil
			}
			return domain.ApplyResult{}, fmt.Errorf("postgres: upsert legacy catalog view: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.ApplyResult{}, fmt.Errorf("postgres: catalog apply commit: %w", err)
	}
	return domain.ApplyResult{Applied: true, Product: &out}, nil
}

// ApplyInventoryEventsBatch atomically applies a batch of inventory events inside a single
// PostgreSQL transaction using pgx.Batch pipelining to minimize network round-trips.
func (r *Repository) ApplyInventoryEventsBatch(ctx context.Context, evts []domain.InventoryEventDelta) ([]domain.ApplyResult, error) {
	results := make([]domain.ApplyResult, len(evts))
	if len(evts) == 0 {
		return results, nil
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("postgres: catalog batch begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	dedupBatch := &pgx.Batch{}
	for _, evt := range evts {
		dedupBatch.Queue(queryInsertProcessedEvent, evt.EventID)
	}
	dedupRes := tx.SendBatch(ctx, dedupBatch)
	var activeIdx []int
	for i := range evts {
		tag, execErr := dedupRes.Exec()
		if execErr != nil {
			_ = dedupRes.Close()
			return nil, fmt.Errorf("postgres: batch insert processed_event[%d]: %w", i, execErr)
		}
		if tag.RowsAffected() == 0 {
			results[i] = domain.ApplyResult{Duplicate: true}
		} else {
			activeIdx = append(activeIdx, i)
		}
	}
	if err := dedupRes.Close(); err != nil {
		return nil, fmt.Errorf("postgres: close dedup batch: %w", err)
	}

	if len(activeIdx) > 0 {
		upsertBatch := &pgx.Batch{}
		for _, idx := range activeIdx {
			evt := evts[idx]
			name := evt.Name
			if name == "" {
				name = "Flash Product"
			}
			price := evt.PriceCents
			if price <= 0 {
				price = 99900
			}
			flash := true
			if evt.HasIsFlashSale {
				flash = evt.IsFlashSale
			}

			if evt.Version > 0 && evt.AuthoritativeStock != nil {
				upsertBatch.Queue(queryUpsertAuthoritativeView,
					evt.StoreID, evt.ProductID, name, price, *evt.AuthoritativeStock, flash, evt.Version,
					evt.Name, evt.HasPrice, evt.HasIsFlashSale,
				)
			} else if evt.AuthoritativeStock != nil {
				upsertBatch.Queue(queryUpsertAuthoritativeView,
					evt.StoreID, evt.ProductID, name, price, *evt.AuthoritativeStock, flash, max(evt.Version, 1),
					evt.Name, evt.HasPrice, evt.HasIsFlashSale,
				)
			} else {
				upsertBatch.Queue(queryUpsertLegacyDeltaView,
					evt.StoreID, evt.ProductID, name, price, evt.Delta, flash, evt.Delta,
				)
			}
		}

		upsertRes := tx.SendBatch(ctx, upsertBatch)
		for _, idx := range activeIdx {
			var out domain.ProductView
			qErr := upsertRes.QueryRow().Scan(
				&out.StoreID,
				&out.ProductID,
				&out.Name,
				&out.PriceCents,
				&out.AvailableStock,
				&out.IsFlashSale,
				&out.LastEventVersion,
				&out.UpdatedAt,
			)
			if qErr != nil {
				if errors.Is(qErr, pgx.ErrNoRows) {
					results[idx] = domain.ApplyResult{Stale: true}
					continue
				}
				_ = upsertRes.Close()
				return nil, fmt.Errorf("postgres: batch upsert catalog view[%d]: %w", idx, qErr)
			}
			results[idx] = domain.ApplyResult{Applied: true, Product: &out}
		}
		if err := upsertRes.Close(); err != nil {
			return nil, fmt.Errorf("postgres: close upsert batch: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("postgres: catalog batch commit: %w", err)
	}
	return results, nil
}

// ListStoreProducts queries all projected products for storeID ordered by product_id.
func (r *Repository) ListStoreProducts(ctx context.Context, storeID string) ([]domain.ProductView, error) {
	rows, err := r.pool.Query(ctx, queryListStoreProducts, storeID)
	if err != nil {
		return nil, fmt.Errorf("postgres: list store products: %w", err)
	}
	defer rows.Close()

	var products []domain.ProductView
	for rows.Next() {
		var p domain.ProductView
		if err := rows.Scan(
			&p.StoreID,
			&p.ProductID,
			&p.Name,
			&p.PriceCents,
			&p.AvailableStock,
			&p.IsFlashSale,
			&p.LastEventVersion,
			&p.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("postgres: scan product_catalog_view: %w", err)
		}
		products = append(products, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate product_catalog_view: %w", err)
	}
	return products, nil
}
