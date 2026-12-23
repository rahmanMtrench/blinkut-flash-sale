package application

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/ports"
	"golang.org/x/sync/singleflight"
)

// ReaderConfig configures the Catalog read API cache TTL, DB timeout, and logger.
type ReaderConfig struct {
	CacheTTL  time.Duration
	DBTimeout time.Duration
	Logger    *slog.Logger
}

// Reader serves low-latency store product listings from Redis (30s TTL) with
// singleflight-coalesced PostgreSQL fallback on cold-cache misses.
// Safe for concurrent use across HTTP handler goroutines.
type Reader struct {
	repo  ports.CatalogRepository
	cache ports.CatalogCache
	cfg   ReaderConfig
	sf    singleflight.Group
}

// NewReader constructs a Reader backed by repo and optional cache.
// Returns an error if repo is nil.
func NewReader(repo ports.CatalogRepository, cache ports.CatalogCache, cfg ReaderConfig) (*Reader, error) {
	if repo == nil {
		return nil, errors.New("catalog: repository must not be nil")
	}
	if cfg.CacheTTL <= 0 {
		cfg.CacheTTL = defaultCacheTTL
	}
	if cfg.DBTimeout <= 0 {
		cfg.DBTimeout = defaultDBTimeout
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Reader{
		repo:  repo,
		cache: cache,
		cfg:   cfg,
	}, nil
}

// ListByStore returns projected products for storeID.
// Checks Redis first; on cache miss (or Redis failure), coalesces concurrent DB queries
// via singleflight.Group so N concurrent cold-cache requests trigger at most 1 DB query.
// Returns domain.ErrStoreNotFound when no projected products exist for storeID.
func (r *Reader) ListByStore(ctx context.Context, storeID string) ([]domain.ProductView, error) {
	validStoreID, err := domain.ValidateStoreID(storeID)
	if err != nil {
		return nil, err
	}

	if r.cache != nil {
		cacheCtx, cancelCache := context.WithTimeout(ctx, 250*time.Millisecond)
		products, hit, cacheErr := r.cache.GetStoreProducts(cacheCtx, validStoreID)
		cancelCache()
		if cacheErr == nil && hit {
			if len(products) == 0 {
				return nil, domain.ErrStoreNotFound
			}
			return products, nil
		}
		if cacheErr != nil {
			r.cfg.Logger.WarnContext(ctx, "catalog redis cache read failed, falling back to db",
				slog.String("store_id", validStoreID),
				slog.String("error", cacheErr.Error()),
			)
		}
	}

	ch := r.sf.DoChan("store:"+validStoreID, func() (any, error) {
		// Detach caller cancellation so one aborted client never fails 4,999 peers sharing singleflight.
		dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.DBTimeout)
		defer cancel()

		products, err := r.repo.ListStoreProducts(dbCtx, validStoreID)
		if err != nil {
			return nil, err
		}
		if len(products) == 0 {
			return nil, domain.ErrStoreNotFound
		}

		if r.cache != nil {
			setCtx, cancelSet := context.WithTimeout(context.WithoutCancel(ctx), 250*time.Millisecond)
			if setErr := r.cache.SetStoreProducts(setCtx, validStoreID, products, r.cfg.CacheTTL); setErr != nil {
				r.cfg.Logger.WarnContext(dbCtx, "catalog redis cache populate failed",
					slog.String("store_id", validStoreID),
					slog.String("error", setErr.Error()),
				)
			}
			cancelSet()
		}
		return products, nil
	})

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		products, _ := res.Val.([]domain.ProductView)
		return products, nil
	}
}
