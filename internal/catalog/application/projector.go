// Package application implements the Blinkut Catalog CQRS projection consumer
// and singleflight-protected read use-cases.
package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
)

const (
	defaultCacheTTL  = 30 * time.Second
	defaultDBTimeout = 2 * time.Second
)

// ProjectorConfig configures Catalog event projection, Redis cache invalidation TTL,
// Prometheus metrics registration, and structured logging.
type ProjectorConfig struct {
	CacheTTL   time.Duration
	DBTimeout  time.Duration
	Registerer prometheus.Registerer
	Velocity   VelocityRecorder
	Logger     *slog.Logger
}

// Projector consumes inventory.events records, applies idempotent version-guarded
// projections inside a single database transaction, invalidates/updates Redis keys
// after commit, and records catalog_sync_lag_seconds. Safe for concurrent use.
type Projector struct {
	repo    ports.CatalogRepository
	cache   ports.CatalogCache
	cfg     ProjectorConfig
	syncLag prometheus.Histogram
}

// NewProjector constructs a Projector backed by repo and optional cache.
// Returns an error if repo is nil or Prometheus metric registration fails.
func NewProjector(repo ports.CatalogRepository, cache ports.CatalogCache, cfg ProjectorConfig) (*Projector, error) {
	if repo == nil {
		return nil, errors.New("catalog: repository must not be nil")
	}
	if cfg.CacheTTL <= 0 {
		cfg.CacheTTL = defaultCacheTTL
	}
	if cfg.DBTimeout <= 0 {
		cfg.DBTimeout = defaultDBTimeout
	}
	if cfg.Registerer == nil {
		cfg.Registerer = prometheus.DefaultRegisterer
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	syncLag := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "catalog_sync_lag_seconds",
		Help:    "End-to-end lag in seconds from inventory event occurrence to Catalog projection commit.",
		Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	})
	if err := cfg.Registerer.Register(syncLag); err != nil {
		var already prometheus.AlreadyRegisteredError
		if !errors.As(err, &already) {
			return nil, fmt.Errorf("catalog: register sync lag metric: %w", err)
		}
		if existing, ok := already.ExistingCollector.(prometheus.Histogram); ok {
			syncLag = existing
		}
	}

	return &Projector{
		repo:    repo,
		cache:   cache,
		cfg:     cfg,
		syncLag: syncLag,
	}, nil
}

// HandleRecord parses an inventory.events Kafka record, propagates X-Correlation-ID
// into context for slog, and applies the projection inside a single DB transaction.
// Returns an error if parsing or DB commit fails so the caller does NOT commit the Kafka offset.
func (p *Projector) HandleRecord(ctx context.Context, rec ports.IncomingRecord) error {
	for _, h := range rec.Headers {
		if strings.EqualFold(h.Key, correlation.HeaderXCorrelationID) {
			if val := strings.TrimSpace(string(h.Value)); val != "" {
				ctx = correlation.WithContext(ctx, val)
				break
			}
		}
	}

	delta, err := domain.ParseInventoryEvent(rec.Value)
	if err != nil {
		if delta.CorrelationID != "" {
			ctx = correlation.WithContext(ctx, delta.CorrelationID)
		}
		p.cfg.Logger.WarnContext(ctx, "catalog projector skipped malformed event",
			slog.String("topic", rec.Topic),
			slog.Int("partition", int(rec.Partition)),
			slog.Int64("offset", rec.Offset),
			slog.String("error", err.Error()),
		)
		return nil
	}
	if _, hasCorr := correlation.FromContext(ctx); !hasCorr && delta.CorrelationID != "" {
		ctx = correlation.WithContext(ctx, delta.CorrelationID)
	}

	dbCtx, cancel := context.WithTimeout(ctx, p.cfg.DBTimeout)
	defer cancel()

	res, err := p.repo.ApplyInventoryEvent(dbCtx, delta)
	if err != nil {
		p.cfg.Logger.ErrorContext(ctx, "catalog projector db transaction failed",
			slog.String("event_id", delta.EventID),
			slog.String("event_type", delta.EventType),
			slog.String("store_id", delta.StoreID),
			slog.String("product_id", delta.ProductID),
			slog.String("error", err.Error()),
		)
		return err
	}

	if res.Duplicate {
		p.cfg.Logger.DebugContext(ctx, "catalog projector skipped duplicate event",
			slog.String("event_id", delta.EventID),
			slog.String("store_id", delta.StoreID),
			slog.String("product_id", delta.ProductID),
		)
		return nil
	}

	if res.Stale {
		p.cfg.Logger.InfoContext(ctx, "catalog projector skipped stale out-of-order event",
			slog.String("event_id", delta.EventID),
			slog.String("store_id", delta.StoreID),
			slog.String("product_id", delta.ProductID),
			slog.Int64("event_version", delta.Version),
		)
		return nil
	}

	if !delta.OccurredAt.IsZero() {
		lag := time.Since(delta.OccurredAt).Seconds()
		if lag < 0 {
			lag = 0
		}
		p.syncLag.Observe(lag)
	}

	if p.cache != nil {
		cacheCtx, cancelCache := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
		if err := p.cache.InvalidateStoreAndUpsertProduct(cacheCtx, delta.StoreID, res.Product, p.cfg.CacheTTL); err != nil {
			p.cfg.Logger.WarnContext(ctx, "catalog projector failed to invalidate redis cache",
				slog.String("store_id", delta.StoreID),
				slog.String("product_id", delta.ProductID),
				slog.String("error", err.Error()),
			)
		}
		cancelCache()
	}

	if p.cfg.Velocity != nil && res.Product != nil {
		isSale := delta.EventType == domain.EventTypeInventoryReserved || delta.EventType == domain.EventTypeInventoryConfirmed
		qty := delta.Quantity
		if qty <= 0 && delta.Delta < 0 {
			qty = -delta.Delta
		}
		p.cfg.Velocity.Record(VelocityEvent{
			StoreID:        delta.StoreID,
			ProductID:      delta.ProductID,
			Quantity:       qty,
			AvailableStock: res.Product.AvailableStock,
			StockOnly:      !isSale,
			OccurredAt:     delta.OccurredAt,
		})
	}

	p.cfg.Logger.InfoContext(ctx, "catalog projection updated",
		slog.String("event_id", delta.EventID),
		slog.String("event_type", delta.EventType),
		slog.String("store_id", delta.StoreID),
		slog.String("product_id", delta.ProductID),
		slog.Int64("version", delta.Version),
	)
	return nil
}

// HandleBatch processes a slice of inventory.events records. When the underlying repository
// supports BatchCatalogRepository, all valid events in the batch are committed in a single
// PostgreSQL transaction and invalidated in a single Redis pipeline.
func (p *Projector) HandleBatch(ctx context.Context, recs []ports.IncomingRecord) error {
	if len(recs) == 0 {
		return nil
	}
	if len(recs) == 1 {
		return p.HandleRecord(ctx, recs[0])
	}

	batchRepo, ok := p.repo.(ports.BatchCatalogRepository)
	if !ok {
		for _, rec := range recs {
			if err := p.HandleRecord(ctx, rec); err != nil {
				return err
			}
		}
		return nil
	}

	deltas := make([]domain.InventoryEventDelta, 0, len(recs))
	for _, rec := range recs {
		delta, err := domain.ParseInventoryEvent(rec.Value)
		if err != nil {
			p.cfg.Logger.WarnContext(ctx, "catalog projector skipped malformed event in batch",
				slog.String("topic", rec.Topic),
				slog.Int("partition", int(rec.Partition)),
				slog.Int64("offset", rec.Offset),
				slog.String("error", err.Error()),
			)
			continue
		}
		deltas = append(deltas, delta)
	}
	if len(deltas) == 0 {
		return nil
	}

	dbTimeout := p.cfg.DBTimeout
	if minBatch := 10 * time.Second; dbTimeout < minBatch {
		dbTimeout = minBatch
	}
	dbCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	results, err := batchRepo.ApplyInventoryEventsBatch(dbCtx, deltas)
	cancel()
	if err != nil {
		p.cfg.Logger.ErrorContext(ctx, "catalog projector batch db transaction failed",
			slog.Int("batch_size", len(deltas)),
			slog.String("error", err.Error()),
		)
		return err
	}

	var applied, dupes, stale int
	products := make([]*domain.ProductView, 0, len(results))
	for i, res := range results {
		delta := deltas[i]
		if res.Duplicate {
			dupes++
			continue
		}
		if res.Stale {
			stale++
			continue
		}
		applied++
		if !delta.OccurredAt.IsZero() {
			lag := time.Since(delta.OccurredAt).Seconds()
			if lag < 0 {
				lag = 0
			}
			p.syncLag.Observe(lag)
		}
		if res.Product != nil {
			products = append(products, res.Product)
			if p.cfg.Velocity != nil {
				isSale := delta.EventType == domain.EventTypeInventoryReserved || delta.EventType == domain.EventTypeInventoryConfirmed
				qty := delta.Quantity
				if qty <= 0 && delta.Delta < 0 {
					qty = -delta.Delta
				}
				p.cfg.Velocity.Record(VelocityEvent{
					StoreID:        delta.StoreID,
					ProductID:      delta.ProductID,
					Quantity:       qty,
					AvailableStock: res.Product.AvailableStock,
					StockOnly:      !isSale,
					OccurredAt:     delta.OccurredAt,
				})
			}
		}
	}

	if p.cache != nil && len(products) > 0 {
		cacheCtx, cancelCache := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		if batchCache, ok := p.cache.(ports.BatchCatalogCache); ok {
			if err := batchCache.InvalidateAndUpsertBatch(cacheCtx, products, p.cfg.CacheTTL); err != nil {
				p.cfg.Logger.WarnContext(ctx, "catalog projector batch redis invalidation failed", slog.String("error", err.Error()))
			}
		} else {
			for _, prod := range products {
				_ = p.cache.InvalidateStoreAndUpsertProduct(cacheCtx, prod.StoreID, prod, p.cfg.CacheTTL)
			}
		}
		cancelCache()
	}

	p.cfg.Logger.InfoContext(ctx, "catalog projection batch updated",
		slog.Int("events", len(deltas)),
		slog.Int("applied", applied),
		slog.Int("duplicates", dupes),
		slog.Int("stale", stale),
	)
	return nil
}
