package application_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
	"go.uber.org/goleak"
)

type countingCatalogRepo struct {
	calls atomic.Int64
	delay time.Duration
	items []domain.ProductView
	err   error
}

func (c *countingCatalogRepo) ApplyInventoryEvent(_ context.Context, _ domain.InventoryEventDelta) (domain.ApplyResult, error) {
	return domain.ApplyResult{}, nil
}

func (c *countingCatalogRepo) ListStoreProducts(ctx context.Context, _ string) ([]domain.ProductView, error) {
	c.calls.Add(1)
	if c.delay > 0 {
		select {
		case <-time.After(c.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if c.err != nil {
		return nil, c.err
	}
	out := make([]domain.ProductView, len(c.items))
	copy(out, c.items)
	return out, nil
}

func TestReader_SingleflightCollapses100ConcurrentColdCacheReads(t *testing.T) {
	defer goleak.VerifyNone(t)

	repo := &countingCatalogRepo{
		delay: 40 * time.Millisecond,
		items: []domain.ProductView{
			{StoreID: "store-1", ProductID: "prod-1", Name: "BlinkPods", PriceCents: 299900, AvailableStock: 25, IsFlashSale: true},
		},
	}
	cache := newMemCatalogCache()
	reader, err := application.NewReader(repo, cache, application.ReaderConfig{
		CacheTTL:  30 * time.Second,
		DBTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}

	const concurrency = 100
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, concurrency)

	for i := range concurrency {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			ctx := context.Background()
			var cancel context.CancelFunc
			// Cancel the very first caller quickly to prove singleflight protects peer callers.
			if idx == 0 {
				ctx, cancel = context.WithTimeout(ctx, 5*time.Millisecond)
				defer cancel()
			}
			prods, err := reader.ListByStore(ctx, "store-1")
			if idx == 0 {
				return
			}
			if err != nil {
				errs <- err
				return
			}
			if len(prods) != 1 || prods[0].AvailableStock != 25 {
				errs <- context.DeadlineExceeded
			}
		}(i)
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent ListByStore error: %v", err)
	}
	if got := repo.calls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 repository DB call across %d concurrent requests, got %d", concurrency, got)
	}

	// Subsequent read must hit Redis cache and NOT call repository again.
	prods, err := reader.ListByStore(context.Background(), "store-1")
	if err != nil || len(prods) != 1 {
		t.Fatalf("warm cache ListByStore = (%v, %v)", prods, err)
	}
	if got := repo.calls.Load(); got != 1 {
		t.Fatalf("expected cache hit with still 1 DB call, got %d", got)
	}
}
