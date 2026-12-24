package application_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"go.uber.org/goleak"
)

type memCatalogRepo struct {
	mu        sync.Mutex
	processed map[string]struct{}
	views     map[string]domain.ProductView
	failNext  error
}

func newMemCatalogRepo() *memCatalogRepo {
	return &memCatalogRepo{
		processed: make(map[string]struct{}),
		views:     make(map[string]domain.ProductView),
	}
}

func (m *memCatalogRepo) ApplyInventoryEvent(_ context.Context, evt domain.InventoryEventDelta) (domain.ApplyResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.failNext != nil {
		err := m.failNext
		m.failNext = nil
		return domain.ApplyResult{}, err
	}

	if _, dup := m.processed[evt.EventID]; dup {
		return domain.ApplyResult{Duplicate: true}, nil
	}
	m.processed[evt.EventID] = struct{}{}

	k := evt.StoreID + ":" + evt.ProductID
	cur, exists := m.views[k]
	if exists && evt.Version > 0 && cur.LastEventVersion >= evt.Version {
		return domain.ApplyResult{Stale: true}, nil
	}

	if !exists {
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
		cur = domain.ProductView{
			StoreID:     evt.StoreID,
			ProductID:   evt.ProductID,
			Name:        name,
			PriceCents:  price,
			IsFlashSale: flash,
		}
	}

	if evt.Name != "" {
		cur.Name = evt.Name
	}
	if evt.HasPrice {
		cur.PriceCents = evt.PriceCents
	}
	if evt.HasIsFlashSale {
		cur.IsFlashSale = evt.IsFlashSale
	}
	if evt.AuthoritativeStock != nil {
		cur.AvailableStock = *evt.AuthoritativeStock
	} else {
		cur.AvailableStock += evt.Delta
		if cur.AvailableStock < 0 {
			cur.AvailableStock = 0
		}
	}
	if evt.Version > cur.LastEventVersion {
		cur.LastEventVersion = evt.Version
	}
	cur.UpdatedAt = time.Now().UTC()
	m.views[k] = cur
	cp := cur
	return domain.ApplyResult{Applied: true, Product: &cp}, nil
}

func (m *memCatalogRepo) ListStoreProducts(_ context.Context, storeID string) ([]domain.ProductView, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var out []domain.ProductView
	for _, v := range m.views {
		if v.StoreID == storeID {
			out = append(out, v)
		}
	}
	return out, nil
}

type memCatalogCache struct {
	mu           sync.Mutex
	stores       map[string][]domain.ProductView
	products     map[string]domain.ProductView
	invalidated  []string
	failOnUpdate error
}

func newMemCatalogCache() *memCatalogCache {
	return &memCatalogCache{
		stores:   make(map[string][]domain.ProductView),
		products: make(map[string]domain.ProductView),
	}
}

func (c *memCatalogCache) GetStoreProducts(_ context.Context, storeID string) ([]domain.ProductView, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.stores[storeID]
	if !ok {
		return nil, false, nil
	}
	cp := make([]domain.ProductView, len(v))
	copy(cp, v)
	return cp, true, nil
}

func (c *memCatalogCache) SetStoreProducts(_ context.Context, storeID string, products []domain.ProductView, _ time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cp := make([]domain.ProductView, len(products))
	copy(cp, products)
	c.stores[storeID] = cp
	return nil
}

func (c *memCatalogCache) InvalidateStoreAndUpsertProduct(_ context.Context, storeID string, product *domain.ProductView, _ time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failOnUpdate != nil {
		return c.failOnUpdate
	}
	delete(c.stores, storeID)
	c.invalidated = append(c.invalidated, storeID)
	if product != nil {
		c.products[storeID+":"+product.ProductID] = *product
	}
	return nil
}

func makeRecord(t *testing.T, eventID, eventType, storeID, productID, corrID string, occurredAt time.Time, payload any) ports.IncomingRecord {
	t.Helper()
	env, err := events.NewEnvelope(eventID, eventType, storeID+":"+productID, productID, storeID, corrID, occurredAt, payload)
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var hdrs []ports.RecordHeader
	if corrID != "" {
		hdrs = append(hdrs, ports.RecordHeader{Key: correlation.HeaderXCorrelationID, Value: []byte(corrID)})
	}
	return ports.IncomingRecord{
		Topic:   events.TopicInventoryEvents,
		Key:     []byte(productID),
		Value:   raw,
		Headers: hdrs,
	}
}

func TestProjector_DuplicateAndOutOfOrderEventsYieldExactFinalStock(t *testing.T) {
	defer goleak.VerifyNone(t)

	repo := newMemCatalogRepo()
	cache := newMemCatalogCache()
	reg := prometheus.NewRegistry()
	var logBuf bytes.Buffer
	log := logger.New("catalog", slog.LevelInfo, &logBuf)

	proj, err := application.NewProjector(repo, cache, application.ProjectorConfig{
		CacheTTL:   30 * time.Second,
		Registerer: reg,
		Logger:     log,
	})
	if err != nil {
		t.Fatalf("NewProjector: %v", err)
	}

	now := time.Now().UTC().Add(-200 * time.Millisecond)
	avail10 := 10
	avail8 := 8
	avail5 := 5
	avail7 := 7

	// 1. Out-of-order: v2 (stock=8) arrives before v1 (stock=10).
	recV2 := makeRecord(t, "00000000-0000-4000-8000-000000000002", events.EventTypeInventoryReserved,
		"store-1", "prod-1", "corr-v2", now,
		events.InventoryReserved{ReservationID: "r1", UserID: "u1", StoreID: "store-1", ProductID: "prod-1", Quantity: 2, ExpiresAt: now.Add(time.Minute), AvailableStock: &avail8, Version: 2})
	if err := proj.HandleRecord(context.Background(), recV2); err != nil {
		t.Fatalf("HandleRecord(v2): %v", err)
	}

	// Stale v1 arrives late -> must NOT overwrite stock=8 back to 10!
	recV1 := makeRecord(t, "00000000-0000-4000-8000-000000000001", events.EventTypeInventorySeeded,
		"store-1", "prod-1", "corr-v1", now,
		events.InventorySeeded{StoreID: "store-1", ProductID: "prod-1", Stock: 10, AvailableStock: &avail10, Version: 1})
	if err := proj.HandleRecord(context.Background(), recV1); err != nil {
		t.Fatalf("HandleRecord(v1): %v", err)
	}

	// v4 (stock=7) arrives before v3 (stock=5), then duplicate v4 arrives.
	recV4 := makeRecord(t, "00000000-0000-4000-8000-000000000004", events.EventTypeInventoryReleased,
		"store-1", "prod-1", "corr-v4", now,
		events.InventoryReleased{ReservationID: "r2", StoreID: "store-1", ProductID: "prod-1", Quantity: 2, Reason: "cancel", AvailableStock: &avail7, Version: 4})
	if err := proj.HandleRecord(context.Background(), recV4); err != nil {
		t.Fatalf("HandleRecord(v4): %v", err)
	}
	// Duplicate v4: same event_id must be idempotently skipped.
	if err := proj.HandleRecord(context.Background(), recV4); err != nil {
		t.Fatalf("HandleRecord(v4 dup): %v", err)
	}
	// Stale v3 arrives after v4: must NOT overwrite stock=7 with 5!
	recV3 := makeRecord(t, "00000000-0000-4000-8000-000000000003", events.EventTypeInventoryReserved,
		"store-1", "prod-1", "corr-v3", now,
		events.InventoryReserved{ReservationID: "r3", UserID: "u2", StoreID: "store-1", ProductID: "prod-1", Quantity: 3, ExpiresAt: now.Add(time.Minute), AvailableStock: &avail5, Version: 3})
	if err := proj.HandleRecord(context.Background(), recV3); err != nil {
		t.Fatalf("HandleRecord(v3): %v", err)
	}

	products, err := repo.ListStoreProducts(context.Background(), "store-1")
	if err != nil || len(products) != 1 {
		t.Fatalf("ListStoreProducts = (%v, %v), want 1 product", products, err)
	}
	if products[0].AvailableStock != 7 || products[0].LastEventVersion != 4 {
		t.Fatalf("final view = %+v, want AvailableStock=7, LastEventVersion=4", products[0])
	}

	// Verify Redis product key updated & store invalidated, correlation_id logged, and Prometheus histogram recorded.
	if got := cache.products["store-1:prod-1"]; got.AvailableStock != 7 {
		t.Fatalf("redis product cache = %+v, want AvailableStock=7", got)
	}
	if !strings.Contains(logBuf.String(), `"correlation_id":"corr-v4"`) {
		t.Fatalf("expected correlation_id corr-v4 in slog output, got %s", logBuf.String())
	}

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	var foundLag bool
	for _, mf := range mfs {
		if mf.GetName() == "catalog_sync_lag_seconds" && mf.GetType() == dto.MetricType_HISTOGRAM {
			if mf.GetMetric()[0].GetHistogram().GetSampleCount() >= 2 {
				foundLag = true
			}
		}
	}
	if !foundLag {
		t.Fatal("expected catalog_sync_lag_seconds histogram to record samples")
	}

	// Verify DB failure returns error (preventing Kafka offset commit).
	repo.failNext = errors.New("db tx deadlock")
	recV5 := makeRecord(t, "00000000-0000-4000-8000-000000000005", events.EventTypeInventoryConfirmed,
		"store-1", "prod-1", "corr-v5", now,
		events.InventoryConfirmed{ReservationID: "r1", OrderID: "o1", StoreID: "store-1", ProductID: "prod-1", Quantity: 1, AvailableStock: &avail7, Version: 5})
	if err := proj.HandleRecord(context.Background(), recV5); err == nil {
		t.Fatal("expected error when DB transaction fails so offset is not committed")
	}
}

type batchMemCatalogRepo struct {
	*memCatalogRepo
	batchCalls int
}

func (b *batchMemCatalogRepo) ApplyInventoryEventsBatch(ctx context.Context, evts []domain.InventoryEventDelta) ([]domain.ApplyResult, error) {
	b.batchCalls++
	out := make([]domain.ApplyResult, len(evts))
	for i, evt := range evts {
		res, err := b.ApplyInventoryEvent(ctx, evt)
		if err != nil {
			return nil, err
		}
		out[i] = res
	}
	return out, nil
}

func TestProjector_HandleBatchUsesBatchRepository(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	repo := &batchMemCatalogRepo{memCatalogRepo: newMemCatalogRepo()}
	cache := newMemCatalogCache()
	proj, err := application.NewProjector(repo, cache, application.ProjectorConfig{
		Logger: logger.New("catalog", slog.LevelWarn, &bytes.Buffer{}),
	})
	if err != nil {
		t.Fatalf("NewProjector: %v", err)
	}

	now := time.Now().UTC()
	avail25 := 25
	recs := []ports.IncomingRecord{
		makeRecord(t, "00000000-0000-4000-8000-000000000101", events.EventTypeInventorySeeded,
			"store-batch", "prod-1", "corr-b1", now,
			events.InventorySeeded{StoreID: "store-batch", ProductID: "prod-1", Stock: 25, AvailableStock: &avail25, Version: 1}),
		makeRecord(t, "00000000-0000-4000-8000-000000000102", events.EventTypeInventorySeeded,
			"store-batch", "prod-2", "corr-b2", now,
			events.InventorySeeded{StoreID: "store-batch", ProductID: "prod-2", Stock: 25, AvailableStock: &avail25, Version: 1}),
	}

	if err := proj.HandleBatch(context.Background(), recs); err != nil {
		t.Fatalf("HandleBatch: %v", err)
	}
	if repo.batchCalls != 1 {
		t.Fatalf("expected 1 ApplyInventoryEventsBatch call, got %d", repo.batchCalls)
	}
	if len(repo.views) != 2 {
		t.Fatalf("expected 2 projected products, got %d", len(repo.views))
	}
}
