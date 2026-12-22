package main

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

// memorySeedStore simulates inventory_db ON CONFLICT DO NOTHING idempotency.
type memorySeedStore struct {
	stores  map[string]DarkStore
	prods   map[string]Product
	stock   map[string]int
	outbox  map[string]events.Envelope
}

// newMemorySeedStore initializes an empty in-memory seed store.
func newMemorySeedStore() *memorySeedStore {
	return &memorySeedStore{
		stores: make(map[string]DarkStore),
		prods:  make(map[string]Product),
		stock:  make(map[string]int),
		outbox: make(map[string]events.Envelope),
	}
}

// ApplySeed inserts stores, products, and newly created stock+outbox entries idempotently.
func (m *memorySeedStore) ApplySeed(ctx context.Context, ds SeedDataset, correlationID string) (SeedStats, error) {
	var stats SeedStats
	for _, s := range ds.Stores {
		if _, exists := m.stores[s.ID]; !exists {
			m.stores[s.ID] = s
			stats.StoresInserted++
		}
	}
	for _, p := range ds.Products {
		if _, exists := m.prods[p.ID]; !exists {
			m.prods[p.ID] = p
			stats.ProductsInserted++
		}
	}
	for _, st := range ds.Stocks {
		k := st.StoreID + ":" + st.ProductID
		if _, exists := m.stock[k]; exists {
			continue
		}
		m.stock[k] = st.AvailableQty
		stats.StockInserted++

		env, err := BuildInventorySeededEnvelope(st, ds.ProductPrices[st.ProductID], correlationID, ds.GeneratedAt)
		if err != nil {
			return stats, err
		}
		m.outbox[env.EventID] = env
		stats.OutboxInserted++
	}
	return stats, nil
}

// TestBuildSeedDataset verifies exact counts (500 dark stores across 8 Indian metros,
// 20 flash-sale products, and 50,000 total units).
func TestBuildSeedDataset(t *testing.T) {
	t.Parallel()

	ds := BuildSeedDataset()
	if len(ds.Stores) != 500 {
		t.Fatalf("expected 500 dark stores, got %d", len(ds.Stores))
	}
	if len(ds.Products) != 20 {
		t.Fatalf("expected 20 flash products, got %d", len(ds.Products))
	}
	if len(ds.Stocks) != 500*20 {
		t.Fatalf("expected 10000 store-product stock entries, got %d", len(ds.Stocks))
	}

	citiesSeen := make(map[string]int)
	for i, s := range ds.Stores {
		wantID := fmt.Sprintf("store-%d", i+1)
		if s.ID != wantID {
			t.Fatalf("store[%d].ID = %q, want %q", i, s.ID, wantID)
		}
		if s.Lat < 8.0 || s.Lat > 35.0 || s.Lng < 68.0 || s.Lng > 97.0 {
			t.Fatalf("store %s coordinates out of India bounds: (%f, %f)", s.ID, s.Lat, s.Lng)
		}
		citiesSeen[s.City]++
	}
	wantCities := []string{"Delhi NCR", "Mumbai", "Bengaluru", "Hyderabad", "Lucknow", "Pune", "Kolkata", "Chennai"}
	for _, c := range wantCities {
		if citiesSeen[c] == 0 {
			t.Fatalf("expected dark stores in %s, got 0", c)
		}
	}

	totalUnits := 0
	for _, st := range ds.Stocks {
		if st.AvailableQty <= 0 {
			t.Fatalf("expected positive seed stock for (%s, %s), got %d", st.StoreID, st.ProductID, st.AvailableQty)
		}
		totalUnits += st.AvailableQty
	}
	if totalUnits != 50_000 {
		t.Fatalf("expected exactly 50000 total units, got %d", totalUnits)
	}
}

// TestSeedRunner_IdempotencyPreservesLiveEvalStock verifies repeated seed execution inserts
// zero duplicate rows and never overwrites live eval stock values.
func TestSeedRunner_IdempotencyPreservesLiveEvalStock(t *testing.T) {
	t.Parallel()

	store := newMemorySeedStore()
	runner := NewRunner(store)

	first, err := runner.Run(context.Background())
	if err != nil {
		t.Fatalf("first Run() error: %v", err)
	}
	if first.StoresInserted != 500 || first.ProductsInserted != 20 || first.StockInserted != 10_000 || first.OutboxInserted != 10_000 {
		t.Fatalf("unexpected first seed stats: %+v", first)
	}

	// Simulate live eval modification to store-1/prod-1
	store.stock["store-1:prod-1"] = 7

	// Verify an outbox envelope schema
	sample, ok := store.outbox[SeedEventID("store-1", "prod-1")]
	if !ok {
		t.Fatalf("missing deterministic outbox event %s", SeedEventID("store-1", "prod-1"))
	}
	var payload events.InventorySeeded
	if err := json.Unmarshal(sample.Payload, &payload); err != nil {
		t.Fatalf("invalid InventorySeeded payload: %v", err)
	}
	if sample.EventType != events.EventTypeInventorySeeded || sample.ProductID != "prod-1" || sample.StoreID != "store-1" {
		t.Fatalf("unexpected envelope metadata: %+v", sample)
	}

	second, err := runner.Run(context.Background())
	if err != nil {
		t.Fatalf("second Run() error: %v", err)
	}
	if second.StoresInserted != 0 || second.ProductsInserted != 0 || second.StockInserted != 0 || second.OutboxInserted != 0 {
		t.Fatalf("expected zero inserts on second idempotent run, got %+v", second)
	}
	if store.stock["store-1:prod-1"] != 7 {
		t.Fatalf("live eval stock overwritten! got %d, want 7", store.stock["store-1:prod-1"])
	}
}
