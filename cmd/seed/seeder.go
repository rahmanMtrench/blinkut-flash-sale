package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

const (
	totalDarkStores   = 500
	totalFlashProduct = 20
	targetTotalUnits  = 50_000
)

// DarkStore represents a physical micro-fulfillment dark store location.
type DarkStore struct {
	ID   string
	Name string
	City string
	Lat  float64
	Lng  float64
}

// Product represents a flash-sale catalog item.
type Product struct {
	ID          string
	SKU         string
	Name        string
	Category    string
	PricePaise  int64
	IsFlashSale bool
}

// StoreStock represents the initial inventory allocation for a (store, product) pair.
type StoreStock struct {
	StoreID      string
	ProductID    string
	AvailableQty int
}

// SeedDataset contains the complete deterministic bootstrap payload for Blinkut.
type SeedDataset struct {
	Stores        []DarkStore
	Products      []Product
	Stocks        []StoreStock
	ProductPrices map[string]int64
	GeneratedAt   time.Time
}

// SeedStats reports how many rows were newly inserted during an idempotent seed run.
type SeedStats struct {
	StoresInserted   int64
	ProductsInserted int64
	StockInserted    int64
	OutboxInserted   int64
}

// SeedStore abstracts idempotent persistence of the initial dark stores, products,
// inventory allocations, and InventorySeeded outbox events.
type SeedStore interface {
	ApplySeed(ctx context.Context, ds SeedDataset, correlationID string) (SeedStats, error)
}

// metroCluster defines a city center for distributing dark stores across India.
type metroCluster struct {
	city string
	lat  float64
	lng  float64
}

var indianMetros = []metroCluster{
	{city: "Delhi NCR", lat: 28.6139, lng: 77.2090},
	{city: "Mumbai", lat: 19.0760, lng: 72.8777},
	{city: "Bengaluru", lat: 12.9716, lng: 77.5946},
	{city: "Hyderabad", lat: 17.3850, lng: 78.4867},
	{city: "Lucknow", lat: 26.8467, lng: 80.9462},
	{city: "Pune", lat: 18.5204, lng: 73.8567},
	{city: "Kolkata", lat: 22.5726, lng: 88.3639},
	{city: "Chennai", lat: 13.0827, lng: 80.2707},
}

var flashCatalog = []struct {
	name       string
	category   string
	pricePaise int64
}{
	{"BlinkPods Pro ANC", "Electronics", 299900},
	{"VoltCharge 65W GaN", "Electronics", 149900},
	{"Alphonso Mango Box 1kg", "Fresh", 49900},
	{"Matcha Ceremonial Tin 50g", "Beverages", 89900},
	{"Isolate Whey Protein 1kg", "Fitness", 249900},
	{"AeroCrisp Digital Air Fryer", "Appliances", 499900},
	{"Mechanical TKL Keyboard", "Electronics", 349900},
	{"Cold Brew Reserve 6-Pack", "Beverages", 59900},
	{"Artisan Sourdough Loaf", "Bakery", 24900},
	{"HydraFlask Steel 1L", "Lifestyle", 129900},
	{"Kesar Badam Milk 1L", "Dairy", 19900},
	{"UltraThin MagSafe PowerBank", "Electronics", 199900},
	{"Hass Avocado Twin Pack", "Fresh", 34900},
	{"Ceramic Pour-Over Dripper", "Home", 119900},
	{"Trail Mix Roasted 500g", "Snacks", 44900},
	{"Smart LED Strip 5m", "Home", 99900},
	{"Organic A2 Ghee 500ml", "Pantry", 79900},
	{"Noise-Cancel Desk Mic", "Electronics", 279900},
	{"Belgian Dark Choc 70%", "Snacks", 29900},
	{"QuickDry Gym Towel", "Fitness", 39900},
}

// BuildSeedDataset deterministically constructs 500 dark stores across 8 Indian metro
// cities and 20 hot flash-sale products totaling exactly 50,000 inventory units.
func BuildSeedDataset() SeedDataset {
	stores := make([]DarkStore, totalDarkStores)
	for i := range totalDarkStores {
		m := indianMetros[i%len(indianMetros)]
		ring := float64((i/len(indianMetros))%10) + 1.0
		angle := float64(i) * 0.61803398875 * 2.0 * math.Pi
		// Spread stores within ~12km around each metro centroid using deterministic golden-angle rings.
		latOffset := math.Sin(angle) * 0.012 * ring
		lngOffset := math.Cos(angle) * 0.012 * ring

		stores[i] = DarkStore{
			ID:   fmt.Sprintf("store-%d", i+1),
			Name: fmt.Sprintf("%s Dark Store #%d", m.city, i+1),
			City: m.city,
			Lat:  math.Round((m.lat+latOffset)*1_000_000) / 1_000_000,
			Lng:  math.Round((m.lng+lngOffset)*1_000_000) / 1_000_000,
		}
	}

	products := make([]Product, totalFlashProduct)
	prices := make(map[string]int64, totalFlashProduct)
	for i := range totalFlashProduct {
		item := flashCatalog[i]
		id := fmt.Sprintf("prod-%d", i+1)
		products[i] = Product{
			ID:          id,
			SKU:         fmt.Sprintf("BLK-FLASH-%03d", i+1),
			Name:        item.name,
			Category:    item.category,
			PricePaise:  item.pricePaise,
			IsFlashSale: true,
		}
		prices[id] = item.pricePaise
	}

	// Cycle [3, 4, 5, 6, 7] yields an exact mean of 5 units per (store, product) pair: 10,000 * 5 = 50,000.
	qtyPattern := [5]int{3, 4, 5, 6, 7}
	stocks := make([]StoreStock, 0, totalDarkStores*totalFlashProduct)
	for si, s := range stores {
		for pi, p := range products {
			qty := qtyPattern[(si+pi)%len(qtyPattern)]
			stocks = append(stocks, StoreStock{
				StoreID:      s.ID,
				ProductID:    p.ID,
				AvailableQty: qty,
			})
		}
	}

	return SeedDataset{
		Stores:        stores,
		Products:      products,
		Stocks:        stocks,
		ProductPrices: prices,
		GeneratedAt:   time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

// BuildInventorySeededEnvelope wraps a StoreStock seed entry in a canonical Envelope
// with deterministic EventID ("seed-<store_id>-<product_id>") for idempotent outbox insertion.
func BuildInventorySeededEnvelope(st StoreStock, pricePaise int64, correlationID string, occurredAt time.Time) (events.Envelope, error) {
	eventID := fmt.Sprintf("seed-%s-%s", st.StoreID, st.ProductID)
	aggID := fmt.Sprintf("%s:%s", st.StoreID, st.ProductID)
	return events.NewEnvelope(
		eventID,
		events.EventTypeInventorySeeded,
		aggID,
		st.ProductID,
		st.StoreID,
		correlationID,
		occurredAt,
		events.InventorySeeded{
			StoreID:    st.StoreID,
			ProductID:  st.ProductID,
			Stock:      st.AvailableQty,
			PricePaise: pricePaise,
		},
	)
}

// Runner executes idempotent bootstrap seeding through a SeedStore.
type Runner struct {
	store SeedStore
}

// NewRunner constructs a Runner backed by store.
func NewRunner(store SeedStore) *Runner {
	return &Runner{store: store}
}

// Run builds the deterministic 500-store / 20-product / 50,000-unit dataset and applies it idempotently.
func (r *Runner) Run(ctx context.Context) (SeedStats, error) {
	if r.store == nil {
		return SeedStats{}, errors.New("seed: store must not be nil")
	}
	ctx, corrID := correlation.EnsureContext(ctx)
	ds := BuildSeedDataset()
	return r.store.ApplySeed(ctx, ds, corrID)
}

// PgSeedStore implements SeedStore using PostgreSQL ON CONFLICT DO NOTHING batch upserts.
type PgSeedStore struct {
	pool *pgxpool.Pool
}

// NewPgSeedStore constructs a PgSeedStore backed by pool.
func NewPgSeedStore(pool *pgxpool.Pool) (*PgSeedStore, error) {
	if pool == nil {
		return nil, errors.New("seed: pgxpool must not be nil")
	}
	return &PgSeedStore{pool: pool}, nil
}

// ApplySeed inserts dark_stores, products, inventory_stock, and corresponding outbox_events
// inside a single transaction using ON CONFLICT DO NOTHING so existing eval data is never wiped.
func (p *PgSeedStore) ApplySeed(ctx context.Context, ds SeedDataset, correlationID string) (SeedStats, error) {
	var stats SeedStats

	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return stats, fmt.Errorf("seed: begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	storeIDs := make([]string, len(ds.Stores))
	storeNames := make([]string, len(ds.Stores))
	storeCities := make([]string, len(ds.Stores))
	storeLats := make([]float64, len(ds.Stores))
	storeLngs := make([]float64, len(ds.Stores))
	for i, s := range ds.Stores {
		storeIDs[i] = s.ID
		storeNames[i] = s.Name
		storeCities[i] = s.City
		storeLats[i] = s.Lat
		storeLngs[i] = s.Lng
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO dark_stores (id, name, city, lat, lng)
		SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::double precision[], $5::double precision[])
		ON CONFLICT (id) DO NOTHING`,
		storeIDs, storeNames, storeCities, storeLats, storeLngs,
	)
	if err != nil {
		return stats, fmt.Errorf("seed: insert dark_stores: %w", err)
	}
	stats.StoresInserted = tag.RowsAffected()

	prodIDs := make([]string, len(ds.Products))
	prodSKUs := make([]string, len(ds.Products))
	prodNames := make([]string, len(ds.Products))
	prodCats := make([]string, len(ds.Products))
	prodPrices := make([]int64, len(ds.Products))
	prodFlash := make([]bool, len(ds.Products))
	for i, pr := range ds.Products {
		prodIDs[i] = pr.ID
		prodSKUs[i] = pr.SKU
		prodNames[i] = pr.Name
		prodCats[i] = pr.Category
		prodPrices[i] = pr.PricePaise
		prodFlash[i] = pr.IsFlashSale
	}
	tag, err = tx.Exec(ctx, `
		INSERT INTO products (id, sku, name, category, price_paise, is_flash_sale)
		SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::bigint[], $6::boolean[])
		ON CONFLICT (id) DO NOTHING`,
		prodIDs, prodSKUs, prodNames, prodCats, prodPrices, prodFlash,
	)
	if err != nil {
		return stats, fmt.Errorf("seed: insert products: %w", err)
	}
	stats.ProductsInserted = tag.RowsAffected()

	stStoreIDs := make([]string, len(ds.Stocks))
	stProdIDs := make([]string, len(ds.Stocks))
	stQtys := make([]int32, len(ds.Stocks))
	outIDs := make([]string, len(ds.Stocks))
	outAggIDs := make([]string, len(ds.Stocks))
	outPayloads := make([][]byte, len(ds.Stocks))

	for i, st := range ds.Stocks {
		stStoreIDs[i] = st.StoreID
		stProdIDs[i] = st.ProductID
		stQtys[i] = int32(st.AvailableQty)

		env, err := BuildInventorySeededEnvelope(st, ds.ProductPrices[st.ProductID], correlationID, ds.GeneratedAt)
		if err != nil {
			return stats, err
		}
		rawEnv, err := json.Marshal(env)
		if err != nil {
			return stats, fmt.Errorf("seed: marshal envelope: %w", err)
		}
		outIDs[i] = env.EventID
		outAggIDs[i] = env.AggregateID
		outPayloads[i] = rawEnv
	}

	// Insert outbox_events ONLY for stock rows that were genuinely inserted in this run.
	var insertedStockCount int64
	err = tx.QueryRow(ctx, `
		WITH candidate AS (
			SELECT
				u.store_id,
				u.product_id,
				u.qty,
				u.event_id,
				u.agg_id,
				u.payload
			FROM UNNEST($1::text[], $2::text[], $3::integer[], $4::text[], $5::text[], $6::jsonb[])
				AS u(store_id, product_id, qty, event_id, agg_id, payload)
		),
		inserted_stock AS (
			INSERT INTO inventory_stock (store_id, product_id, available_qty)
			SELECT store_id, product_id, qty FROM candidate
			ON CONFLICT (store_id, product_id) DO NOTHING
			RETURNING store_id, product_id
		),
		inserted_outbox AS (
			INSERT INTO outbox_events (id, aggregate_id, partition_key, event_type, payload, correlation_id)
			SELECT c.event_id, c.agg_id, c.product_id, $7, c.payload, $8
			FROM candidate c
			INNER JOIN inserted_stock s ON s.store_id = c.store_id AND s.product_id = c.product_id
			ON CONFLICT (id) DO NOTHING
			RETURNING id
		)
		SELECT
			(SELECT COUNT(*) FROM inserted_stock),
			(SELECT COUNT(*) FROM inserted_outbox)`,
		stStoreIDs, stProdIDs, stQtys, outIDs, outAggIDs, outPayloads,
		events.EventTypeInventorySeeded, correlationID,
	).Scan(&insertedStockCount, &stats.OutboxInserted)
	if err != nil {
		return stats, fmt.Errorf("seed: insert stock and outbox: %w", err)
	}
	stats.StockInserted = insertedStockCount

	if err := tx.Commit(ctx); err != nil {
		return stats, fmt.Errorf("seed: commit tx: %w", err)
	}
	return stats, nil
}
