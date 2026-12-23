package postgres_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/adapters/postgres"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
	"go.uber.org/goleak"
)

func openTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	dsn := os.Getenv("TEST_CATALOG_DB_URL")
	if dsn == "" {
		dsn = os.Getenv("CATALOG_DB_URL")
	}
	if dsn == "" {
		t.Skip("skipping Postgres integration test: CATALOG_DB_URL / TEST_CATALOG_DB_URL not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping postgres: %v", err)
	}

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("unable to resolve repo_test.go path")
	}
	migPath := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", "..", "..", "migrations", "catalog", "001_init.sql"))
	sqlBytes, err := os.ReadFile(migPath)
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	if _, err := pool.Exec(ctx, string(sqlBytes)); err != nil {
		t.Fatalf("apply migration: %v", err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE product_catalog_view, processed_events`); err != nil {
		t.Fatalf("truncate tables: %v", err)
	}
	return pool
}

func TestRepository_IdempotencyAndOutOfOrderGuard(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, goleak.IgnoreTopFunction("github.com/jackc/pgx/v5/pgxpool.(*Pool).backgroundHealthCheck"))
	})
	pool := openTestPool(t)
	repo, err := postgres.NewRepository(pool)
	if err != nil {
		t.Fatalf("NewRepository: %v", err)
	}

	ctx := context.Background()
	s10, s7, s9 := 10, 7, 9

	// Apply v2 (stock=7) first.
	res, err := repo.ApplyInventoryEvent(ctx, domain.InventoryEventDelta{
		EventID: "00000000-0000-4000-8000-000000000002", EventType: domain.EventTypeInventoryReserved,
		StoreID: "store-1", ProductID: "prod-1", AuthoritativeStock: &s7, Version: 2,
	})
	if err != nil || !res.Applied {
		t.Fatalf("apply v2 = (%+v, %v)", res, err)
	}

	// Duplicate v2 -> Duplicate: true.
	dup, err := repo.ApplyInventoryEvent(ctx, domain.InventoryEventDelta{
		EventID: "00000000-0000-4000-8000-000000000002", EventType: domain.EventTypeInventoryReserved,
		StoreID: "store-1", ProductID: "prod-1", AuthoritativeStock: &s7, Version: 2,
	})
	if err != nil || !dup.Duplicate {
		t.Fatalf("dup v2 = (%+v, %v), want Duplicate", dup, err)
	}

	// Stale v1 (stock=10) -> Stale: true, stock stays 7.
	stale, err := repo.ApplyInventoryEvent(ctx, domain.InventoryEventDelta{
		EventID: "00000000-0000-4000-8000-000000000001", EventType: domain.EventTypeInventorySeeded,
		StoreID: "store-1", ProductID: "prod-1", Name: "BlinkPods", PriceCents: 299900, AuthoritativeStock: &s10, Version: 1,
	})
	if err != nil || !stale.Stale {
		t.Fatalf("stale v1 = (%+v, %v), want Stale", stale, err)
	}

	// Newer v3 (stock=9) -> Applied: true.
	v3, err := repo.ApplyInventoryEvent(ctx, domain.InventoryEventDelta{
		EventID: "00000000-0000-4000-8000-000000000003", EventType: domain.EventTypeInventoryReleased,
		StoreID: "store-1", ProductID: "prod-1", AuthoritativeStock: &s9, Version: 3,
	})
	if err != nil || !v3.Applied || v3.Product.AvailableStock != 9 {
		t.Fatalf("apply v3 = (%+v, %v)", v3, err)
	}

	list, err := repo.ListStoreProducts(ctx, "store-1")
	if err != nil || len(list) != 1 || list[0].AvailableStock != 9 || list[0].LastEventVersion != 3 {
		t.Fatalf("ListStoreProducts = (%+v, %v)", list, err)
	}
}
