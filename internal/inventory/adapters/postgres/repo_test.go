package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/adapters/postgres"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"go.uber.org/goleak"
)

type uuidGen struct{}

func (uuidGen) NewID() string { return uuid.NewString() }

type utcClock struct{}

func (utcClock) Now() time.Time { return time.Now().UTC() }

// openTestPool connects to PostgreSQL using INVENTORY_DB_URL (or TEST_INVENTORY_DB_URL),
// applies migrations/inventory/001_init.sql, and truncates tables for a clean test slate.
// Skips the test cleanly if no database URL is configured.
func openTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	dsn := os.Getenv("TEST_INVENTORY_DB_URL")
	if dsn == "" {
		dsn = os.Getenv("INVENTORY_DB_URL")
	}
	if dsn == "" {
		t.Skip("skipping Postgres integration test: INVENTORY_DB_URL / TEST_INVENTORY_DB_URL not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse pgxpool config: %v", err)
	}
	cfg.MaxConns = 15

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping postgres: %v", err)
	}

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("unable to resolve repo_test.go path")
	}
	migrationPath := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", "..", "..", "migrations", "inventory", "001_init.sql"))
	migrationSQL, err := os.ReadFile(migrationPath)
	if err != nil {
		t.Fatalf("read migration %s: %v", migrationPath, err)
	}
	if _, err := pool.Exec(ctx, string(migrationSQL)); err != nil {
		t.Fatalf("apply migration 001_init.sql: %v", err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE outbox_events, reservations, inventory_items, stores CASCADE`); err != nil {
		t.Fatalf("truncate tables: %v", err)
	}

	return pool
}

func newTestService(t *testing.T) (*application.Service, *pgxpool.Pool) {
	t.Helper()
	// Register goleak cleanup first so LIFO t.Cleanup runs pool.Close() before leak detection.
	t.Cleanup(func() {
		goleak.VerifyNone(t, goleak.IgnoreTopFunction("github.com/jackc/pgx/v5/pgxpool.(*Pool).backgroundHealthCheck"))
	})
	pool := openTestPool(t)
	repo, err := postgres.NewRepository(pool)
	if err != nil {
		t.Fatalf("NewRepository() error: %v", err)
	}
	svc, err := application.NewService(repo, uuidGen{}, utcClock{})
	if err != nil {
		t.Fatalf("NewService() error: %v", err)
	}
	return svc, pool
}

// TestRepository_SeedExpiresPriorHolds verifies that Seed upserts the store and item,
// bumps version, expires prior HELD reservations, and records InventorySeeded in outbox_events.
func TestRepository_SeedExpiresPriorHolds(t *testing.T) {
	svc, pool := newTestService(t)
	ctx := correlation.WithContext(context.Background(), "corr-seed-1")

	if err := svc.Seed(ctx, "store-1", "prod-1", 10); err != nil {
		t.Fatalf("initial Seed() error: %v", err)
	}
	res, err := svc.Reserve(ctx, "store-1", "prod-1", "user-1", 2, 5*time.Minute)
	if err != nil {
		t.Fatalf("Reserve() error: %v", err)
	}

	if err := svc.Seed(ctx, "store-1", "prod-1", 20); err != nil {
		t.Fatalf("second Seed() error: %v", err)
	}

	var total, avail, reserved int
	var version int64
	err = pool.QueryRow(ctx, `
		SELECT total_stock, available_stock, reserved_stock, version
		FROM inventory_items
		WHERE store_id = $1 AND product_id = $2`, "store-1", "prod-1",
	).Scan(&total, &avail, &reserved, &version)
	if err != nil {
		t.Fatalf("query inventory_items: %v", err)
	}
	if total != 20 || avail != 20 || reserved != 0 || version != 3 {
		t.Fatalf("got (total=%d, avail=%d, reserved=%d, version=%d), want (20, 20, 0, 3)",
			total, avail, reserved, version)
	}

	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM reservations WHERE id = $1`, res.ID).Scan(&status); err != nil {
		t.Fatalf("query reservation status: %v", err)
	}
	if status != string(domain.StatusExpired) {
		t.Fatalf("prior reservation status = %q, want EXPIRED", status)
	}

	var seededCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE event_type = $1`, events.EventTypeInventorySeeded).Scan(&seededCount); err != nil {
		t.Fatalf("query outbox_events: %v", err)
	}
	if seededCount != 2 {
		t.Fatalf("got %d InventorySeeded outbox rows, want 2", seededCount)
	}
}

// TestRepository_ZeroOversell spawns 300 concurrent goroutines synchronized on a barrier
// against stock=50 and proves exactly 50 unique reservations succeed and 250 fail with ErrOutOfStock.
func TestRepository_ZeroOversell(t *testing.T) {
	svc, pool := newTestService(t)
	ctx := correlation.WithContext(context.Background(), "corr-oversell-test")

	const initialStock = 50
	const totalGoroutines = 300

	if err := svc.Seed(ctx, "store-zero", "prod-zero", initialStock); err != nil {
		t.Fatalf("Seed() error: %v", err)
	}

	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	resIDs := make(map[string]struct{}, initialStock)
	var successCount atomic.Int32
	var outOfStockCount atomic.Int32

	for i := range totalGoroutines {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh

			res, err := svc.Reserve(ctx, "store-zero", "prod-zero", fmt.Sprintf("user-%d", idx), 1, 5*time.Minute)
			switch {
			case err == nil:
				successCount.Add(1)
				mu.Lock()
				resIDs[res.ID] = struct{}{}
				mu.Unlock()
			case errors.Is(err, domain.ErrOutOfStock):
				outOfStockCount.Add(1)
			default:
				t.Errorf("goroutine %d unexpected error: %v", idx, err)
			}
		}(i)
	}

	close(startCh)
	wg.Wait()

	if got := successCount.Load(); got != initialStock {
		t.Fatalf("succeeded = %d, want %d", got, initialStock)
	}
	if got := outOfStockCount.Load(); got != totalGoroutines-initialStock {
		t.Fatalf("ErrOutOfStock = %d, want %d", got, totalGoroutines-initialStock)
	}
	if len(resIDs) != initialStock {
		t.Fatalf("unique reservation IDs = %d, want %d", len(resIDs), initialStock)
	}

	var avail, reserved int
	err := pool.QueryRow(ctx, `
		SELECT available_stock, reserved_stock
		FROM inventory_items
		WHERE store_id = $1 AND product_id = $2`, "store-zero", "prod-zero",
	).Scan(&avail, &reserved)
	if err != nil {
		t.Fatalf("query inventory_items: %v", err)
	}
	if avail != 0 || reserved != initialStock {
		t.Fatalf("final stock (available=%d, reserved=%d), want (0, %d)", avail, reserved, initialStock)
	}

	var reservedOutboxCount int
	err = pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM outbox_events
		WHERE event_type = $1`, events.EventTypeInventoryReserved,
	).Scan(&reservedOutboxCount)
	if err != nil {
		t.Fatalf("query outbox_events: %v", err)
	}
	if reservedOutboxCount != initialStock {
		t.Fatalf("InventoryReserved outbox count = %d, want %d", reservedOutboxCount, initialStock)
	}
}

// TestRepository_ConfirmVsReleaseRace fires concurrent Confirm and Release goroutines
// against the same reservation_id and asserts exactly one state transition wins, stock
// math remains invariant, and repeated calls are idempotent.
func TestRepository_ConfirmVsReleaseRace(t *testing.T) {
	svc, pool := newTestService(t)
	ctx := correlation.WithContext(context.Background(), "corr-race-test")

	const totalStock = 10
	const holdQty = 3

	if err := svc.Seed(ctx, "store-race", "prod-race", totalStock); err != nil {
		t.Fatalf("Seed() error: %v", err)
	}
	res, err := svc.Reserve(ctx, "store-race", "prod-race", "user-race", holdQty, 5*time.Minute)
	if err != nil {
		t.Fatalf("Reserve() error: %v", err)
	}

	const competitorsPerSide = 10
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var confirmSuccess, confirmErr atomic.Int32
	var releaseSuccess, releaseErr atomic.Int32

	for range competitorsPerSide {
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-startCh
			_, err := svc.Confirm(ctx, res.ID)
			if err == nil {
				confirmSuccess.Add(1)
			} else if errors.Is(err, domain.ErrReservationReleased) {
				confirmErr.Add(1)
			} else {
				t.Errorf("unexpected Confirm error: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			<-startCh
			_, err := svc.Release(ctx, res.ID, "race_cancel")
			if err == nil {
				releaseSuccess.Add(1)
			} else if errors.Is(err, domain.ErrAlreadyConfirmed) {
				releaseErr.Add(1)
			} else {
				t.Errorf("unexpected Release error: %v", err)
			}
		}()
	}

	close(startCh)
	wg.Wait()

	var finalStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM reservations WHERE id = $1`, res.ID).Scan(&finalStatus); err != nil {
		t.Fatalf("query final reservation status: %v", err)
	}

	switch domain.ReservationStatus(finalStatus) {
	case domain.StatusConfirmed:
		if confirmSuccess.Load() != competitorsPerSide || confirmErr.Load() != 0 {
			t.Fatalf("CONFIRMED winner mismatch: confirmSuccess=%d, confirmErr=%d", confirmSuccess.Load(), confirmErr.Load())
		}
		if releaseSuccess.Load() != 0 || releaseErr.Load() != competitorsPerSide {
			t.Fatalf("CONFIRMED loser mismatch: releaseSuccess=%d, releaseErr=%d", releaseSuccess.Load(), releaseErr.Load())
		}
		// Repeated Confirm must be idempotent; Release must still return ErrAlreadyConfirmed.
		if _, err := svc.Confirm(ctx, res.ID); err != nil {
			t.Fatalf("idempotent Confirm() failed: %v", err)
		}
		if _, err := svc.Release(ctx, res.ID, "repeat"); !errors.Is(err, domain.ErrAlreadyConfirmed) {
			t.Fatalf("repeat Release() got %v, want ErrAlreadyConfirmed", err)
		}
	case domain.StatusReleased:
		if releaseSuccess.Load() != competitorsPerSide || releaseErr.Load() != 0 {
			t.Fatalf("RELEASED winner mismatch: releaseSuccess=%d, releaseErr=%d", releaseSuccess.Load(), releaseErr.Load())
		}
		if confirmSuccess.Load() != 0 || confirmErr.Load() != competitorsPerSide {
			t.Fatalf("RELEASED loser mismatch: confirmSuccess=%d, confirmErr=%d", confirmSuccess.Load(), confirmErr.Load())
		}
		// Repeated Release must be idempotent; Confirm must still return ErrReservationReleased.
		if _, err := svc.Release(ctx, res.ID, "repeat"); err != nil {
			t.Fatalf("idempotent Release() failed: %v", err)
		}
		if _, err := svc.Confirm(ctx, res.ID); !errors.Is(err, domain.ErrReservationReleased) {
			t.Fatalf("repeat Confirm() got %v, want ErrReservationReleased", err)
		}
	default:
		t.Fatalf("unexpected final status %q", finalStatus)
	}

	// Verify stock conservation invariant: available + reserved + confirmed == total_stock.
	var avail, reserved, dbTotal, confirmedQty int
	err = pool.QueryRow(ctx, `
		SELECT
			i.available_stock,
			i.reserved_stock,
			i.total_stock,
			COALESCE((SELECT SUM(r.qty) FROM reservations r WHERE r.store_id = i.store_id AND r.product_id = i.product_id AND r.status = 'CONFIRMED'), 0)
		FROM inventory_items i
		WHERE i.store_id = $1 AND i.product_id = $2`, "store-race", "prod-race",
	).Scan(&avail, &reserved, &dbTotal, &confirmedQty)
	if err != nil {
		t.Fatalf("query conservation invariant: %v", err)
	}
	if avail+reserved+confirmedQty != dbTotal {
		t.Fatalf("stock invariant broken: avail(%d) + reserved(%d) + confirmed(%d) != total(%d)",
			avail, reserved, confirmedQty, dbTotal)
	}

	// Verify exactly 1 transition outbox event was emitted (plus 1 Seed + 1 Reserve = 3 total).
	var totalOutbox int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events`).Scan(&totalOutbox); err != nil {
		t.Fatalf("query outbox count: %v", err)
	}
	if totalOutbox != 3 {
		t.Fatalf("expected 3 total outbox events (Seed, Reserve, single Confirm/Release), got %d", totalOutbox)
	}
}

// TestTTLReaper_PostgresExpiresAndRestoresStock verifies end-to-end against PostgreSQL
// that a reservation with TTL=150ms is expired by TTLReaper, restores stock, writes
// InventoryExpired to outbox_events, and shuts down cleanly without goroutine leaks.
func TestTTLReaper_PostgresExpiresAndRestoresStock(t *testing.T) {
	svc, pool := newTestService(t)
	ctx := correlation.WithContext(context.Background(), "corr-pg-reaper")

	if err := svc.Seed(ctx, "store-reap", "prod-reap", 5); err != nil {
		t.Fatalf("Seed() error: %v", err)
	}
	res, err := svc.Reserve(ctx, "store-reap", "prod-reap", "user-reap", 2, 150*time.Millisecond)
	if err != nil {
		t.Fatalf("Reserve() error: %v", err)
	}

	repo, err := postgres.NewRepository(pool)
	if err != nil {
		t.Fatalf("NewRepository() error: %v", err)
	}
	reaper, err := application.NewTTLReaper(repo, uuidGen{}, utcClock{}, application.ReaperConfig{
		PollInterval: 50 * time.Millisecond,
		BatchSize:    100,
		ChannelSize:  256,
		NumWorkers:   4,
		JobTimeout:   5 * time.Second,
		Registerer:   prometheus.NewRegistry(),
		Logger:       logger.New("inventory", slog.LevelError, io.Discard),
	})
	if err != nil {
		t.Fatalf("NewTTLReaper() error: %v", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- reaper.Run(runCtx)
	}()

	// Poll up to 8s to account for remote Aiven TLS round-trip latency.
	deadline := time.Now().Add(8 * time.Second)
	var expired bool
	for time.Now().Before(deadline) {
		got, err := svc.GetReservation(ctx, res.ID)
		if err == nil && got.Status == domain.StatusExpired {
			expired = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("TTLReaper.Run() error: %v", err)
	}
	if !expired {
		t.Fatal("reservation did not transition to EXPIRED")
	}

	var avail, reserved int
	if err := pool.QueryRow(ctx, `
		SELECT available_stock, reserved_stock
		FROM inventory_items
		WHERE store_id = $1 AND product_id = $2`, "store-reap", "prod-reap",
	).Scan(&avail, &reserved); err != nil {
		t.Fatalf("query inventory_items: %v", err)
	}
	if avail != 5 || reserved != 0 {
		t.Fatalf("got stock (avail=%d, reserved=%d), want (5, 0)", avail, reserved)
	}

	var expiredOutbox int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM outbox_events WHERE event_type = $1`, events.EventTypeInventoryExpired,
	).Scan(&expiredOutbox); err != nil {
		t.Fatalf("query outbox_events: %v", err)
	}
	if expiredOutbox != 1 {
		t.Fatalf("got %d InventoryExpired outbox rows, want 1", expiredOutbox)
	}
}
