package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/postgres"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"go.uber.org/goleak"
)

type uuidGen struct{}

func (uuidGen) NewID() string { return uuid.NewString() }

type utcClock struct{}

func (utcClock) Now() time.Time { return time.Now().UTC() }

type stubInvClient struct {
	snap domain.ReservationSnapshot
}

func (c stubInvClient) GetReservation(_ context.Context, _ string) (domain.ReservationSnapshot, error) {
	return c.snap, nil
}

func (c stubInvClient) ConfirmReservation(context.Context, string, string) error {
	return nil
}

func (c stubInvClient) ReleaseReservation(context.Context, string, string) error {
	return nil
}

type countingPayProvider struct {
	calls atomic.Int32
}

func (p *countingPayProvider) InitiatePayment(_ context.Context, req ports.PaymentInitiationRequest) (ports.PaymentInitiationResult, error) {
	p.calls.Add(1)
	return ports.PaymentInitiationResult{PaymentIntentID: "pi_" + req.OrderID}, nil
}

func (p *countingPayProvider) InitiateRefund(context.Context, ports.RefundRequest) error {
	return nil
}

// openTestPool connects to PostgreSQL using TEST_CHECKOUT_DB_URL or CHECKOUT_DB_URL,
// applies migrations/checkout/001_init.sql, and truncates tables for a clean test slate.
func openTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	dsn := os.Getenv("TEST_CHECKOUT_DB_URL")
	if dsn == "" {
		dsn = os.Getenv("CHECKOUT_DB_URL")
	}
	if dsn == "" {
		t.Skip("skipping Postgres integration test: TEST_CHECKOUT_DB_URL / CHECKOUT_DB_URL not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse pgxpool config: %v", err)
	}
	cfg.MaxConns = 8
	cfg.MinConns = 4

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
	migrationPath := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", "..", "..", "migrations", "checkout", "001_init.sql"))
	migrationSQL, err := os.ReadFile(migrationPath)
	if err != nil {
		t.Fatalf("read migration %s: %v", migrationPath, err)
	}
	if _, err := pool.Exec(ctx, string(migrationSQL)); err != nil {
		t.Fatalf("apply migration 001_init.sql: %v", err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE outbox_events, processed_webhooks, idempotency_keys, orders CASCADE`); err != nil {
		t.Fatalf("truncate tables: %v", err)
	}

	return pool
}

func TestRepository_50GoroutineIdempotencyAndOutbox(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, goleak.IgnoreTopFunction("github.com/jackc/pgx/v5/pgxpool.(*Pool).backgroundHealthCheck"))
	})

	pool := openTestPool(t)
	repo, err := postgres.NewRepository(pool)
	if err != nil {
		t.Fatalf("NewRepository() error: %v", err)
	}
	guard, err := application.NewIdempotencyGuard(repo, 24*time.Hour)
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error: %v", err)
	}

	resID := uuid.NewString()
	inv := stubInvClient{
		snap: domain.ReservationSnapshot{
			ReservationID: resID,
			UserID:        "user-pg-1",
			StoreID:       "store-1",
			ProductID:     "prod-1",
			Qty:           2,
			PriceCents:    99900,
			Status:        "HELD",
			ExpiresAt:     time.Now().UTC().Add(5 * time.Minute),
		},
	}
	pay := &countingPayProvider{}
	saga, err := application.NewSagaService(repo, inv, pay, uuidGen{}, utcClock{}, application.SagaConfig{})
	if err != nil {
		t.Fatalf("NewSagaService() error: %v", err)
	}

	const workers = 50
	reqBody := []byte(`{"reservation_id":"` + resID + `"}`)
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var okCount atomic.Int32
	var conflictCount atomic.Int32
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			ctx := correlation.WithContext(context.Background(), "corr-pg-50")
			resp, err := guard.Execute(ctx, "user-pg-1", "pg-idem-50", reqBody, func(c context.Context) (application.IdempotencyResponse, error) {
				out, err := saga.StartCheckout(c, "user-pg-1", resID, "pg-idem-50")
				if err != nil {
					return application.IdempotencyResponse{}, err
				}
				raw, _ := json.Marshal(out)
				return application.IdempotencyResponse{StatusCode: http.StatusOK, Body: raw}, nil
			})
			if err != nil {
				if errors.Is(err, domain.ErrIdempotencyInProgress) {
					conflictCount.Add(1)
					return
				}
				errs <- err
				return
			}
			if resp.StatusCode != http.StatusOK {
				errs <- errors.New("unexpected status")
				return
			}
			okCount.Add(1)
		}()
	}

	close(startCh)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("unexpected error: %v", err)
	}

	if err := saga.Drain(context.Background()); err != nil {
		t.Fatalf("saga.Drain() error: %v", err)
	}

	if pay.calls.Load() != 1 {
		t.Fatalf("expected exactly 1 payment initiation, got %d", pay.calls.Load())
	}

	var orderCount, outboxCount int
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM orders`).Scan(&orderCount); err != nil {
		t.Fatalf("count orders: %v", err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM outbox_events`).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox_events: %v", err)
	}
	if orderCount != 1 || outboxCount != 1 {
		t.Fatalf("expected 1 order and 1 outbox_event, got orders=%d outbox=%d", orderCount, outboxCount)
	}
	if okCount.Load()+conflictCount.Load() != workers {
		t.Fatalf("expected %d total responses, got ok=%d conflict=%d", workers, okCount.Load(), conflictCount.Load())
	}
}

func TestRepository_WebhookDeduplicationAndTimeout(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t, goleak.IgnoreTopFunction("github.com/jackc/pgx/v5/pgxpool.(*Pool).backgroundHealthCheck"))
	})

	pool := openTestPool(t)
	repo, err := postgres.NewRepository(pool)
	if err != nil {
		t.Fatalf("NewRepository() error: %v", err)
	}

	now := time.Now().UTC()
	ordID := uuid.NewString()
	resID := uuid.NewString()
	ord := domain.Order{
		ID:            ordID,
		ReservationID: resID,
		UserID:        "u-pg",
		StoreID:       "s-1",
		ProductID:     "p-1",
		Qty:           1,
		AmountCents:   99900,
		Status:        domain.StatusPaymentPending,
		CreatedAt:     now.Add(-10 * time.Minute),
		UpdatedAt:     now.Add(-10 * time.Minute),
	}
	if err := repo.CreateOrderWithOutbox(context.Background(), ord, ports.OutboxMessage{
		ID: uuid.NewString(), Topic: "checkout.events", PartitionKey: "p-1", EventType: "OrderCreated", Payload: []byte(`{}`), Headers: []byte(`{}`),
	}); err != nil {
		t.Fatalf("CreateOrderWithOutbox() error: %v", err)
	}

	// 1. Succeeded webhook transitions to CONFIRMED and deduplicates repeat
	res, err := repo.ProcessSucceededWebhook(context.Background(), ports.SucceededWebhookParams{
		WebhookID:        "wh-pg-1",
		OrderID:          ordID,
		PaymentID:        "pi-pg-1",
		Now:              now,
		ConfirmInventory: func(context.Context, domain.Order) error { return nil },
		BuildConfirmedMsg: func(o domain.Order) (ports.OutboxMessage, error) {
			return ports.OutboxMessage{ID: uuid.NewString(), Topic: "checkout.events", PartitionKey: o.ProductID, EventType: "OrderConfirmed", Payload: []byte(`{}`), Headers: []byte(`{}`)}, nil
		},
		BuildCancelledMsg: func(o domain.Order, _ string) (ports.OutboxMessage, error) {
			return ports.OutboxMessage{}, nil
		},
	})
	if err != nil || res.Duplicate || res.Order.Status != domain.StatusConfirmed {
		t.Fatalf("unexpected first ProcessSucceededWebhook: res=%+v err=%v", res, err)
	}

	dupRes, err := repo.ProcessSucceededWebhook(context.Background(), ports.SucceededWebhookParams{
		WebhookID: "wh-pg-1",
		OrderID:   ordID,
	})
	if err != nil || !dupRes.Duplicate {
		t.Fatalf("expected Duplicate=true on repeat webhook, got res=%+v err=%v", dupRes, err)
	}

	// 2. Stale PAYMENT_PENDING order is returned by ListTimedOutPaymentPendingOrders and failed
	staleID := uuid.NewString()
	if err := repo.CreateOrderWithOutbox(context.Background(), domain.Order{
		ID: staleID, ReservationID: uuid.NewString(), UserID: "u-stale", StoreID: "s-1", ProductID: "p-1", Qty: 1, AmountCents: 99900,
		Status: domain.StatusPaymentPending, CreatedAt: now.Add(-10 * time.Minute), UpdatedAt: now.Add(-10 * time.Minute),
	}, ports.OutboxMessage{
		ID: uuid.NewString(), Topic: "checkout.events", PartitionKey: "p-1", EventType: "OrderCreated", Payload: []byte(`{}`), Headers: []byte(`{}`),
	}); err != nil {
		t.Fatalf("CreateOrderWithOutbox(stale) error: %v", err)
	}

	list, err := repo.ListTimedOutPaymentPendingOrders(context.Background(), now.Add(-5*time.Minute), 10)
	if err != nil || len(list) != 1 || list[0].ID != staleID {
		t.Fatalf("expected [staleID], got %+v err=%v", list, err)
	}
	transitioned, err := repo.FailTimedOutOrder(context.Background(), ports.TimeoutFailParams{
		OrderID: staleID,
		Reason:  "payment_timeout",
		Now:     now,
		BuildOutbox: func(o domain.Order) (ports.OutboxMessage, error) {
			return ports.OutboxMessage{ID: uuid.NewString(), Topic: "checkout.events", PartitionKey: o.ProductID, EventType: "OrderCancelled", Payload: []byte(`{}`), Headers: []byte(`{}`)}, nil
		},
	})
	if err != nil || !transitioned {
		t.Fatalf("FailTimedOutOrder() = %v, %v", transitioned, err)
	}
}
