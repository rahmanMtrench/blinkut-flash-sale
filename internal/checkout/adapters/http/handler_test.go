package httpadapter_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

type seqIDGen struct{ seq atomic.Uint64 }

func (g *seqIDGen) NewID() string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", g.seq.Add(1))
}

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

type memCheckoutRepo struct {
	mu     sync.Mutex
	orders map[string]domain.Order
	byRes  map[string]string
	idem   map[string]domain.IdempotencyRecord
}

func newMemCheckoutRepo() *memCheckoutRepo {
	return &memCheckoutRepo{
		orders: make(map[string]domain.Order),
		byRes:  make(map[string]string),
		idem:   make(map[string]domain.IdempotencyRecord),
	}
}

func (r *memCheckoutRepo) CreateOrderWithOutbox(_ context.Context, order domain.Order, _ ports.OutboxMessage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.byRes[order.ReservationID]; exists {
		return domain.ErrOrderAlreadyExists
	}
	r.orders[order.ID] = order
	r.byRes[order.ReservationID] = order.ID
	return nil
}

func (r *memCheckoutRepo) GetOrder(_ context.Context, orderID string) (domain.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ord, ok := r.orders[orderID]
	if !ok {
		return domain.Order{}, domain.ErrOrderNotFound
	}
	return ord, nil
}

func (r *memCheckoutRepo) UpdatePaymentIntent(_ context.Context, orderID, paymentIntentID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	ord, ok := r.orders[orderID]
	if !ok {
		return domain.ErrOrderNotFound
	}
	ord.PaymentIntentID = paymentIntentID
	r.orders[orderID] = ord
	return nil
}

func (r *memCheckoutRepo) ProcessSucceededWebhook(context.Context, ports.SucceededWebhookParams) (ports.SucceededWebhookResult, error) {
	return ports.SucceededWebhookResult{}, nil
}

func (r *memCheckoutRepo) BeginFailedWebhookCompensation(context.Context, ports.FailedWebhookParams) (ports.CompensationJob, bool, error) {
	return ports.CompensationJob{}, false, nil
}

func (r *memCheckoutRepo) FinalizeCompensation(context.Context, ports.FinalizeCompensationParams) error {
	return nil
}

func (r *memCheckoutRepo) ListTimedOutPaymentPendingOrders(context.Context, time.Time, int) ([]domain.Order, error) {
	return nil, nil
}

func (r *memCheckoutRepo) FailTimedOutOrder(context.Context, ports.TimeoutFailParams) (bool, error) {
	return false, nil
}

func (r *memCheckoutRepo) Acquire(_ context.Context, key, requestHash string, ttl time.Duration) (bool, domain.IdempotencyRecord, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec, ok := r.idem[key]; ok {
		return false, rec, nil
	}
	now := time.Now().UTC()
	rec := domain.IdempotencyRecord{
		Key:         key,
		RequestHash: requestHash,
		Status:      domain.IdempotencyInProgress,
		CreatedAt:   now,
		ExpiresAt:   now.Add(ttl),
	}
	r.idem[key] = rec
	return true, rec, nil
}

func (r *memCheckoutRepo) Complete(_ context.Context, key string, statusCode int, responseBody []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.idem[key]
	rec.Status = domain.IdempotencyCompleted
	rec.ResponseStatus = statusCode
	rec.ResponseBody = append([]byte(nil), responseBody...)
	r.idem[key] = rec
	return nil
}

func (r *memCheckoutRepo) Release(_ context.Context, key string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec, ok := r.idem[key]; ok && rec.Status == domain.IdempotencyInProgress {
		delete(r.idem, key)
	}
	return nil
}

type mockInvClient struct {
	delay time.Duration
	snaps map[string]domain.ReservationSnapshot
}

func (c *mockInvClient) GetReservation(_ context.Context, id string) (domain.ReservationSnapshot, error) {
	if c.delay > 0 {
		time.Sleep(c.delay)
	}
	s, ok := c.snaps[id]
	if !ok {
		return domain.ReservationSnapshot{}, domain.ErrReservationNotFound
	}
	return s, nil
}

func (c *mockInvClient) ConfirmReservation(context.Context, string, string) error {
	return nil
}

func (c *mockInvClient) ReleaseReservation(context.Context, string, string) error {
	return nil
}

type mockPayProvider struct {
	calls atomic.Int32
}

func (p *mockPayProvider) InitiatePayment(_ context.Context, req ports.PaymentInitiationRequest) (ports.PaymentInitiationResult, error) {
	p.calls.Add(1)
	return ports.PaymentInitiationResult{PaymentIntentID: "pi_" + req.OrderID}, nil
}

func (p *mockPayProvider) InitiateRefund(context.Context, ports.RefundRequest) error {
	return nil
}

func setupCheckoutRouter(t *testing.T, invDelay time.Duration) (http.Handler, *auth.JWTManager, *memCheckoutRepo, *mockPayProvider, *application.SagaService) {
	t.Helper()
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	repo := newMemCheckoutRepo()
	inv := &mockInvClient{
		delay: invDelay,
		snaps: map[string]domain.ReservationSnapshot{
			"res-1": {
				ReservationID: "res-1",
				UserID:        "user-1",
				StoreID:       "store-1",
				ProductID:     "prod-1",
				Qty:           2,
				Status:        "HELD",
				ExpiresAt:     now.Add(5 * time.Minute),
			},
			"res-2": {
				ReservationID: "res-2",
				UserID:        "user-1",
				StoreID:       "store-1",
				ProductID:     "prod-2",
				Qty:           1,
				Status:        "HELD",
				ExpiresAt:     now.Add(5 * time.Minute),
			},
		},
	}
	pay := &mockPayProvider{}
	guard, err := application.NewIdempotencyGuard(repo, 24*time.Hour)
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error: %v", err)
	}
	saga, err := application.NewSagaService(repo, inv, pay, &seqIDGen{}, fixedClock{now: now}, application.SagaConfig{
		Logger: logger.New("checkout", slog.LevelError, io.Discard),
	})
	if err != nil {
		t.Fatalf("NewSagaService() error: %v", err)
	}
	t.Cleanup(func() { _ = saga.Drain(context.Background()) })

	jwtMgr := auth.NewJWTManager([]byte("test-jwt-secret"))
	intAuth := auth.NewInternalAuth([]byte("test-internal-secret"), 5*time.Minute)
	red := metrics.NewRED("checkout", prometheus.NewRegistry())

	router := httpadapter.NewRouter(httpadapter.RouterConfig{
		Saga:           saga,
		Guard:          guard,
		JWTManager:     jwtMgr,
		InternalAuth:   intAuth,
		ReadinessCheck: func(context.Context) error { return nil },
		Logger:         logger.New("checkout", slog.LevelError, io.Discard),
		RED:            red,
	})
	return router, jwtMgr, repo, pay, saga
}

func TestRouter_CheckoutIdempotencyAndGetOrder(t *testing.T) {
	t.Parallel()

	router, jwtMgr, _, pay, saga := setupCheckoutRouter(t, 0)
	tokUser1, _ := jwtMgr.Sign("user-1", time.Hour)
	tokUser2, _ := jwtMgr.Sign("user-2", time.Hour)

	// 1. Missing Idempotency-Key -> 400 Bad Request
	req := httptest.NewRequest(http.MethodPost, "/api/checkout", strings.NewReader(`{"reservation_id":"res-1"}`))
	req.Header.Set(auth.HeaderAuthorization, "Bearer "+tokUser1)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing Idempotency-Key status = %d, want 400", rec.Code)
	}

	// 2. Valid POST /api/checkout -> 200 OK with PAYMENT_PENDING
	req = httptest.NewRequest(http.MethodPost, "/api/checkout", strings.NewReader(`{"reservation_id":"res-1"}`))
	req.Header.Set(auth.HeaderAuthorization, "Bearer "+tokUser1)
	req.Header.Set("Idempotency-Key", "idem-http-1")
	req.Header.Set(correlation.HeaderXCorrelationID, "corr-http-checkout")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/checkout status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(correlation.HeaderXCorrelationID) != "corr-http-checkout" {
		t.Fatalf("expected echoed X-Correlation-ID")
	}
	var checkoutResp domain.CheckoutResult
	if err := json.NewDecoder(rec.Body).Decode(&checkoutResp); err != nil {
		t.Fatalf("decode checkout response: %v", err)
	}
	if checkoutResp.ID == "" || checkoutResp.ReservationID != "res-1" || checkoutResp.Status != domain.StatusPaymentPending {
		t.Fatalf("unexpected checkout response: %+v", checkoutResp)
	}

	// 3. Same Idempotency-Key + different body -> 422 Unprocessable Entity
	req = httptest.NewRequest(http.MethodPost, "/api/checkout", strings.NewReader(`{"reservation_id":"res-2"}`))
	req.Header.Set(auth.HeaderAuthorization, "Bearer "+tokUser1)
	req.Header.Set("Idempotency-Key", "idem-http-1")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("payload mismatch status = %d, want 422", rec.Code)
	}

	// 4. GET /api/orders/{id} -> 200 for owner, 403 for non-owner, 404 for unknown
	req = httptest.NewRequest(http.MethodGet, "/api/orders/"+checkoutResp.ID, nil)
	req.Header.Set(auth.HeaderAuthorization, "Bearer "+tokUser1)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"PAYMENT_PENDING"`) {
		t.Fatalf("GET /api/orders/{id} status=%d body=%s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/api/orders/"+checkoutResp.ID, nil)
	req.Header.Set(auth.HeaderAuthorization, "Bearer "+tokUser2)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-owner GET /api/orders/{id} status=%d, want 403", rec.Code)
	}

	_ = saga.Drain(context.Background())
	if pay.calls.Load() != 1 {
		t.Fatalf("expected 1 payment initiation, got %d", pay.calls.Load())
	}
}

func TestRouter_50ConcurrentHTTPCheckouts(t *testing.T) {
	t.Parallel()

	router, jwtMgr, repo, pay, saga := setupCheckoutRouter(t, 25*time.Millisecond)
	tok, _ := jwtMgr.Sign("user-1", time.Hour)

	const workers = 50
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var okCount, conflictCount atomic.Int32
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			req := httptest.NewRequest(http.MethodPost, "/api/checkout", strings.NewReader(`{"reservation_id":"res-1"}`))
			req.Header.Set(auth.HeaderAuthorization, "Bearer "+tok)
			req.Header.Set("Idempotency-Key", "idem-http-50")
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			switch rec.Code {
			case http.StatusOK:
				okCount.Add(1)
			case http.StatusConflict:
				if rec.Header().Get("Retry-After") != "1" {
					errs <- errors.New("missing Retry-After: 1 on 409 conflict")
					return
				}
				conflictCount.Add(1)
			default:
				errs <- fmt.Errorf("unexpected status %d: %s", rec.Code, rec.Body.String())
			}
		}()
	}

	close(startCh)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent HTTP error: %v", err)
	}
	if err := saga.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() error: %v", err)
	}
	if len(repo.orders) != 1 {
		t.Fatalf("expected exactly 1 order in repo, got %d", len(repo.orders))
	}
	if pay.calls.Load() != 1 {
		t.Fatalf("expected exactly 1 payment initiation, got %d", pay.calls.Load())
	}
	if okCount.Load()+conflictCount.Load() != workers || conflictCount.Load() == 0 {
		t.Fatalf("unexpected status distribution: ok=%d conflict=%d", okCount.Load(), conflictCount.Load())
	}
}
