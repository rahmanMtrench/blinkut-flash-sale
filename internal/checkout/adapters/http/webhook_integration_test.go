package httpadapter_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/clients"
	checkouthttp "github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/payment"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	invhttp "github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/adapters/http"
	invapp "github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/application"
	invdomain "github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	invports "github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
	"go.uber.org/goleak"
)

// e2eInvRepo implements invports.InventoryRepository in memory with mutable clock support
// for testing TTL expiry vs late-payment webhook races end-to-end over real HTTP.
type e2eInvRepo struct {
	mu           sync.Mutex
	items        map[string]*invdomain.InventoryItem
	reservations map[string]*invdomain.Reservation
}

func newE2EInvRepo() *e2eInvRepo {
	return &e2eInvRepo{
		items:        make(map[string]*invdomain.InventoryItem),
		reservations: make(map[string]*invdomain.Reservation),
	}
}

func (r *e2eInvRepo) Seed(_ context.Context, p invports.SeedParams) (invports.SeedResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items[p.StoreID+":"+p.ProductID] = &invdomain.InventoryItem{
		StoreID: p.StoreID, ProductID: p.ProductID, TotalStock: p.Stock, AvailableStock: p.Stock, Version: 1,
	}
	return invports.SeedResult{StoreID: p.StoreID, ProductID: p.ProductID, TotalStock: p.Stock, AvailableStock: p.Stock}, nil
}

func (r *e2eInvRepo) Reserve(_ context.Context, p invports.ReserveParams) (invdomain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	item := r.items[p.StoreID+":"+p.ProductID]
	if item == nil || item.AvailableStock < p.Qty {
		return invdomain.Reservation{}, invdomain.ErrOutOfStock
	}
	item.AvailableStock -= p.Qty
	item.ReservedStock += p.Qty
	res := invdomain.Reservation{
		ID: p.ReservationID, StoreID: p.StoreID, ProductID: p.ProductID, UserID: p.UserID,
		Qty: p.Qty, Status: invdomain.StatusHeld, ExpiresAt: p.ExpiresAt, CreatedAt: p.Now, UpdatedAt: p.Now,
	}
	r.reservations[res.ID] = &res
	return res, nil
}

func (r *e2eInvRepo) Confirm(_ context.Context, p invports.ConfirmParams) (invdomain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.reservations[p.ReservationID]
	if !ok {
		return invdomain.Reservation{}, invdomain.ErrReservationNotFound
	}
	noop, err := res.CanConfirm(p.Now)
	if err != nil {
		return invdomain.Reservation{}, err
	}
	if noop {
		return *res, nil
	}
	res.Status = invdomain.StatusConfirmed
	r.items[res.StoreID+":"+res.ProductID].ReservedStock -= res.Qty
	return *res, nil
}

func (r *e2eInvRepo) Release(_ context.Context, p invports.ReleaseParams) (invdomain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.reservations[p.ReservationID]
	if !ok {
		return invdomain.Reservation{}, invdomain.ErrReservationNotFound
	}
	noop, err := res.CanRelease()
	if err != nil {
		return invdomain.Reservation{}, err
	}
	if noop {
		return *res, nil
	}
	res.Status = invdomain.StatusReleased
	item := r.items[res.StoreID+":"+res.ProductID]
	item.AvailableStock += res.Qty
	item.ReservedStock -= res.Qty
	return *res, nil
}

func (r *e2eInvRepo) GetReservation(_ context.Context, id string) (invdomain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.reservations[id]
	if !ok {
		return invdomain.Reservation{}, invdomain.ErrReservationNotFound
	}
	return *res, nil
}

// e2eCheckoutRepo extends memCheckoutRepo with transactional webhook & compensation support.
type e2eCheckoutRepo struct {
	*memCheckoutRepo
	webhooks map[string]struct{}
}

func newE2ECheckoutRepo() *e2eCheckoutRepo {
	return &e2eCheckoutRepo{
		memCheckoutRepo: newMemCheckoutRepo(),
		webhooks:        make(map[string]struct{}),
	}
}

func (r *e2eCheckoutRepo) ProcessSucceededWebhook(ctx context.Context, p ports.SucceededWebhookParams) (ports.SucceededWebhookResult, error) {
	r.mu.Lock()
	if _, dup := r.webhooks[p.WebhookID]; dup {
		r.mu.Unlock()
		return ports.SucceededWebhookResult{Duplicate: true}, nil
	}
	ord, ok := r.orders[p.OrderID]
	if !ok {
		r.mu.Unlock()
		return ports.SucceededWebhookResult{}, domain.ErrOrderNotFound
	}
	if ord.Status == domain.StatusConfirmed {
		r.webhooks[p.WebhookID] = struct{}{}
		r.mu.Unlock()
		return ports.SucceededWebhookResult{AlreadyConfirmed: true, Order: ord}, nil
	}
	r.mu.Unlock()

	err := p.ConfirmInventory(ctx, ord)

	r.mu.Lock()
	defer r.mu.Unlock()
	ord = r.orders[p.OrderID]
	if err != nil {
		if err == domain.ErrReservationExpired || err == domain.ErrReservationReleased {
			ord.Status = domain.StatusCancelled
			ord.FailureReason = "reservation_expired_refunded"
			r.orders[p.OrderID] = ord
			r.webhooks[p.WebhookID] = struct{}{}
			return ports.SucceededWebhookResult{ExpiredAndRefund: true, Order: ord}, nil
		}
		return ports.SucceededWebhookResult{}, err
	}
	ord.Status = domain.StatusConfirmed
	r.orders[p.OrderID] = ord
	r.webhooks[p.WebhookID] = struct{}{}
	return ports.SucceededWebhookResult{Order: ord}, nil
}

func (r *e2eCheckoutRepo) BeginFailedWebhookCompensation(_ context.Context, p ports.FailedWebhookParams) (ports.CompensationJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.webhooks[p.WebhookID]; dup {
		return ports.CompensationJob{}, false, nil
	}
	ord, ok := r.orders[p.OrderID]
	if !ok {
		return ports.CompensationJob{}, false, domain.ErrOrderNotFound
	}
	r.webhooks[p.WebhookID] = struct{}{}
	ord.Status = domain.StatusCompensating
	ord.FailureReason = p.Reason
	r.orders[p.OrderID] = ord
	return ports.CompensationJob{
		OrderID: ord.ID, ReservationID: ord.ReservationID, UserID: ord.UserID, StoreID: ord.StoreID, ProductID: ord.ProductID, Reason: p.Reason,
	}, true, nil
}

func (r *e2eCheckoutRepo) FinalizeCompensation(_ context.Context, p ports.FinalizeCompensationParams) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	ord := r.orders[p.OrderID]
	ord.Status = p.TargetStatus
	ord.FailureReason = p.Reason
	r.orders[p.OrderID] = ord
	return nil
}

type e2eUUID struct{}

func (e2eUUID) NewID() string { return uuid.NewString() }

type mutableClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *mutableClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *mutableClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestE2E_CheckoutWebhookIntegrationSuite(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	clock := &mutableClock{now: time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)}
	jwtMgr := auth.NewJWTManager([]byte("e2e-jwt-secret"))
	intAuth := auth.NewInternalAuth([]byte("e2e-internal-secret"), 5*time.Minute)
	whAuth := auth.NewWebhookAuth(auth.DefaultWebhookSecret, 5*time.Minute)
	log := logger.New("e2e", slog.LevelError, io.Discard)

	// 1. Live Inventory HTTP server
	invRepo := newE2EInvRepo()
	invSvc, _ := invapp.NewService(invRepo, e2eUUID{}, clock)
	invRouter := invhttp.NewRouter(invhttp.RouterConfig{
		Service: invSvc, JWTManager: jwtMgr, InternalAuth: intAuth, ReservationTTL: 1 * time.Minute, Logger: log,
	})
	invSrv := httptest.NewServer(invRouter)
	t.Cleanup(invSrv.Close)

	// Seed 2 units at store-1/prod-1
	if err := invSvc.Seed(context.Background(), "store-1", "prod-1", 2); err != nil {
		t.Fatalf("Seed() error: %v", err)
	}

	// 2. Live Checkout HTTP server wired to Inventory HTTP server
	chkRepo := newE2ECheckoutRepo()
	invClient := clients.NewInventoryClient(invSrv.URL, intAuth, 2*time.Second)
	payProvider := payment.NewMockProvider(payment.MockConfig{AutoWebhook: false, Logger: log})
	payCtx, cancelPay := context.WithCancel(context.Background())
	payProvider.Start(payCtx)

	guard, _ := application.NewIdempotencyGuard(chkRepo, 24*time.Hour)
	saga, _ := application.NewSagaService(chkRepo, invClient, payProvider, e2eUUID{}, clock, application.SagaConfig{Logger: log})
	whProc, _ := application.NewWebhookProcessor(chkRepo, invClient, payProvider, e2eUUID{}, clock, application.WebhookConfig{
		CompBaseBackoff: 5 * time.Millisecond,
		Logger:          log,
	})
	whProc.Start(payCtx)

	chkRouter := checkouthttp.NewRouter(checkouthttp.RouterConfig{
		Saga:          saga,
		Guard:         guard,
		Webhook:       whProc,
		WebhookSecret: auth.DefaultWebhookSecret,
		JWTManager:    jwtMgr,
		InternalAuth:  intAuth,
		Logger:        log,
		RED:           metrics.NewRED("checkout", prometheus.NewRegistry()),
	})
	t.Cleanup(func() {
		cancelPay()
		_ = saga.Drain(context.Background())
		_ = whProc.Drain(context.Background())
		_ = payProvider.Close(context.Background())
	})

	tok, _ := jwtMgr.Sign("user-e2e", time.Hour)

	reserve := func(qty int) string {
		req := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", strings.NewReader(`{"store_id":"store-1","product_id":"prod-1","qty":1}`))
		req.Header.Set(auth.HeaderAuthorization, "Bearer "+tok)
		rec := httptest.NewRecorder()
		invRouter.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("reserve failed: %d %s", rec.Code, rec.Body.String())
		}
		var out struct {
			ReservationID string `json:"reservation_id"`
		}
		_ = json.NewDecoder(rec.Body).Decode(&out)
		return out.ReservationID
	}

	checkout := func(resID, idemKey string) string {
		req := httptest.NewRequest(http.MethodPost, "/api/checkout", strings.NewReader(`{"reservation_id":"`+resID+`"}`))
		req.Header.Set(auth.HeaderAuthorization, "Bearer "+tok)
		req.Header.Set("Idempotency-Key", idemKey)
		rec := httptest.NewRecorder()
		chkRouter.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("checkout failed: %d %s", rec.Code, rec.Body.String())
		}
		var out domain.CheckoutResult
		_ = json.NewDecoder(rec.Body).Decode(&out)
		return out.ID
	}

	sendWebhook := func(rawBody string, sig string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/payments/webhook", strings.NewReader(rawBody))
		if sig != "" {
			req.Header.Set(auth.HeaderXSignature, sig)
		}
		rec := httptest.NewRecorder()
		chkRouter.ServeHTTP(rec, req)
		return rec
	}

	// Scenario 1 + 2 + 3: Reserve -> Checkout -> Flexible Signed Webhook (no webhook_id) -> Duplicate -> CONFIRMED
	res1 := reserve(1)
	ord1 := checkout(res1, "idem-e2e-1")

	flexPayload := `{"orderId":"` + ord1 + `","event":"payment.succeeded"}`
	// Scenario 4: Invalid HMAC signature -> 401
	if rec := sendWebhook(flexPayload, "t=123,v1=deadbeef"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on invalid signature, got %d", rec.Code)
	}

	sig1 := whAuth.Sign(time.Now().UTC(), []byte(flexPayload))
	if rec := sendWebhook(flexPayload, sig1); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on flexible webhook, got %d %s", rec.Code, rec.Body.String())
	}
	// Duplicate delivery -> 200 OK idempotent
	if rec := sendWebhook(flexPayload, sig1); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on duplicate webhook, got %d", rec.Code)
	}

	// Verify GET /api/orders/:id returns CONFIRMED and Inventory reservation is CONFIRMED
	getReq := httptest.NewRequest(http.MethodGet, "/api/orders/"+ord1, nil)
	getReq.Header.Set(auth.HeaderAuthorization, "Bearer "+tok)
	getRec := httptest.NewRecorder()
	chkRouter.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK || !strings.Contains(getRec.Body.String(), `"CONFIRMED"`) {
		t.Fatalf("expected CONFIRMED order, got %d %s", getRec.Code, getRec.Body.String())
	}
	invRes1, _ := invRepo.GetReservation(context.Background(), res1)
	if invRes1.Status != invdomain.StatusConfirmed {
		t.Fatalf("expected inventory reservation CONFIRMED, got %s", invRes1.Status)
	}

	// Scenario 5: Payment failure webhook -> Inventory reservation released and stock restored
	res2 := reserve(1)
	ord2 := checkout(res2, "idem-e2e-2")
	failPayload := `{"webhook_id":"wh-fail-2","order_id":"` + ord2 + `","status":"failed","reason":"card_declined"}`
	sig2 := whAuth.Sign(time.Now().UTC(), []byte(failPayload))
	if rec := sendWebhook(failPayload, sig2); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on failed webhook, got %d", rec.Code)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		r2, _ := invRepo.GetReservation(context.Background(), res2)
		if r2.Status == invdomain.StatusReleased {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	r2, _ := invRepo.GetReservation(context.Background(), res2)
	if r2.Status != invdomain.StatusReleased {
		t.Fatalf("expected inventory reservation RELEASED after payment failure, got %s", r2.Status)
	}

	// Scenario 6: Late payment arriving after reservation TTL expiry -> Order CANCELLED + refunded, zero oversell
	res3 := reserve(1)
	ord3 := checkout(res3, "idem-e2e-3")
	clock.Advance(2 * time.Minute) // Expire res3 past 1m TTL!

	latePayload := `{"webhook_id":"wh-late-3","order_id":"` + ord3 + `","status":"succeeded"}`
	sig3 := whAuth.Sign(time.Now().UTC(), []byte(latePayload))
	if rec := sendWebhook(latePayload, sig3); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on late webhook, got %d %s", rec.Code, rec.Body.String())
	}

	getReq3 := httptest.NewRequest(http.MethodGet, "/api/orders/"+ord3, nil)
	getReq3.Header.Set(auth.HeaderAuthorization, "Bearer "+tok)
	getRec3 := httptest.NewRecorder()
	chkRouter.ServeHTTP(getRec3, getReq3)
	if getRec3.Code != http.StatusOK || !strings.Contains(getRec3.Body.String(), `"CANCELLED"`) || !strings.Contains(getRec3.Body.String(), `"reservation_expired_refunded"`) {
		t.Fatalf("expected CANCELLED/reservation_expired_refunded, got %d %s", getRec3.Code, getRec3.Body.String())
	}
	if payProvider.RefundCount() != 1 {
		t.Fatalf("expected 1 mock refund enqueued, got %d", payProvider.RefundCount())
	}
}
