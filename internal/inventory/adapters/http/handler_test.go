package httpadapter_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

type seqIDGen struct{ seq atomic.Uint64 }

func (g *seqIDGen) NewID() string {
	return "00000000-0000-4000-8000-" + pad12(g.seq.Add(1))
}

func pad12(n uint64) string {
	s := make([]byte, 12)
	for i := 11; i >= 0; i-- {
		s[i] = byte('0' + n%10)
		n /= 10
	}
	return string(s)
}

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

type mockRepo struct {
	mu           sync.Mutex
	items        map[string]*domain.InventoryItem
	reservations map[string]*domain.Reservation
}

func newMockRepo() *mockRepo {
	return &mockRepo{
		items:        make(map[string]*domain.InventoryItem),
		reservations: make(map[string]*domain.Reservation),
	}
}

func (r *mockRepo) Seed(_ context.Context, p ports.SeedParams) (ports.SeedResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k := p.StoreID + ":" + p.ProductID
	r.items[k] = &domain.InventoryItem{
		StoreID:        p.StoreID,
		ProductID:      p.ProductID,
		TotalStock:     p.Stock,
		AvailableStock: p.Stock,
		Version:        1,
	}
	return ports.SeedResult{StoreID: p.StoreID, ProductID: p.ProductID, TotalStock: p.Stock, AvailableStock: p.Stock, Version: 1}, nil
}

func (r *mockRepo) Reserve(_ context.Context, p ports.ReserveParams) (domain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	item, ok := r.items[p.StoreID+":"+p.ProductID]
	if !ok || item.AvailableStock < p.Qty {
		return domain.Reservation{}, domain.ErrOutOfStock
	}
	item.AvailableStock -= p.Qty
	item.ReservedStock += p.Qty
	res := domain.Reservation{
		ID:        p.ReservationID,
		StoreID:   p.StoreID,
		ProductID: p.ProductID,
		UserID:    p.UserID,
		Qty:       p.Qty,
		Status:    domain.StatusHeld,
		ExpiresAt: p.ExpiresAt,
		CreatedAt: p.Now,
		UpdatedAt: p.Now,
	}
	r.reservations[res.ID] = &res
	return res, nil
}

func (r *mockRepo) Confirm(_ context.Context, p ports.ConfirmParams) (domain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.reservations[p.ReservationID]
	if !ok {
		return domain.Reservation{}, domain.ErrReservationNotFound
	}
	noop, err := res.CanConfirm(p.Now)
	if err != nil {
		return domain.Reservation{}, err
	}
	if noop {
		return *res, nil
	}
	res.Status = domain.StatusConfirmed
	item := r.items[res.StoreID+":"+res.ProductID]
	item.ReservedStock -= res.Qty
	return *res, nil
}

func (r *mockRepo) Release(_ context.Context, p ports.ReleaseParams) (domain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.reservations[p.ReservationID]
	if !ok {
		return domain.Reservation{}, domain.ErrReservationNotFound
	}
	noop, err := res.CanRelease()
	if err != nil {
		return domain.Reservation{}, err
	}
	if noop {
		return *res, nil
	}
	res.Status = domain.StatusReleased
	item := r.items[res.StoreID+":"+res.ProductID]
	item.AvailableStock += res.Qty
	item.ReservedStock -= res.Qty
	return *res, nil
}

func (r *mockRepo) GetReservation(_ context.Context, id string) (domain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.reservations[id]
	if !ok {
		return domain.Reservation{}, domain.ErrReservationNotFound
	}
	return *res, nil
}

func setupTestRouter(t *testing.T, readyErr error) (http.Handler, *auth.JWTManager, *auth.InternalAuth) {
	t.Helper()
	repo := newMockRepo()
	now := time.Now().UTC()
	svc, err := application.NewService(repo, &seqIDGen{}, fixedClock{now: now})
	if err != nil {
		t.Fatalf("NewService() error: %v", err)
	}
	jwtMgr := auth.NewJWTManager([]byte("test-jwt-secret"))
	intAuth := auth.NewInternalAuth([]byte("test-internal-secret"), 5*time.Minute)
	reg := prometheus.NewRegistry()
	red := metrics.NewRED("inventory", reg)

	router := httpadapter.NewRouter(httpadapter.RouterConfig{
		Service:      svc,
		JWTManager:   jwtMgr,
		InternalAuth: intAuth,
		ReadinessCheck: func(context.Context) error {
			return readyErr
		},
		ReservationTTL: 5 * time.Minute,
		Logger:         logger.New("inventory", slog.LevelError, io.Discard),
		RED:            red,
	})
	return router, jwtMgr, intAuth
}

// TestRouter_HealthReadyAndMetrics verifies /healthz, /readyz (200 and 503), and /metrics.
func TestRouter_HealthReadyAndMetrics(t *testing.T) {
	t.Parallel()

	routerOK, _, _ := setupTestRouter(t, nil)

	rec := httptest.NewRecorder()
	routerOK.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200", rec.Code)
	}

	rec = httptest.NewRecorder()
	routerOK.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want 200", rec.Code)
	}

	rec = httptest.NewRecorder()
	routerOK.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "http_requests_total") {
		t.Fatalf("GET /metrics failed: status=%d", rec.Code)
	}

	routerDown, _, _ := setupTestRouter(t, errors.New("db down"))
	rec = httptest.NewRecorder()
	routerDown.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz when unhealthy = %d, want 503", rec.Code)
	}
}

// TestRouter_EndToEndCartAndInternalFlows verifies auth enforcement, /internal/seed,
// /api/cart/reserve (200 & 409 out_of_stock), /internal/reservations/:id, confirm, and release.
func TestRouter_EndToEndCartAndInternalFlows(t *testing.T) {
	t.Parallel()

	router, jwtMgr, intAuth := setupTestRouter(t, nil)
	internalHdr := intAuth.Sign("gateway", time.Now())
	userTok, err := jwtMgr.Sign("user-42", time.Hour)
	if err != nil {
		t.Fatalf("Sign() error: %v", err)
	}

	// 1. /internal/seed rejects unauthenticated calls
	req := httptest.NewRequest(http.MethodPost, "/internal/seed", strings.NewReader(`{"store_id":"s1","product_id":"p1","stock":2}`))
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /internal/seed status = %d, want 401", rec.Code)
	}

	// 2. /internal/seed succeeds with X-Internal-Auth
	req = httptest.NewRequest(http.MethodPost, "/internal/seed", strings.NewReader(`{"store_id":"s1","product_id":"p1","stock":2}`))
	req.Header.Set(auth.HeaderXInternalAuth, internalHdr)
	req.Header.Set(correlation.HeaderXCorrelationID, "corr-http-1")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/internal/seed status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(correlation.HeaderXCorrelationID) != "corr-http-1" {
		t.Fatalf("expected echoed X-Correlation-ID")
	}

	// 3. /api/cart/reserve rejects missing auth
	req = httptest.NewRequest(http.MethodPost, "/api/cart/reserve", strings.NewReader(`{"store_id":"s1","product_id":"p1","qty":2}`))
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /api/cart/reserve status = %d, want 401", rec.Code)
	}

	// 4. /api/cart/reserve succeeds with Bearer JWT
	req = httptest.NewRequest(http.MethodPost, "/api/cart/reserve", strings.NewReader(`{"store_id":"s1","product_id":"p1","qty":2}`))
	req.Header.Set(auth.HeaderAuthorization, "Bearer "+userTok)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/cart/reserve status = %d, body=%s", rec.Code, rec.Body.String())
	}
	var reserveResp struct {
		ReservationID string `json:"reservation_id"`
		Status        string `json:"status"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&reserveResp); err != nil {
		t.Fatalf("decode reserve response: %v", err)
	}
	if reserveResp.ReservationID == "" || reserveResp.Status != "HELD" {
		t.Fatalf("unexpected reserve response: %+v", reserveResp)
	}

	// 5. Next reserve returns 409 {"error":"out_of_stock"}
	req = httptest.NewRequest(http.MethodPost, "/api/cart/reserve", strings.NewReader(`{"store_id":"s1","product_id":"p1","qty":1}`))
	req.Header.Set(auth.HeaderAuthorization, "Bearer "+userTok)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), `"out_of_stock"`) {
		t.Fatalf("expected 409 out_of_stock, got status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 6. GET /internal/reservations/:id
	req = httptest.NewRequest(http.MethodGet, "/internal/reservations/"+reserveResp.ReservationID, nil)
	req.Header.Set(auth.HeaderXInternalAuth, internalHdr)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"user_id":"user-42"`) {
		t.Fatalf("GET /internal/reservations/:id status = %d, body=%s", rec.Code, rec.Body.String())
	}

	// 7. POST /internal/reservations/:id/release restores stock, then /api/cart/reserve succeeds again
	req = httptest.NewRequest(http.MethodPost, "/internal/reservations/"+reserveResp.ReservationID+"/release", bytes.NewReader([]byte(`{"reason":"user_cancelled"}`)))
	req.Header.Set(auth.HeaderXInternalAuth, internalHdr)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"RELEASED"`) {
		t.Fatalf("POST /internal/reservations/:id/release status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 8. Reserve again and confirm via /internal/reservations/:id/confirm
	req = httptest.NewRequest(http.MethodPost, "/api/cart/reserve", strings.NewReader(`{"store_id":"s1","product_id":"p1","qty":1}`))
	req.Header.Set(auth.HeaderXInternalAuth, internalHdr)
	req.Header.Set("X-User-ID", "user-42")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("internal proxy /api/cart/reserve status=%d body=%s", rec.Code, rec.Body.String())
	}
	var res2 struct {
		ReservationID string `json:"reservation_id"`
	}
	_ = json.NewDecoder(rec.Body).Decode(&res2)

	req = httptest.NewRequest(http.MethodPost, "/internal/reservations/"+res2.ReservationID+"/confirm", strings.NewReader(`{"order_id":"ord-1"}`))
	req.Header.Set(auth.HeaderXInternalAuth, internalHdr)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"CONFIRMED"`) {
		t.Fatalf("POST /internal/reservations/:id/confirm status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 9. /api/cart/release on confirmed returns 409
	req = httptest.NewRequest(http.MethodPost, "/api/cart/release", strings.NewReader(`{"reservation_id":"`+res2.ReservationID+`"}`))
	req.Header.Set(auth.HeaderAuthorization, "Bearer "+userTok)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("/api/cart/release on confirmed status = %d, want 409", rec.Code)
	}
}
