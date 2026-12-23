package httpadapter_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/proxy"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/ratelimit"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
	"go.uber.org/goleak"
)

func TestEdgeRouting_AllPublicRoutesAndWebhookPassthrough(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	jwtMgr := auth.NewJWTManager([]byte("edge-jwt-secret"))
	internalAuth := auth.NewInternalAuth([]byte("edge-internal-secret"), 5*time.Minute)

	invSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(correlation.HeaderXCorrelationID) == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := internalAuth.Verify(r.Header.Get(auth.HeaderXInternalAuth), time.Now()); err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Header.Get("X-User-ID") != "u-edge" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"reservation_id":"res-1","status":"RESERVED"}`))
	}))
	defer invSrv.Close()

	var webhookRawBody string
	var webhookSig string
	chkSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/payments/webhook" {
			b, _ := io.ReadAll(r.Body)
			webhookRawBody = string(b)
			webhookSig = r.Header.Get(auth.HeaderXSignature)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"received":true}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"order_id":"ord-1","status":"CONFIRMED"}`))
	}))
	defer chkSrv.Close()

	catSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"store_id":"store-1","products":[{"product_id":"prod-1","available_qty":10}]}`))
	}))
	defer catSrv.Close()

	reg := prometheus.NewRegistry()
	lim, _ := ratelimit.NewRedisLimiter(nil, ratelimit.Config{UserRPS: 10, UserBurst: 15, IPRPS: 5000, Registerer: reg})
	t.Cleanup(lim.Close)
	wr, _ := application.NewWaitingRoomManager(application.WaitingRoomConfig{MaxActivePerProduct: 16, MaxQueueDepth: 32, Registerer: reg})
	t.Cleanup(func() { _ = wr.Close(context.Background()) })

	invProxy, _ := proxy.NewResilientClient(proxy.ClientConfig{ServiceName: "inventory", BaseURL: invSrv.URL, Timeout: 2 * time.Second, InternalAuth: internalAuth, Registerer: reg})
	chkProxy, _ := proxy.NewResilientClient(proxy.ClientConfig{ServiceName: "checkout", BaseURL: chkSrv.URL, Timeout: 5 * time.Second, InternalAuth: internalAuth, Registerer: reg})
	catProxy, _ := proxy.NewResilientClient(proxy.ClientConfig{ServiceName: "catalog", BaseURL: catSrv.URL, Timeout: 1 * time.Second, Registerer: reg})

	router := httpadapter.NewRouterWithConfig(httpadapter.RouterConfig{
		JWTManager:     jwtMgr,
		RateLimiter:    lim,
		WaitingRoom:    wr,
		InventoryProxy: invProxy,
		CheckoutProxy:  chkProxy,
		CatalogProxy:   catProxy,
		Logger:         logger.New("gateway", slog.LevelError, io.Discard),
		RED:            metrics.NewRED("gateway", reg),
	})

	tok, _ := jwtMgr.Sign("u-edge", time.Hour)

	// 1. Public Catalog browse (no JWT).
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/stores/store-1/products", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("catalog status = %d, want 200", rec.Code)
	}

	// 2. Authenticated POST /api/cart/reserve.
	resReq := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", strings.NewReader(`{"store_id":"store-1","product_id":"prod-1","quantity":1}`))
	resReq.Header.Set("Authorization", "Bearer "+tok)
	resReq.Header.Set(correlation.HeaderXCorrelationID, "corr-edge-1")
	rec2 := httptest.NewRecorder()
	router.ServeHTTP(rec2, resReq)
	if rec2.Code != http.StatusCreated {
		t.Fatalf("reserve status = %d, want 201; body=%s", rec2.Code, rec2.Body.String())
	}

	// 3. Direct webhook pass-through preserving exact raw body & X-Signature.
	rawWH := `{"order_id":"ord-1",  "status":"succeeded"}`
	whReq := httptest.NewRequest(http.MethodPost, "/api/payments/webhook", strings.NewReader(rawWH))
	whReq.Header.Set(auth.HeaderXSignature, "t=1700000000,v1=deadbeef")
	rec3 := httptest.NewRecorder()
	router.ServeHTTP(rec3, whReq)
	if rec3.Code != http.StatusOK || webhookRawBody != rawWH || webhookSig != "t=1700000000,v1=deadbeef" {
		t.Fatalf("webhook passthrough mismatch: code=%d body=%q sig=%q", rec3.Code, webhookRawBody, webhookSig)
	}

	// 4. Authenticated GET /api/orders/{id}.
	ordReq := httptest.NewRequest(http.MethodGet, "/api/orders/ord-1", nil)
	ordReq.Header.Set("Authorization", "Bearer "+tok)
	rec4 := httptest.NewRecorder()
	router.ServeHTTP(rec4, ordReq)
	if rec4.Code != http.StatusOK {
		t.Fatalf("get order status = %d, want 200", rec4.Code)
	}
}

func TestDegradationProof_10sInventoryStallDoesNotImpactCatalogReads(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	jwtMgr := auth.NewJWTManager([]byte("deg-secret"))
	internalAuth := auth.NewInternalAuth([]byte("deg-int-secret"), 5*time.Minute)

	// Inventory simulates a 10-second stall; stallDone unblocks active handlers cleanly during test teardown.
	stallDone := make(chan struct{})
	invSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(10 * time.Second):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		case <-stallDone:
		}
	}))
	t.Cleanup(func() {
		close(stallDone)
		invSrv.Close()
	})

	// Catalog responds immediately in <2ms.
	catSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"store_id":"store-1","products":[{"product_id":"prod-1","available_qty":20}]}`))
	}))
	defer catSrv.Close()

	reg := prometheus.NewRegistry()
	lim, _ := ratelimit.NewRedisLimiter(nil, ratelimit.Config{UserRPS: 1000, UserBurst: 1000, IPRPS: 5000, Registerer: reg})
	t.Cleanup(lim.Close)
	wr, _ := application.NewWaitingRoomManager(application.WaitingRoomConfig{
		MaxActivePerProduct: 64,
		MaxQueueDepth:       256,
		WaitTimeout:         1500 * time.Millisecond,
		Registerer:          reg,
	})
	t.Cleanup(func() { _ = wr.Close(context.Background()) })

	invProxy, _ := proxy.NewResilientClient(proxy.ClientConfig{
		ServiceName:   "inventory",
		BaseURL:       invSrv.URL,
		Timeout:       40 * time.Millisecond,
		MaxConcurrent: 4,
		Breaker: proxy.CircuitBreakerConfig{
			FailureThreshold: 3,
			OpenDuration:     10 * time.Second,
		},
		InternalAuth: internalAuth,
		Registerer:   reg,
	})
	catProxy, _ := proxy.NewResilientClient(proxy.ClientConfig{
		ServiceName:   "catalog",
		BaseURL:       catSrv.URL,
		Timeout:       1 * time.Second,
		MaxConcurrent: 64,
		Registerer:    reg,
	})

	router := httpadapter.NewRouterWithConfig(httpadapter.RouterConfig{
		JWTManager:     jwtMgr,
		RateLimiter:    lim,
		WaitingRoom:    wr,
		InventoryProxy: invProxy,
		CatalogProxy:   catProxy,
		Logger:         logger.New("gateway", slog.LevelError, io.Discard),
		RED:            metrics.NewRED("gateway", reg),
	})

	tok, _ := jwtMgr.Sign("user-deg", time.Hour)

	// Trip Inventory's circuit breaker with 3 stalled calls.
	for range 3 {
		req := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", strings.NewReader(`{"store_id":"store-1","product_id":"prod-1","quantity":1}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
	}

	// Next reserve call must fail fast with 503 + Retry-After (circuit OPEN).
	openReq := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", strings.NewReader(`{"store_id":"store-1","product_id":"prod-1","quantity":1}`))
	openReq.Header.Set("Authorization", "Bearer "+tok)
	openRec := httptest.NewRecorder()
	router.ServeHTTP(openRec, openReq)
	if (openRec.Code != http.StatusServiceUnavailable && openRec.Code != http.StatusTooManyRequests) || openRec.Header().Get("Retry-After") == "" {
		t.Fatalf("expected 503/429 with Retry-After when Inventory CB is OPEN, got status=%d retry=%q", openRec.Code, openRec.Header().Get("Retry-After"))
	}

	// Warm keep-alive connection to Catalog before measuring concurrent <20ms reads under -race.
	warmRec := httptest.NewRecorder()
	router.ServeHTTP(warmRec, httptest.NewRequest(http.MethodGet, "/api/stores/store-1/products", nil))
	if warmRec.Code != http.StatusOK {
		t.Fatalf("warmup catalog status = %d, want 200", warmRec.Code)
	}

	// Verify Catalog GET /api/stores/store-1/products stays 200 OK under 20ms with 0% error rate.
	var errCount atomic.Int32
	for range 25 {
		start := time.Now()
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/stores/store-1/products", nil))
		if rec.Code != http.StatusOK || time.Since(start) >= 20*time.Millisecond {
			errCount.Add(1)
		}
		var decoded map[string]any
		if json.Unmarshal(rec.Body.Bytes(), &decoded) != nil {
			errCount.Add(1)
		}
	}
	if got := errCount.Load(); got != 0 {
		t.Fatalf("expected 0 Catalog errors under Inventory outage, got %d", got)
	}
}
