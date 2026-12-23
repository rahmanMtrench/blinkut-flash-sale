package proxy_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/proxy"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	"go.uber.org/goleak"
)

func TestCircuitBreaker_StateTransitions(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0)
	cb := proxy.NewCircuitBreaker(proxy.CircuitBreakerConfig{
		FailureThreshold:  3,
		SuccessThreshold:  2,
		OpenDuration:      5 * time.Second,
		HalfOpenMaxProbes: 1,
		Now:               func() time.Time { return now },
	})

	if cb.State() != domain.StateClosed {
		t.Fatalf("initial state = %v, want CLOSED", cb.State())
	}

	// 2 failures keep it CLOSED; 1 success resets consecutive failures.
	for range 2 {
		fin, ok := cb.Allow()
		if !ok {
			t.Fatal("expected Allow in CLOSED")
		}
		fin(false)
	}
	fin, _ := cb.Allow()
	fin(true)
	if cb.State() != domain.StateClosed {
		t.Fatalf("state after reset = %v, want CLOSED", cb.State())
	}

	// 3 consecutive failures -> OPEN.
	for range 3 {
		fin, ok := cb.Allow()
		if !ok {
			t.Fatal("expected Allow before threshold")
		}
		fin(false)
	}
	if cb.State() != domain.StateOpen {
		t.Fatalf("state after 3 failures = %v, want OPEN", cb.State())
	}
	if _, ok := cb.Allow(); ok {
		t.Fatal("expected Allow=false while OPEN")
	}

	// Advance past OpenDuration -> HALF_OPEN; failed probe re-opens.
	now = now.Add(6 * time.Second)
	if cb.State() != domain.StateHalfOpen {
		t.Fatalf("state after cooldown = %v, want HALF_OPEN", cb.State())
	}
	probeFin, ok := cb.Allow()
	if !ok {
		t.Fatal("expected 1st HALF_OPEN probe allowed")
	}
	if _, ok := cb.Allow(); ok {
		t.Fatal("expected 2nd concurrent HALF_OPEN probe blocked when HalfOpenMaxProbes=1")
	}
	probeFin(false)
	if cb.State() != domain.StateOpen {
		t.Fatalf("state after failed probe = %v, want OPEN", cb.State())
	}

	// Advance again -> HALF_OPEN; 2 successful probes -> CLOSED.
	now = now.Add(6 * time.Second)
	for range 2 {
		fin, ok := cb.Allow()
		if !ok {
			t.Fatal("expected probe allowed")
		}
		fin(true)
	}
	if cb.State() != domain.StateClosed {
		t.Fatalf("state after 2 successful probes = %v, want CLOSED", cb.State())
	}
}

func TestResilientClient_BulkheadAnd4xxDoesNotTripBreaker(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	releaseSrv := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			select {
			case <-releaseSrv:
			case <-r.Context().Done():
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusConflict) // 409 must NOT trip breaker!
	}))
	defer srv.Close()

	cli, err := proxy.NewResilientClient(proxy.ClientConfig{
		ServiceName:   "inventory",
		BaseURL:       srv.URL,
		Timeout:       500 * time.Millisecond,
		MaxConcurrent: 1,
		Breaker: proxy.CircuitBreakerConfig{
			FailureThreshold: 2,
			OpenDuration:     2 * time.Second,
		},
		Registerer: prometheus.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("NewResilientClient: %v", err)
	}

	// 409 business responses x5 must NOT trip the breaker.
	for range 5 {
		req := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", nil)
		resp, err := cli.Forward(context.Background(), req)
		if err != nil {
			t.Fatalf("409 Forward error: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusConflict {
			t.Fatalf("status = %d, want 409", resp.StatusCode)
		}
	}

	// Saturate MaxConcurrent=1 with /slow; 2nd concurrent call must hit ErrBulkheadFull immediately.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		req := httptest.NewRequest(http.MethodGet, "/slow", nil)
		resp, err := cli.Forward(context.Background(), req)
		if err == nil {
			resp.Body.Close()
		}
	}()

	time.Sleep(25 * time.Millisecond)
	req2 := httptest.NewRequest(http.MethodGet, "/api/cart/reserve", nil)
	if _, err := cli.Forward(context.Background(), req2); !errors.Is(err, domain.ErrBulkheadFull) {
		t.Fatalf("expected ErrBulkheadFull, got %v", err)
	}

	close(releaseSrv)
	wg.Wait()
}
