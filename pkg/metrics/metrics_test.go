package metrics_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

// TestREDMiddleware verifies Prometheus RED metrics collection (request count, error count,
// and latency histogram) labeled by service, route, method, and status.
func TestREDMiddleware(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	red := metrics.NewRED("checkout", reg)

	mw := red.Middleware(func(r *http.Request) string {
		return r.URL.Path
	})

	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusOK)
		case "/not-found":
			w.WriteHeader(http.StatusNotFound)
		case "/boom":
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))

	tests := []struct {
		method string
		path   string
	}{
		{method: http.MethodGet, path: "/ok"},
		{method: http.MethodGet, path: "/ok"},
		{method: http.MethodGet, path: "/not-found"},
		{method: http.MethodPost, path: "/boom"},
	}

	for _, tc := range tests {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
	}

	scrapeReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	scrapeRec := httptest.NewRecorder()
	red.Handler().ServeHTTP(scrapeRec, scrapeReq)

	body := scrapeRec.Body.String()
	wantSnippets := []string{
		`http_requests_total{method="GET",route="/ok",service="checkout",status="200"} 2`,
		`http_requests_total{method="GET",route="/not-found",service="checkout",status="404"} 1`,
		`http_requests_total{method="POST",route="/boom",service="checkout",status="500"} 1`,
		`http_request_errors_total{method="POST",route="/boom",service="checkout",status="500"} 1`,
		`http_request_duration_seconds_count{method="GET",route="/ok",service="checkout",status="200"} 2`,
	}
	for _, want := range wantSnippets {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %q\nfull output:\n%s", want, body)
		}
	}
}

// TestREDMiddlewareConcurrency ensures concurrent requests update RED metrics without races.
func TestREDMiddlewareConcurrency(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	red := metrics.NewRED("inventory", reg)
	handler := red.Middleware(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))

	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/v1/reserve", nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
		}()
	}
	wg.Wait()
}
