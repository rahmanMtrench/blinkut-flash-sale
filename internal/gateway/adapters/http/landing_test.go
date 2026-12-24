package httpadapter_test

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

func TestGatewayLanding_OpsHealthAndProxies(t *testing.T) {
	t.Parallel()

	okSvc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/api/ops/ask":
			_, _ = w.Write([]byte(`{"answer":"42 payment timeouts","service":"checkout"}`))
		default:
			_, _ = w.Write([]byte(`<html>grafana</html>`))
		}
	}))
	defer okSvc.Close()

	parsedURL, _ := url.Parse(okSvc.URL)
	rp := httputil.NewSingleHostReverseProxy(parsedURL)

	router := httpadapter.NewRouterWithConfig(httpadapter.RouterConfig{
		Logger:       logger.New("gateway", slog.LevelError, io.Discard),
		RED:          metrics.NewRED("gateway", prometheus.NewRegistry()),
		AIOpsProxy:   rp,
		GrafanaProxy: rp,
		ServiceHealthURLs: map[string]string{
			"inventory": okSvc.URL,
			"checkout":  okSvc.URL,
			"catalog":   okSvc.URL,
			"notifier":  okSvc.URL,
			"aiops":     okSvc.URL,
		},
	})

	// 1. GET / serves landing page with links & pre-filled copilot question.
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{"/docs", "/grafana", "/api/analytics/restock-suggestions", "/api/ops/ask", "why did checkout errors spike at 20:03?"} {
		if !strings.Contains(body, want) {
			t.Fatalf("GET / HTML missing %q", want)
		}
	}

	// 2. Unmatched path returns 404 (not landing page).
	rec404 := httptest.NewRecorder()
	router.ServeHTTP(rec404, httptest.NewRequest(http.MethodGet, "/does-not-exist", nil))
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("GET /does-not-exist status = %d, want 404", rec404.Code)
	}

	// 3. GET /api/ops/health returns all 6 services.
	recHealth := httptest.NewRecorder()
	router.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/api/ops/health", nil))
	if recHealth.Code != http.StatusOK {
		t.Fatalf("GET /api/ops/health status = %d, want 200", recHealth.Code)
	}
	var healthResp struct {
		Services []struct {
			Service string `json:"service"`
			Status  string `json:"status"`
		} `json:"services"`
	}
	if err := json.Unmarshal(recHealth.Body.Bytes(), &healthResp); err != nil {
		t.Fatalf("unmarshal /api/ops/health: %v", err)
	}
	if len(healthResp.Services) != 6 {
		t.Fatalf("expected 6 services in health response, got %d", len(healthResp.Services))
	}

	// 4. POST /api/ops/ask proxies to aiops.
	recAsk := httptest.NewRecorder()
	router.ServeHTTP(recAsk, httptest.NewRequest(http.MethodPost, "/api/ops/ask", strings.NewReader(`{"question":"test"}`)))
	if recAsk.Code != http.StatusOK || !strings.Contains(recAsk.Body.String(), "42 payment timeouts") {
		t.Fatalf("POST /api/ops/ask failed: code=%d body=%s", recAsk.Code, recAsk.Body.String())
	}

	// 5. GET /grafana/ proxies to Grafana.
	recGraf := httptest.NewRecorder()
	router.ServeHTTP(recGraf, httptest.NewRequest(http.MethodGet, "/grafana/", nil))
	if recGraf.Code != http.StatusOK || !strings.Contains(recGraf.Body.String(), "grafana") {
		t.Fatalf("GET /grafana/ failed: code=%d body=%s", recGraf.Code, recGraf.Body.String())
	}
}
