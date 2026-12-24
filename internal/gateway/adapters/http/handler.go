// Package httpadapter implements the HTTP transport router, Swagger UI docs endpoint,
// evaluation setup handler, spike protection middleware, and resilient edge proxies
// for the Blinkut API Gateway.
package httpadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/api"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/ratelimit"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
	"golang.org/x/sync/errgroup"
)

const (
	maxEdgeBodyBytes      = 1 << 20
	headerWaitingRoomShed = "X-Waiting-Room-Shed"
)

const swaggerHTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Blinkut Flash Sale API Docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    window.onload = function() {
      window.ui = SwaggerUIBundle({
        url: "/openapi.yaml",
        dom_id: "#swagger-ui",
        deepLinking: true,
        presets: [SwaggerUIBundle.presets.apis]
      });
    };
  </script>
</body>
</html>
`

const landingHTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Blinkut Flash Sale — Live Ops Console</title>
  <style>
    :root { --bg:#0b1020; --card:#131b31; --border:#253256; --text:#e6ecf8; --muted:#95a3c4; --ok:#22c55e; --down:#ef4444; --accent:#38bdf8; }
    * { box-sizing: border-box; }
    body { margin:0; font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; background:var(--bg); color:var(--text); line-height:1.5; }
    .wrap { max-width:980px; margin:0 auto; padding:28px 20px 48px; }
    h1 { margin:0 0 6px; font-size:1.65rem; }
    .sub { color:var(--muted); margin:0 0 22px; font-size:0.95rem; }
    .card { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:18px 20px; margin-bottom:18px; }
    .card h2 { margin:0 0 12px; font-size:1.05rem; color:#cbd5f5; }
    .grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(140px, 1fr)); gap:10px; }
    .badge { display:flex; align-items:center; justify-content:space-between; padding:10px 12px; border-radius:8px; background:#0e1528; border:1px solid var(--border); font-size:0.9rem; }
    .dot { width:9px; height:9px; border-radius:50%; background:var(--muted); display:inline-block; margin-right:6px; }
    .up .dot { background:var(--ok); box-shadow:0 0 8px var(--ok); }
    .down .dot { background:var(--down); box-shadow:0 0 8px var(--down); }
    .links { display:flex; flex-wrap:wrap; gap:10px; }
    .btn { display:inline-block; padding:9px 14px; border-radius:8px; border:1px solid var(--border); background:#0e1528; color:var(--accent); text-decoration:none; font-weight:600; font-size:0.9rem; }
    .btn:hover { border-color:var(--accent); }
    .ask-row { display:flex; gap:10px; }
    input[type=text] { flex:1; padding:10px 12px; border-radius:8px; border:1px solid var(--border); background:#0b1020; color:var(--text); font-size:0.95rem; }
    button { padding:10px 18px; border-radius:8px; border:none; background:var(--accent); color:#061224; font-weight:700; cursor:pointer; }
    button:disabled { opacity:0.6; cursor:wait; }
    pre { margin:14px 0 0; padding:14px; border-radius:8px; background:#080d1a; border:1px solid var(--border); overflow-x:auto; white-space:pre-wrap; font-size:0.85rem; color:#d8e3ff; }
    .answer { margin-top:14px; padding:12px 14px; border-left:3px solid var(--accent); background:#0e1528; border-radius:6px; }
  </style>
</head>
<body>
  <div class="wrap">
    <h1>Blinkut Flash Sale — Live Ops Console</h1>
    <p class="sub">Distributed 500-dark-store flash-sale backend · RED Observability &amp; AI Ops Copilot</p>

    <div class="card">
      <h2>Service Health (6 Microservices)</h2>
      <div class="grid" id="health-grid">
        <div class="badge"><span><span class="dot"></span>gateway</span><span>...</span></div>
        <div class="badge"><span><span class="dot"></span>inventory</span><span>...</span></div>
        <div class="badge"><span><span class="dot"></span>checkout</span><span>...</span></div>
        <div class="badge"><span><span class="dot"></span>catalog</span><span>...</span></div>
        <div class="badge"><span><span class="dot"></span>notifier</span><span>...</span></div>
        <div class="badge"><span><span class="dot"></span>aiops</span><span>...</span></div>
      </div>
    </div>

    <div class="card">
      <h2>Quick Navigation</h2>
      <div class="links">
        <a class="btn" href="/docs" target="_blank" rel="noopener">OpenAPI Swagger UI (/docs)</a>
        <a class="btn" href="/grafana" target="_blank" rel="noopener">Grafana Live Dashboard (/grafana)</a>
        <a class="btn" href="/api/analytics/restock-suggestions" target="_blank" rel="noopener">Restock Suggestions (/api/analytics/restock-suggestions)</a>
      </div>
    </div>

    <div class="card">
      <h2>Ask AI Ops Copilot</h2>
      <form id="ask-form" class="ask-row">
        <input id="question" type="text" value="why did checkout errors spike at 20:03?" required />
        <button id="ask-btn" type="submit">Ask Copilot</button>
      </form>
      <div id="ask-answer" class="answer" style="display:none;"></div>
      <pre id="ask-json" style="display:none;"></pre>
    </div>
  </div>

  <script>
    async function loadHealth() {
      const grid = document.getElementById('health-grid');
      try {
        const res = await fetch('/api/ops/health');
        const data = await res.json();
        if (!Array.isArray(data.services)) return;
        grid.innerHTML = data.services.map(function(s) {
          const cls = s.status === 'up' ? 'up' : 'down';
          const lat = s.status === 'up' ? (s.latency_ms + 'ms') : 'DOWN';
          return '<div class="badge ' + cls + '"><span><span class="dot"></span>' + s.service + '</span><span>' + lat + '</span></div>';
        }).join('');
      } catch (e) {
        console.error('health poll failed', e);
      }
    }
    loadHealth();
    setInterval(loadHealth, 5000);

    document.getElementById('ask-form').addEventListener('submit', async function(ev) {
      ev.preventDefault();
      const btn = document.getElementById('ask-btn');
      const ansEl = document.getElementById('ask-answer');
      const jsonEl = document.getElementById('ask-json');
      const q = document.getElementById('question').value;
      btn.disabled = true;
      ansEl.style.display = 'none';
      jsonEl.style.display = 'none';
      try {
        const res = await fetch('/api/ops/ask', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ question: q })
        });
        const data = await res.json();
        ansEl.textContent = data.answer || data.error || ('HTTP ' + res.status);
        ansEl.style.display = 'block';
        jsonEl.textContent = JSON.stringify(data, null, 2);
        jsonEl.style.display = 'block';
      } catch (err) {
        ansEl.textContent = 'Request failed: ' + err.message;
        ansEl.style.display = 'block';
      } finally {
        btn.disabled = false;
      }
    });
  </script>
</body>
</html>
`

// RouterConfig configures all Gateway routes, auth, rate limiting, waiting room,
// and resilient per-service upstream proxies.
type RouterConfig struct {
	EvalSetup         *application.EvalSetupUseCase
	JWTManager        *auth.JWTManager
	RateLimiter       ports.RateLimiter
	WaitingRoom       ports.WaitingRoom
	InventoryProxy    ports.UpstreamProxy
	CheckoutProxy     ports.UpstreamProxy
	CatalogProxy      ports.UpstreamProxy
	AIOpsProxy         http.Handler
	GrafanaProxy       http.Handler
	GrafanaRedirectURL string
	ServiceHealthURLs  map[string]string
	ReadinessCheck    func(context.Context) error
	Logger            *slog.Logger
	RED               *metrics.REDMetrics
}

// Handler serves HTTP endpoints for the Blinkut API Gateway.
type Handler struct {
	evalSetup         *application.EvalSetupUseCase
	jwtMgr            *auth.JWTManager
	rateLimiter       ports.RateLimiter
	waitingRoom       ports.WaitingRoom
	inventoryProxy    ports.UpstreamProxy
	checkoutProxy     ports.UpstreamProxy
	catalogProxy      ports.UpstreamProxy
	aiopsProxy         http.Handler
	grafanaProxy       http.Handler
	grafanaRedirectURL string
	serviceHealthURLs  map[string]string
	healthClient      *http.Client
	readinessCheck    func(context.Context) error
	log               *slog.Logger
}

// NewRouter preserves backward compatibility for callers configuring only eval setup,
// docs, health, and metrics.
func NewRouter(evalSetup *application.EvalSetupUseCase, log *slog.Logger, red *metrics.REDMetrics) http.Handler {
	return NewRouterWithConfig(RouterConfig{
		EvalSetup: evalSetup,
		Logger:    log,
		RED:       red,
	})
}

// NewRouterWithConfig constructs the full Gateway HTTP handler wired with correlation ID
// propagation, Prometheus RED instrumentation, spike protection, and resilient proxies.
func NewRouterWithConfig(cfg RouterConfig) http.Handler {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	h := &Handler{
		evalSetup:         cfg.EvalSetup,
		jwtMgr:            cfg.JWTManager,
		rateLimiter:       cfg.RateLimiter,
		waitingRoom:       cfg.WaitingRoom,
		inventoryProxy:    cfg.InventoryProxy,
		checkoutProxy:     cfg.CheckoutProxy,
		catalogProxy:      cfg.CatalogProxy,
		aiopsProxy:         cfg.AIOpsProxy,
		grafanaProxy:       cfg.GrafanaProxy,
		grafanaRedirectURL: cfg.GrafanaRedirectURL,
		serviceHealthURLs:  cfg.ServiceHealthURLs,
		healthClient:      &http.Client{Timeout: 500 * time.Millisecond},
		readinessCheck:    cfg.ReadinessCheck,
		log:               cfg.Logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", h.handleLanding)
	mux.HandleFunc("GET /healthz", h.handleHealth)
	mux.HandleFunc("GET /readyz", h.handleReady)
	mux.HandleFunc("GET /openapi.yaml", h.handleOpenAPI)
	mux.HandleFunc("GET /docs", h.handleDocs)
	mux.HandleFunc("GET /api/ops/health", h.handleOpsHealth)
	mux.HandleFunc("POST /api/ops/ask", h.handleOpsAsk)
	mux.HandleFunc("/mcp/", h.handleOpsAsk)
	mux.HandleFunc("GET /grafana", h.handleGrafanaRedirect)
	mux.HandleFunc("GET /grafana/", h.handleGrafana)
	mux.HandleFunc("POST /api/eval/setup", h.handleEvalSetup)
	mux.HandleFunc("GET /api/eval/stats", h.handleEvalStats)
	if cfg.RED != nil {
		mux.Handle("GET /metrics", cfg.RED.Handler())
	}

	mux.HandleFunc("GET /api/stores/{storeId}/products", h.handleCatalogProducts)
	mux.HandleFunc("GET /api/analytics/restock-suggestions", h.handleCatalogProducts)
	mux.Handle("POST /api/cart/reserve", h.requireJWT(http.HandlerFunc(h.handleCartReserve)))
	mux.Handle("POST /api/cart/reserve/smart", h.requireJWT(http.HandlerFunc(h.handleCartReserve)))
	mux.Handle("POST /api/cart/release", h.requireJWT(http.HandlerFunc(h.handleCartRelease)))
	mux.Handle("POST /api/checkout", h.requireJWT(http.HandlerFunc(h.handleCheckout)))
	mux.HandleFunc("POST /api/payments/webhook", h.handlePaymentWebhook)
	mux.Handle("GET /api/orders/{id}", h.requireJWT(http.HandlerFunc(h.handleGetOrder)))

	var root http.Handler = mux
	if cfg.RED != nil {
		root = cfg.RED.Middleware(func(r *http.Request) string {
			if r.Pattern != "" {
				return r.Pattern
			}
			return r.URL.Path
		})(root)
	}
	return correlation.HTTPMiddleware(root)
}

func (h *Handler) requireJWT(next http.Handler) http.Handler {
	if h.jwtMgr == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			httpx.WriteError(w, http.StatusUnauthorized, "unauthorized")
		})
	}
	return h.jwtMgr.HTTPMiddleware(next)
}

func (h *Handler) handleHealth(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleReady(w http.ResponseWriter, r *http.Request) {
	if h.readinessCheck != nil {
		if err := h.readinessCheck(r.Context()); err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "gateway not ready")
			return
		}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *Handler) handleOpenAPI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(api.OpenAPISpec)
}

func (h *Handler) handleDocs(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(swaggerHTML))
}

func (h *Handler) handleLanding(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(landingHTML))
}

func (h *Handler) handleOpsAsk(w http.ResponseWriter, r *http.Request) {
	if h.aiopsProxy == nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "aiops service unavailable")
		return
	}
	h.aiopsProxy.ServeHTTP(w, r)
}

func (h *Handler) handleGrafanaRedirect(w http.ResponseWriter, r *http.Request) {
	if h.grafanaRedirectURL != "" {
		http.Redirect(w, r, h.grafanaRedirectURL, http.StatusTemporaryRedirect)
		return
	}
	if h.grafanaProxy == nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "grafana service unavailable")
		return
	}
	http.Redirect(w, r, "/grafana/", http.StatusTemporaryRedirect)
}

func (h *Handler) handleGrafana(w http.ResponseWriter, r *http.Request) {
	if h.grafanaRedirectURL != "" {
		http.Redirect(w, r, h.grafanaRedirectURL, http.StatusTemporaryRedirect)
		return
	}
	if h.grafanaProxy == nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "grafana service unavailable")
		return
	}
	h.grafanaProxy.ServeHTTP(w, r)
}

type serviceHealthStatus struct {
	Service   string `json:"service"`
	Status    string `json:"status"`
	LatencyMs int64  `json:"latency_ms"`
}

func (h *Handler) handleOpsHealth(w http.ResponseWriter, r *http.Request) {
	names := []string{"gateway", "inventory", "checkout", "catalog", "notifier", "aiops"}
	var mu sync.Mutex
	out := make([]serviceHealthStatus, 0, len(names))
	out = append(out, serviceHealthStatus{Service: "gateway", Status: "up", LatencyMs: 0})

	g, gCtx := errgroup.WithContext(r.Context())
	for _, svc := range names[1:] {
		svc := svc
		baseURL := h.serviceHealthURLs[svc]
		g.Go(func() error {
			status := serviceHealthStatus{Service: svc, Status: "down"}
			if baseURL != "" {
				start := time.Now()
				probeCtx, cancel := context.WithTimeout(gCtx, 500*time.Millisecond)
				req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, baseURL+"/healthz", nil)
				if err == nil {
					resp, doErr := h.healthClient.Do(req)
					status.LatencyMs = time.Since(start).Milliseconds()
					if doErr == nil {
						_ = resp.Body.Close()
						if resp.StatusCode >= 200 && resp.StatusCode < 300 {
							status.Status = "up"
						}
					}
				}
				cancel()
			}
			mu.Lock()
			out = append(out, status)
			mu.Unlock()
			return nil
		})
	}
	_ = g.Wait()

	sort.Slice(out, func(i, j int) bool {
		return out[i].Service < out[j].Service
	})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"services": out,
	})
}

func (h *Handler) handleEvalSetup(w http.ResponseWriter, r *http.Request) {
	if h.evalSetup == nil {
		httpx.WriteError(w, http.StatusNotFound, "eval hooks are disabled")
		return
	}

	var req domain.EvalSetupRequest
	if err := httpx.DecodeJSON(w, r, &req, maxEdgeBodyBytes); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	resp, err := h.evalSetup.Execute(r.Context(), req)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrEvalHooksDisabled):
			httpx.WriteError(w, http.StatusNotFound, "not found")
		case errors.Is(err, domain.ErrInvalidEvalSetup):
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, domain.ErrCatalogSyncTimeout):
			h.log.WarnContext(r.Context(), "eval setup catalog sync timeout", slog.String("error", err.Error()))
			httpx.WriteError(w, http.StatusGatewayTimeout, err.Error())
		default:
			h.log.ErrorContext(r.Context(), "eval setup failed", slog.String("error", err.Error()))
			httpx.WriteError(w, http.StatusBadGateway, err.Error())
		}
		return
	}

	httpx.WriteJSON(w, http.StatusOK, resp)
}

func (h *Handler) handleEvalStats(w http.ResponseWriter, r *http.Request) {
	if h.evalSetup == nil {
		httpx.WriteError(w, http.StatusNotFound, "eval hooks are disabled")
		return
	}
	storeID := r.URL.Query().Get("store_id")
	productID := r.URL.Query().Get("product_id")
	resp, err := h.evalSetup.GetStats(r.Context(), storeID, productID)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrEvalHooksDisabled):
			httpx.WriteError(w, http.StatusNotFound, "not found")
		case errors.Is(err, domain.ErrInvalidEvalSetup):
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
		default:
			h.log.ErrorContext(r.Context(), "eval stats failed", slog.String("error", err.Error()))
			httpx.WriteError(w, http.StatusBadGateway, err.Error())
		}
		return
	}
	httpx.WriteJSON(w, http.StatusOK, resp)
}

func (h *Handler) handleCatalogProducts(w http.ResponseWriter, r *http.Request) {
	h.forwardProxy(w, r, h.catalogProxy)
}

func (h *Handler) handleCartReserve(w http.ResponseWriter, r *http.Request) {
	if !h.checkRateLimit(w, r) {
		return
	}

	rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxEdgeBodyBytes))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	productID := extractProductID(rawBody)
	if h.waitingRoom != nil {
		release, wrErr := h.waitingRoom.Acquire(r.Context(), productID)
		if wrErr != nil {
			if errors.Is(wrErr, domain.ErrWaitingRoomShed) {
				w.Header().Set(headerWaitingRoomShed, "true")
				w.Header().Set("Retry-After", "2")
				httpx.WriteJSON(w, http.StatusTooManyRequests, map[string]any{
					"error":       "waiting_room_load_shed",
					"retry_after": 2,
				})
				return
			}
			httpx.WriteError(w, http.StatusServiceUnavailable, "request canceled")
			return
		}
		defer release()
	}

	cloned := r.Clone(r.Context())
	cloned.Body = io.NopCloser(bytes.NewReader(rawBody))
	h.forwardProxy(w, cloned, h.inventoryProxy)
}

func (h *Handler) handleCartRelease(w http.ResponseWriter, r *http.Request) {
	h.forwardProxy(w, r, h.inventoryProxy)
}

func (h *Handler) handleCheckout(w http.ResponseWriter, r *http.Request) {
	if !h.checkRateLimit(w, r) {
		return
	}
	h.forwardProxy(w, r, h.checkoutProxy)
}

func (h *Handler) handlePaymentWebhook(w http.ResponseWriter, r *http.Request) {
	h.forwardProxy(w, r, h.checkoutProxy)
}

func (h *Handler) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	h.forwardProxy(w, r, h.checkoutProxy)
}

func (h *Handler) checkRateLimit(w http.ResponseWriter, r *http.Request) bool {
	if h.rateLimiter == nil {
		return true
	}
	userID, _ := auth.UserIDFromContext(r.Context())
	dec, err := h.rateLimiter.Allow(r.Context(), userID, ratelimit.ClientIP(r))
	if err != nil {
		h.log.WarnContext(r.Context(), "rate limiter returned unexpected error, allowing request", slog.String("error", err.Error()))
		return true
	}
	if dec.Allowed {
		return true
	}

	secs := int(math.Ceil(dec.RetryAfter.Seconds()))
	if secs < 1 {
		secs = 1
	}
	w.Header().Set("Retry-After", strconv.Itoa(secs))
	httpx.WriteJSON(w, http.StatusTooManyRequests, map[string]any{
		"error":       "rate_limit_exceeded",
		"retry_after": secs,
	})
	return false
}

func (h *Handler) forwardProxy(w http.ResponseWriter, r *http.Request, p ports.UpstreamProxy) {
	if p == nil {
		httpx.WriteError(w, http.StatusBadGateway, "upstream proxy not configured")
		return
	}

	resp, err := p.Forward(r.Context(), r)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrCircuitOpen), errors.Is(err, domain.ErrBulkheadFull):
			w.Header().Set("Retry-After", "2")
			httpx.WriteJSON(w, http.StatusServiceUnavailable, map[string]any{
				"error":       err.Error(),
				"retry_after": 2,
			})
		case errors.Is(err, domain.ErrUpstreamTimeout):
			httpx.WriteError(w, http.StatusGatewayTimeout, err.Error())
		default:
			httpx.WriteError(w, http.StatusBadGateway, err.Error())
		}
		return
	}
	defer resp.Body.Close()

	for k, vals := range resp.Header {
		if k == "Content-Length" {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, 8<<20))
}

func extractProductID(rawBody []byte) string {
	var body struct {
		ProductID string `json:"product_id"`
	}
	if json.Unmarshal(rawBody, &body) == nil && body.ProductID != "" {
		return body.ProductID
	}
	return "default"
}
