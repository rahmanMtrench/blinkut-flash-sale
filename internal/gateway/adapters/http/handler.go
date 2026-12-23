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
	"strconv"

	"github.com/rahmanMtrench/blinkut-flash-sale/api"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/ratelimit"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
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

// RouterConfig configures all Gateway routes, auth, rate limiting, waiting room,
// and resilient per-service upstream proxies.
type RouterConfig struct {
	EvalSetup      *application.EvalSetupUseCase
	JWTManager     *auth.JWTManager
	RateLimiter    ports.RateLimiter
	WaitingRoom    ports.WaitingRoom
	InventoryProxy ports.UpstreamProxy
	CheckoutProxy  ports.UpstreamProxy
	CatalogProxy   ports.UpstreamProxy
	ReadinessCheck func(context.Context) error
	Logger         *slog.Logger
	RED            *metrics.REDMetrics
}

// Handler serves HTTP endpoints for the Blinkut API Gateway.
type Handler struct {
	evalSetup      *application.EvalSetupUseCase
	jwtMgr         *auth.JWTManager
	rateLimiter    ports.RateLimiter
	waitingRoom    ports.WaitingRoom
	inventoryProxy ports.UpstreamProxy
	checkoutProxy  ports.UpstreamProxy
	catalogProxy   ports.UpstreamProxy
	readinessCheck func(context.Context) error
	log            *slog.Logger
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
		evalSetup:      cfg.EvalSetup,
		jwtMgr:         cfg.JWTManager,
		rateLimiter:    cfg.RateLimiter,
		waitingRoom:    cfg.WaitingRoom,
		inventoryProxy: cfg.InventoryProxy,
		checkoutProxy:  cfg.CheckoutProxy,
		catalogProxy:   cfg.CatalogProxy,
		readinessCheck: cfg.ReadinessCheck,
		log:            cfg.Logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealth)
	mux.HandleFunc("GET /readyz", h.handleReady)
	mux.HandleFunc("GET /openapi.yaml", h.handleOpenAPI)
	mux.HandleFunc("GET /docs", h.handleDocs)
	mux.HandleFunc("POST /api/eval/setup", h.handleEvalSetup)
	if cfg.RED != nil {
		mux.Handle("GET /metrics", cfg.RED.Handler())
	}

	mux.HandleFunc("GET /api/stores/{storeId}/products", h.handleCatalogProducts)
	mux.Handle("POST /api/cart/reserve", h.requireJWT(http.HandlerFunc(h.handleCartReserve)))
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
