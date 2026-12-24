// Package httpadapter implements the HTTP transport router and handlers for the
// Blinkut Catalog CQRS Read Service.
package httpadapter

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

// RouterConfig configures the Catalog HTTP router dependencies and probes.
type RouterConfig struct {
	Reader         *application.Reader
	Velocity       *application.VelocityTracker
	ReadinessCheck func(context.Context) error
	Logger         *slog.Logger
	RED            *metrics.REDMetrics
}

// Handler serves HTTP endpoints for the Blinkut Catalog Service.
type Handler struct {
	reader         *application.Reader
	velocity       *application.VelocityTracker
	readinessCheck func(context.Context) error
	log            *slog.Logger
}

// NewRouter constructs the Catalog HTTP handler wired with X-Correlation-ID propagation,
// Prometheus RED instrumentation, /healthz, /readyz, /metrics, and GET /api/stores/{storeId}/products.
func NewRouter(cfg RouterConfig) http.Handler {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	h := &Handler{
		reader:         cfg.Reader,
		velocity:       cfg.Velocity,
		readinessCheck: cfg.ReadinessCheck,
		log:            cfg.Logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealth)
	mux.HandleFunc("GET /readyz", h.handleReady)
	if cfg.RED != nil {
		mux.Handle("GET /metrics", cfg.RED.Handler())
	}
	mux.HandleFunc("GET /api/stores/{storeId}/products", h.handleListStoreProducts)
	mux.HandleFunc("GET /api/analytics/restock-suggestions", h.handleRestockSuggestions)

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

func (h *Handler) handleHealth(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleReady(w http.ResponseWriter, r *http.Request) {
	if h.readinessCheck != nil {
		if err := h.readinessCheck(r.Context()); err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "catalog not ready")
			return
		}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *Handler) handleListStoreProducts(w http.ResponseWriter, r *http.Request) {
	storeID := r.PathValue("storeId")
	products, err := h.reader.ListByStore(r.Context(), storeID)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrInvalidInput):
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, domain.ErrStoreNotFound):
			httpx.WriteError(w, http.StatusNotFound, "store not found")
		default:
			h.log.ErrorContext(r.Context(), "failed to list store products",
				slog.String("store_id", storeID),
				slog.String("error", err.Error()),
			)
			httpx.WriteError(w, http.StatusInternalServerError, "internal server error")
		}
		return
	}

	httpx.WriteJSON(w, http.StatusOK, domain.StoreProductsResponse{
		StoreID:  storeID,
		Products: products,
	})
}

func (h *Handler) handleRestockSuggestions(w http.ResponseWriter, _ *http.Request) {
	now := time.Now().UTC()
	var suggestions []application.RestockSuggestion
	if h.velocity != nil {
		suggestions = h.velocity.Suggestions(now)
	}
	if suggestions == nil {
		suggestions = []application.RestockSuggestion{}
	}
	httpx.WriteJSON(w, http.StatusOK, application.RestockSuggestionsResponse{
		GeneratedAt: now,
		Suggestions: suggestions,
	})
}
