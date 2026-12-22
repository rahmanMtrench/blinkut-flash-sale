// Package httpadapter implements the HTTP transport router and handlers for the
// Blinkut Checkout Service, exposing POST /api/checkout (with Idempotency-Key enforcement),
// GET /api/orders/{id}, health/readiness probes, and Prometheus RED metrics.
package httpadapter

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

const (
	headerIdempotencyKey = "Idempotency-Key"
	maxBodyBytes         = 1 << 20
)

// RouterConfig configures the Checkout Service HTTP router dependencies and probes.
type RouterConfig struct {
	Saga           *application.SagaService
	Guard          *application.IdempotencyGuard
	JWTManager     *auth.JWTManager
	InternalAuth   *auth.InternalAuth
	ReadinessCheck func(context.Context) error
	Logger         *slog.Logger
	RED            *metrics.REDMetrics
}

// Handler serves HTTP endpoints for the Blinkut Checkout Service.
type Handler struct {
	saga           *application.SagaService
	guard          *application.IdempotencyGuard
	jwt            *auth.JWTManager
	internalAuth   *auth.InternalAuth
	readinessCheck func(context.Context) error
	log            *slog.Logger
}

// NewRouter constructs the Checkout HTTP handler wired with X-Correlation-ID propagation,
// Prometheus RED instrumentation, /healthz, /readyz, /metrics, POST /api/checkout, and
// GET /api/orders/{id}.
func NewRouter(cfg RouterConfig) http.Handler {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	h := &Handler{
		saga:           cfg.Saga,
		guard:          cfg.Guard,
		jwt:            cfg.JWTManager,
		internalAuth:   cfg.InternalAuth,
		readinessCheck: cfg.ReadinessCheck,
		log:            cfg.Logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealth)
	mux.HandleFunc("GET /readyz", h.handleReady)
	if cfg.RED != nil {
		mux.Handle("GET /metrics", cfg.RED.Handler())
	}

	mux.Handle("POST /api/checkout", h.requireAuth(http.HandlerFunc(h.handleCheckout)))
	mux.Handle("GET /api/orders/{id}", h.requireAuth(http.HandlerFunc(h.handleGetOrder)))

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

// requireAuth accepts either a valid Bearer JWT (injecting sub as user_id) or a valid
// X-Internal-Auth header carrying X-User-ID for Gateway-proxied calls.
func (h *Handler) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h.internalAuth != nil {
			if rawInternal := r.Header.Get(auth.HeaderXInternalAuth); rawInternal != "" {
				if err := h.internalAuth.Verify(rawInternal, time.Now()); err == nil {
					uid := strings.TrimSpace(r.Header.Get("X-User-ID"))
					if uid != "" {
						r = r.WithContext(auth.ContextWithUserID(r.Context(), uid))
						next.ServeHTTP(w, r)
						return
					}
				}
			}
		}

		if h.jwt == nil {
			httpx.WriteError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		h.jwt.HTTPMiddleware(next).ServeHTTP(w, r)
	})
}

func (h *Handler) handleHealth(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleReady(w http.ResponseWriter, r *http.Request) {
	if h.readinessCheck != nil {
		checkCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := h.readinessCheck(checkCtx); err != nil {
			h.log.WarnContext(r.Context(), "readiness check failed", slog.String("error", err.Error()))
			httpx.WriteError(w, http.StatusServiceUnavailable, "not ready")
			return
		}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

type checkoutRequest struct {
	ReservationID string `json:"reservation_id"`
	PaymentMethod string `json:"payment_method,omitempty"`
}

// handleCheckout enforces Idempotency-Key, validates the request body, and executes the
// Checkout Saga inside IdempotencyGuard.
func (h *Handler) handleCheckout(w http.ResponseWriter, r *http.Request) {
	userID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	idempotencyKey := strings.TrimSpace(r.Header.Get(headerIdempotencyKey))
	if idempotencyKey == "" {
		httpx.WriteError(w, http.StatusBadRequest, domain.ErrMissingIdempotencyKey.Error())
		return
	}

	rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	var req checkoutRequest
	if err := json.Unmarshal(rawBody, &req); err != nil || strings.TrimSpace(req.ReservationID) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "reservation_id is required")
		return
	}

	resp, err := h.guard.Execute(r.Context(), userID, idempotencyKey, rawBody, func(ctx context.Context) (application.IdempotencyResponse, error) {
		result, err := h.saga.StartCheckout(ctx, userID, req.ReservationID, idempotencyKey)
		if err != nil {
			return application.IdempotencyResponse{}, err
		}
		encoded, err := json.Marshal(result)
		if err != nil {
			return application.IdempotencyResponse{}, err
		}
		return application.IdempotencyResponse{
			StatusCode: http.StatusOK,
			Body:       encoded,
		}, nil
	})
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(resp.Body)
}

// handleGetOrder returns the order view for GET /api/orders/{id} when owned by the caller.
func (h *Handler) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	userID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	orderID := r.PathValue("id")
	view, err := h.saga.GetOrderForUser(r.Context(), userID, orderID)
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, view)
}

func (h *Handler) writeDomainError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, domain.ErrMissingIdempotencyKey),
		errors.Is(err, domain.ErrInvalidInput):
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, domain.ErrIdempotencyPayloadMismatch):
		httpx.WriteError(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, domain.ErrIdempotencyInProgress):
		w.Header().Set("Retry-After", "1")
		httpx.WriteError(w, http.StatusConflict, err.Error())
	case errors.Is(err, domain.ErrReservationNotFound),
		errors.Is(err, domain.ErrOrderNotFound):
		httpx.WriteError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, domain.ErrReservationForbidden),
		errors.Is(err, domain.ErrOrderForbidden):
		httpx.WriteError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, domain.ErrReservationNotHeld),
		errors.Is(err, domain.ErrOrderAlreadyExists):
		httpx.WriteError(w, http.StatusConflict, err.Error())
	case errors.Is(err, domain.ErrInventoryUnavailable):
		httpx.WriteError(w, http.StatusBadGateway, err.Error())
	default:
		h.log.ErrorContext(r.Context(), "checkout handler internal error", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "internal server error")
	}
}
