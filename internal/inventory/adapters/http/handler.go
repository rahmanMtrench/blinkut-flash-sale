// Package httpadapter implements the HTTP transport router and handlers for the
// Blinkut Inventory Service, exposing cart reservation endpoints, internal service
// endpoints protected by X-Internal-Auth, health/readiness probes, and Prometheus metrics.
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

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

const (
	defaultReservationTTL = 5 * time.Minute
	maxBodyBytes          = 1 << 20
)

// RouterConfig configures the Inventory Service HTTP router dependencies and probes.
type RouterConfig struct {
	Service        *application.Service
	JWTManager     *auth.JWTManager
	InternalAuth   *auth.InternalAuth
	ReadinessCheck func(context.Context) error
	ReservationTTL time.Duration
	Logger         *slog.Logger
	RED            *metrics.REDMetrics
}

// Handler serves HTTP endpoints for the Blinkut Inventory Service.
type Handler struct {
	svc            *application.Service
	jwt            *auth.JWTManager
	internalAuth   *auth.InternalAuth
	readinessCheck func(context.Context) error
	reservationTTL time.Duration
	log            *slog.Logger
}

// NewRouter constructs the Inventory HTTP handler wired with X-Correlation-ID propagation,
// Prometheus RED instrumentation, /healthz, /readyz, /metrics, /api/cart/*, and /internal/*.
func NewRouter(cfg RouterConfig) http.Handler {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.ReservationTTL <= 0 {
		cfg.ReservationTTL = defaultReservationTTL
	}

	h := &Handler{
		svc:            cfg.Service,
		jwt:            cfg.JWTManager,
		internalAuth:   cfg.InternalAuth,
		readinessCheck: cfg.ReadinessCheck,
		reservationTTL: cfg.ReservationTTL,
		log:            cfg.Logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealth)
	mux.HandleFunc("GET /readyz", h.handleReady)
	if cfg.RED != nil {
		mux.Handle("GET /metrics", cfg.RED.Handler())
	}

	mux.Handle("POST /api/cart/reserve", h.requireCartAuth(http.HandlerFunc(h.handleReserve)))
	mux.Handle("POST /api/cart/reserve/smart", h.requireCartAuth(http.HandlerFunc(h.handleReserveSmart)))
	mux.Handle("POST /api/cart/release", h.requireCartAuth(http.HandlerFunc(h.handleCartRelease)))

	mux.Handle("POST /internal/seed", h.requireInternalAuth(http.HandlerFunc(h.handleSeed)))
	mux.Handle("GET /internal/stats", h.requireInternalAuth(http.HandlerFunc(h.handleStats)))
	mux.Handle("GET /internal/reservations/{id}", h.requireInternalAuth(http.HandlerFunc(h.handleGetReservation)))
	mux.Handle("POST /internal/reservations/{id}/confirm", h.requireInternalAuth(http.HandlerFunc(h.handleConfirmReservation)))
	mux.Handle("POST /internal/reservations/{id}/release", h.requireInternalAuth(http.HandlerFunc(h.handleReleaseReservation)))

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

// requireInternalAuth enforces X-Internal-Auth HMAC verification on internal routes.
func (h *Handler) requireInternalAuth(next http.Handler) http.Handler {
	if h.internalAuth == nil {
		return next
	}
	return h.internalAuth.HTTPMiddleware(time.Now)(next)
}

// requireCartAuth accepts either a valid Bearer JWT (injecting sub as user_id) or a valid
// X-Internal-Auth header (for Gateway-proxied calls carrying X-User-ID).
func (h *Handler) requireCartAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h.internalAuth != nil {
			if rawInternal := r.Header.Get(auth.HeaderXInternalAuth); rawInternal != "" {
				if err := h.internalAuth.Verify(rawInternal, time.Now()); err == nil {
					uid := strings.TrimSpace(r.Header.Get("X-User-ID"))
					if uid != "" {
						r = r.WithContext(auth.ContextWithUserID(r.Context(), uid))
					}
					next.ServeHTTP(w, r)
					return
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

// handleHealth responds 200 OK for container liveness probes.
func (h *Handler) handleHealth(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleReady runs the configured ReadinessCheck (e.g. Postgres ping) and returns 200 or 503.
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

type reserveRequest struct {
	StoreID         string   `json:"store_id"`
	ProductID       string   `json:"product_id"`
	Qty             int      `json:"qty"`
	Quantity        int      `json:"quantity"`
	UserID          string   `json:"user_id"`
	FallbackNearest bool     `json:"fallback_nearest"`
	Lat             *float64 `json:"lat"`
	Lng             *float64 `json:"lng"`
	MaxDistanceKm   float64  `json:"max_distance_km"`
}

type reservationResponse struct {
	ReservationID string    `json:"reservation_id"`
	UserID        string    `json:"user_id,omitempty"`
	StoreID       string    `json:"store_id"`
	ProductID     string    `json:"product_id"`
	Qty           int       `json:"qty"`
	Status        string    `json:"status"`
	ExpiresAt     time.Time `json:"expires_at"`
}

type smartReservationResponse struct {
	ReservationID    string    `json:"reservation_id"`
	UserID           string    `json:"user_id,omitempty"`
	StoreID          string    `json:"store_id"`
	FulfilledStoreID string    `json:"fulfilled_store_id"`
	FallbackUsed     bool      `json:"fallback_used"`
	DistanceKm       float64   `json:"distance_km"`
	ProductID        string    `json:"product_id"`
	Qty              int       `json:"qty"`
	Status           string    `json:"status"`
	ExpiresAt        time.Time `json:"expires_at"`
}

// handleReserve decodes a cart reserve request, reserves stock atomically, and returns
// 200 with reservation details or 409 {"error":"out_of_stock"} on insufficient stock.
// When fallback_nearest=true, delegates to nearest-store smart fulfillment.
func (h *Handler) handleReserve(w http.ResponseWriter, r *http.Request) {
	var req reserveRequest
	if err := httpx.DecodeJSON(w, r, &req, maxBodyBytes); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	qty := req.Qty
	if qty == 0 {
		qty = req.Quantity
	}
	userID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		userID = strings.TrimSpace(req.UserID)
	}

	if req.FallbackNearest {
		h.execSmartReserve(w, r, req, userID, qty)
		return
	}

	res, err := h.svc.Reserve(r.Context(), req.StoreID, req.ProductID, userID, qty, h.reservationTTL)
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, toReservationResponse(res))
}

// handleReserveSmart handles POST /api/cart/reserve/smart with nearest-store Haversine fallback.
func (h *Handler) handleReserveSmart(w http.ResponseWriter, r *http.Request) {
	var req reserveRequest
	if err := httpx.DecodeJSON(w, r, &req, maxBodyBytes); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	qty := req.Qty
	if qty == 0 {
		qty = req.Quantity
	}
	userID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		userID = strings.TrimSpace(req.UserID)
	}
	h.execSmartReserve(w, r, req, userID, qty)
}

func (h *Handler) execSmartReserve(w http.ResponseWriter, r *http.Request, req reserveRequest, userID string, qty int) {
	hasCoords := req.Lat != nil && req.Lng != nil
	var lat, lng float64
	if hasCoords {
		lat, lng = *req.Lat, *req.Lng
	}
	res, err := h.svc.ReserveSmart(r.Context(), application.SmartReserveParams{
		StoreID:       req.StoreID,
		ProductID:     req.ProductID,
		UserID:        userID,
		Qty:           qty,
		TTL:           h.reservationTTL,
		Lat:           lat,
		Lng:           lng,
		HasCoords:     hasCoords,
		MaxDistanceKm: req.MaxDistanceKm,
	})
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, smartReservationResponse{
		ReservationID:    res.Reservation.ID,
		UserID:           res.Reservation.UserID,
		StoreID:          res.Reservation.StoreID,
		FulfilledStoreID: res.FulfilledStoreID,
		FallbackUsed:     res.FallbackUsed,
		DistanceKm:       res.DistanceKm,
		ProductID:        res.Reservation.ProductID,
		Qty:              res.Reservation.Qty,
		Status:           string(res.Reservation.Status),
		ExpiresAt:        res.Reservation.ExpiresAt,
	})
}

type cartReleaseRequest struct {
	ReservationID string `json:"reservation_id"`
	Reason        string `json:"reason"`
}

// handleCartRelease releases a HELD reservation on behalf of a shopper or gateway.
func (h *Handler) handleCartRelease(w http.ResponseWriter, r *http.Request) {
	var req cartReleaseRequest
	if err := httpx.DecodeJSON(w, r, &req, maxBodyBytes); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = "user_released"
	}
	res, err := h.svc.Release(r.Context(), req.ReservationID, reason)
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{
		"reservation_id": res.ID,
		"status":         string(res.Status),
	})
}

type seedRequest struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Stock     int    `json:"stock"`
}

// handleSeed handles internal stock resets called by Gateway's /api/eval/setup hook.
func (h *Handler) handleSeed(w http.ResponseWriter, r *http.Request) {
	var req seedRequest
	if err := httpx.DecodeJSON(w, r, &req, maxBodyBytes); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.svc.Seed(r.Context(), req.StoreID, req.ProductID, req.Stock); err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "seeded"})
}

// handleGetReservation returns the current reservation state for /internal/reservations/{id}.
func (h *Handler) handleGetReservation(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	res, err := h.svc.GetReservation(r.Context(), id)
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, toReservationResponse(res))
}

// handleStats returns authoritative inventory stock and reservation counts for /internal/stats.
func (h *Handler) handleStats(w http.ResponseWriter, r *http.Request) {
	storeID := strings.TrimSpace(r.URL.Query().Get("store_id"))
	productID := strings.TrimSpace(r.URL.Query().Get("product_id"))
	stats, err := h.svc.GetStockStats(r.Context(), storeID, productID)
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, stats)
}

type confirmRequest struct {
	OrderID string `json:"order_id"`
}

// handleConfirmReservation commits a HELD reservation to CONFIRMED for Checkout saga settlement.
func (h *Handler) handleConfirmReservation(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req confirmRequest
	_ = decodeOptionalJSON(w, r, &req)

	res, err := h.svc.Confirm(r.Context(), id, req.OrderID)
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, toReservationResponse(res))
}

type releaseRequest struct {
	Reason string `json:"reason"`
}

// handleReleaseReservation releases a HELD reservation back to available_stock for Checkout compensation.
func (h *Handler) handleReleaseReservation(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req releaseRequest
	_ = decodeOptionalJSON(w, r, &req)
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = "internal_release"
	}

	res, err := h.svc.Release(r.Context(), id, reason)
	if err != nil {
		h.writeDomainError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{
		"reservation_id": res.ID,
		"status":         string(res.Status),
	})
}

// writeDomainError maps domain sentinel errors to canonical HTTP status codes and payloads.
func (h *Handler) writeDomainError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, domain.ErrInvalidInput):
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, domain.ErrReservationNotFound):
		httpx.WriteError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, domain.ErrOutOfStock):
		httpx.WriteError(w, http.StatusConflict, "out_of_stock")
	case errors.Is(err, domain.ErrReservationExpired),
		errors.Is(err, domain.ErrReservationReleased),
		errors.Is(err, domain.ErrAlreadyConfirmed):
		httpx.WriteError(w, http.StatusConflict, err.Error())
	default:
		h.log.ErrorContext(r.Context(), "inventory handler internal error", slog.String("error", err.Error()))
		httpx.WriteError(w, http.StatusInternalServerError, "internal server error")
	}
}

func toReservationResponse(res domain.Reservation) reservationResponse {
	return reservationResponse{
		ReservationID: res.ID,
		UserID:        res.UserID,
		StoreID:       res.StoreID,
		ProductID:     res.ProductID,
		Qty:           res.Qty,
		Status:        string(res.Status),
		ExpiresAt:     res.ExpiresAt,
	}
}

func decodeOptionalJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	if r.Body == nil || r.ContentLength == 0 {
		return nil
	}
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(dst)
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}
