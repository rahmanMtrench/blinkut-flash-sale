// Package clients implements outbound HTTP adapters for the Blinkut Checkout Service.
package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
)

// InventoryClient implements ports.InventoryClient over HTTP with X-Correlation-ID
// and X-Internal-Auth propagation and bounded request timeouts.
type InventoryClient struct {
	baseURL      string
	httpClient   *http.Client
	internalAuth *auth.InternalAuth
	serviceName  string
}

// NewInventoryClient constructs an InventoryClient targeting baseURL with timeout.
func NewInventoryClient(baseURL string, internalAuth *auth.InternalAuth, timeout time.Duration) *InventoryClient {
	return &InventoryClient{
		baseURL:      strings.TrimRight(baseURL, "/"),
		httpClient:   httpx.NewClient(timeout),
		internalAuth: internalAuth,
		serviceName:  "checkout",
	}
}

// GetReservation calls Inventory GET /internal/reservations/:id and maps 404 to
// domain.ErrReservationNotFound or transport/5xx errors to domain.ErrInventoryUnavailable.
func (c *InventoryClient) GetReservation(ctx context.Context, reservationID string) (domain.ReservationSnapshot, error) {
	endpoint := fmt.Sprintf("%s/internal/reservations/%s", c.baseURL, url.PathEscape(reservationID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return domain.ReservationSnapshot{}, fmt.Errorf("%w: build request: %v", domain.ErrInventoryUnavailable, err)
	}
	correlation.InjectHTTP(ctx, req)
	if c.internalAuth != nil {
		req.Header.Set(auth.HeaderXInternalAuth, c.internalAuth.Sign(c.serviceName, time.Now()))
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return domain.ReservationSnapshot{}, fmt.Errorf("%w: %v", domain.ErrInventoryUnavailable, err)
		}
		return domain.ReservationSnapshot{}, fmt.Errorf("%w: %v", domain.ErrInventoryUnavailable, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return domain.ReservationSnapshot{}, domain.ErrReservationNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return domain.ReservationSnapshot{}, fmt.Errorf("%w: inventory returned %d: %s",
			domain.ErrInventoryUnavailable, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var decoded struct {
		ReservationID string    `json:"reservation_id"`
		UserID        string    `json:"user_id"`
		StoreID       string    `json:"store_id"`
		ProductID     string    `json:"product_id"`
		Qty           int       `json:"qty"`
		PriceCents    int64     `json:"price_cents"`
		Status        string    `json:"status"`
		ExpiresAt     time.Time `json:"expires_at"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&decoded); err != nil {
		return domain.ReservationSnapshot{}, fmt.Errorf("%w: decode response: %v", domain.ErrInventoryUnavailable, err)
	}

	return domain.ReservationSnapshot{
		ReservationID: decoded.ReservationID,
		UserID:        decoded.UserID,
		StoreID:       decoded.StoreID,
		ProductID:     decoded.ProductID,
		Qty:           decoded.Qty,
		PriceCents:    decoded.PriceCents,
		Status:        decoded.Status,
		ExpiresAt:     decoded.ExpiresAt,
	}, nil
}

// ConfirmReservation calls Inventory POST /internal/reservations/:id/confirm.
// Maps 409 expired/released conflicts to domain.ErrReservationExpired / domain.ErrReservationReleased
// so Checkout can trigger zero-oversell late-payment refunds.
func (c *InventoryClient) ConfirmReservation(ctx context.Context, reservationID, orderID string) error {
	endpoint := fmt.Sprintf("%s/internal/reservations/%s/confirm", c.baseURL, url.PathEscape(reservationID))
	payload, err := json.Marshal(map[string]string{"order_id": orderID})
	if err != nil {
		return fmt.Errorf("%w: marshal confirm: %v", domain.ErrInventoryUnavailable, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("%w: build confirm request: %v", domain.ErrInventoryUnavailable, err)
	}
	req.Header.Set("Content-Type", "application/json")
	correlation.InjectHTTP(ctx, req)
	if c.internalAuth != nil {
		req.Header.Set(auth.HeaderXInternalAuth, c.internalAuth.Sign(c.serviceName, time.Now()))
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", domain.ErrInventoryUnavailable, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	msg := strings.ToLower(string(body))

	switch resp.StatusCode {
	case http.StatusNotFound:
		return domain.ErrReservationNotFound
	case http.StatusConflict:
		if strings.Contains(msg, "expired") {
			return domain.ErrReservationExpired
		}
		if strings.Contains(msg, "released") {
			return domain.ErrReservationReleased
		}
		return domain.ErrReservationNotHeld
	default:
		return fmt.Errorf("%w: inventory confirm returned %d: %s", domain.ErrInventoryUnavailable, resp.StatusCode, strings.TrimSpace(string(body)))
	}
}

// ReleaseReservation calls Inventory POST /internal/reservations/:id/release.
// Treats 200 and 404 (or already-released/expired 409) as idempotently released,
// returns domain.ErrAlreadyConfirmed if already confirmed, and domain.ErrInventoryUnavailable on 5xx/timeout.
func (c *InventoryClient) ReleaseReservation(ctx context.Context, reservationID, reason string) error {
	endpoint := fmt.Sprintf("%s/internal/reservations/%s/release", c.baseURL, url.PathEscape(reservationID))
	payload, err := json.Marshal(map[string]string{"reason": reason})
	if err != nil {
		return fmt.Errorf("%w: marshal release: %v", domain.ErrInventoryUnavailable, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("%w: build release request: %v", domain.ErrInventoryUnavailable, err)
	}
	req.Header.Set("Content-Type", "application/json")
	correlation.InjectHTTP(ctx, req)
	if c.internalAuth != nil {
		req.Header.Set(auth.HeaderXInternalAuth, c.internalAuth.Sign(c.serviceName, time.Now()))
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", domain.ErrInventoryUnavailable, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	msg := strings.ToLower(string(body))

	switch resp.StatusCode {
	case http.StatusNotFound:
		return domain.ErrReservationNotFound
	case http.StatusConflict:
		if strings.Contains(msg, "confirmed") {
			return domain.ErrAlreadyConfirmed
		}
		return nil
	default:
		return fmt.Errorf("%w: inventory release returned %d: %s", domain.ErrInventoryUnavailable, resp.StatusCode, strings.TrimSpace(string(body)))
	}
}
