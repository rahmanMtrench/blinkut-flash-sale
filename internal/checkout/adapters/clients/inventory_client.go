// Package clients implements outbound HTTP adapters for the Blinkut Checkout Service.
package clients

import (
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
