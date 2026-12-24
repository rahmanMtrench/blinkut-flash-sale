// Package clients provides HTTP adapter implementations for Gateway outbound ports
// communicating with Inventory and Catalog services.
package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
)

// InventoryClient implements ports.InventorySeeder over HTTP with X-Internal-Auth and X-Correlation-ID.
type InventoryClient struct {
	baseURL      string
	httpClient   *http.Client
	internalAuth *auth.InternalAuth
	serviceName  string
}

// NewInventoryClient constructs an InventoryClient targeting baseURL.
func NewInventoryClient(baseURL string, internalAuth *auth.InternalAuth, timeout time.Duration) *InventoryClient {
	return &InventoryClient{
		baseURL:      strings.TrimRight(baseURL, "/"),
		httpClient:   httpx.NewClient(timeout),
		internalAuth: internalAuth,
		serviceName:  "gateway",
	}
}

// SeedStock invokes Inventory's internal seed endpoint to reset (storeID, productID) to stock.
func (c *InventoryClient) SeedStock(ctx context.Context, storeID, productID string, stock int) error {
	payload, err := json.Marshal(map[string]any{
		"store_id":   storeID,
		"product_id": productID,
		"stock":      stock,
	})
	if err != nil {
		return fmt.Errorf("clients: marshal seed request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/internal/seed", bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("clients: build seed request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	correlation.InjectHTTP(ctx, req)
	if c.internalAuth != nil {
		req.Header.Set(auth.HeaderXInternalAuth, c.internalAuth.Sign(c.serviceName, time.Now()))
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("clients: call inventory seed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("clients: inventory seed returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// CatalogClient implements ports.CatalogReader against Catalog's store products endpoint.
type CatalogClient struct {
	baseURL    string
	httpClient *http.Client
}

// NewCatalogClient constructs a CatalogClient targeting baseURL.
func NewCatalogClient(baseURL string, timeout time.Duration) *CatalogClient {
	return &CatalogClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		httpClient: httpx.NewClient(timeout),
	}
}

// GetProductStock fetches GET /api/stores/{storeId}/products and returns the matching product's available_qty.
func (c *CatalogClient) GetProductStock(ctx context.Context, storeID, productID string) (int, bool, error) {
	endpoint := fmt.Sprintf("%s/api/stores/%s/products", c.baseURL, url.PathEscape(storeID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, false, fmt.Errorf("clients: build catalog request: %w", err)
	}
	correlation.InjectHTTP(ctx, req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, false, fmt.Errorf("clients: call catalog: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return 0, false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return 0, false, fmt.Errorf("clients: catalog returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var decoded struct {
		Products []struct {
			ProductID    string `json:"product_id"`
			AvailableQty int    `json:"available_qty"`
		} `json:"products"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&decoded); err != nil {
		return 0, false, fmt.Errorf("clients: decode catalog response: %w", err)
	}

	for _, p := range decoded.Products {
		if p.ProductID == productID {
			return p.AvailableQty, true, nil
		}
	}
	return 0, false, nil
}

// GetStockStats queries Inventory GET /internal/stats for (storeID, productID).
func (c *InventoryClient) GetStockStats(ctx context.Context, storeID, productID string) (ports.InventoryStats, error) {
	endpoint := fmt.Sprintf("%s/internal/stats?store_id=%s&product_id=%s",
		c.baseURL, url.QueryEscape(storeID), url.QueryEscape(productID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return ports.InventoryStats{}, fmt.Errorf("clients: build inventory stats request: %w", err)
	}
	correlation.InjectHTTP(ctx, req)
	if c.internalAuth != nil {
		req.Header.Set(auth.HeaderXInternalAuth, c.internalAuth.Sign(c.serviceName, time.Now()))
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return ports.InventoryStats{}, fmt.Errorf("clients: call inventory stats: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return ports.InventoryStats{}, fmt.Errorf("clients: inventory stats returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out ports.InventoryStats
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return ports.InventoryStats{}, fmt.Errorf("clients: decode inventory stats: %w", err)
	}
	return out, nil
}

// CheckoutClient implements ports.CheckoutStatsReader against Checkout's internal stats endpoint.
type CheckoutClient struct {
	baseURL      string
	httpClient   *http.Client
	internalAuth *auth.InternalAuth
	serviceName  string
}

// NewCheckoutClient constructs a CheckoutClient targeting baseURL.
func NewCheckoutClient(baseURL string, internalAuth *auth.InternalAuth, timeout time.Duration) *CheckoutClient {
	return &CheckoutClient{
		baseURL:      strings.TrimRight(baseURL, "/"),
		httpClient:   httpx.NewClient(timeout),
		internalAuth: internalAuth,
		serviceName:  "gateway",
	}
}

// GetOrderStats queries Checkout GET /internal/stats for (storeID, productID).
func (c *CheckoutClient) GetOrderStats(ctx context.Context, storeID, productID string) (ports.CheckoutStats, error) {
	endpoint := fmt.Sprintf("%s/internal/stats?store_id=%s&product_id=%s",
		c.baseURL, url.QueryEscape(storeID), url.QueryEscape(productID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return ports.CheckoutStats{}, fmt.Errorf("clients: build checkout stats request: %w", err)
	}
	correlation.InjectHTTP(ctx, req)
	if c.internalAuth != nil {
		req.Header.Set(auth.HeaderXInternalAuth, c.internalAuth.Sign(c.serviceName, time.Now()))
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return ports.CheckoutStats{}, fmt.Errorf("clients: call checkout stats: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return ports.CheckoutStats{}, fmt.Errorf("clients: checkout stats returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out ports.CheckoutStats
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return ports.CheckoutStats{}, fmt.Errorf("clients: decode checkout stats: %w", err)
	}
	return out, nil
}
