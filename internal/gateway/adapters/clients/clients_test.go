package clients_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/clients"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
)

// TestInventoryAndCatalogClients verifies outbound X-Internal-Auth, X-Correlation-ID,
// and response decoding for InventoryClient and CatalogClient.
func TestInventoryAndCatalogClients(t *testing.T) {
	t.Parallel()

	ia := auth.NewInternalAuth([]byte("mesh-secret"), time.Minute)

	invSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/seed" || r.Method != http.MethodPost {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get(correlation.HeaderXCorrelationID) != "corr-seed-1" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := ia.Verify(r.Header.Get(auth.HeaderXInternalAuth), time.Now()); err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer invSrv.Close()

	catSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/stores/store-1/products" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"store_id": "store-1",
			"products": []map[string]any{
				{"product_id": "prod-1", "available_qty": 42},
			},
		})
	}))
	defer catSrv.Close()

	ctx := correlation.WithContext(context.Background(), "corr-seed-1")
	invCli := clients.NewInventoryClient(invSrv.URL, ia, time.Second)
	if err := invCli.SeedStock(ctx, "store-1", "prod-1", 42); err != nil {
		t.Fatalf("SeedStock() error: %v", err)
	}

	catCli := clients.NewCatalogClient(catSrv.URL, time.Second)
	stock, found, err := catCli.GetProductStock(ctx, "store-1", "prod-1")
	if err != nil {
		t.Fatalf("GetProductStock() error: %v", err)
	}
	if !found || stock != 42 {
		t.Fatalf("got (%d, %v), want (42, true)", stock, found)
	}

	_, missingFound, err := catCli.GetProductStock(ctx, "store-1", "prod-missing")
	if err != nil || missingFound {
		t.Fatalf("expected missing product (0, false, nil), got (found=%v, err=%v)", missingFound, err)
	}
}
