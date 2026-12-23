package httpadapter_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
	"go.uber.org/goleak"
)

type stubCatalogRepo struct {
	products []domain.ProductView
}

func (s *stubCatalogRepo) ApplyInventoryEvent(_ context.Context, _ domain.InventoryEventDelta) (domain.ApplyResult, error) {
	return domain.ApplyResult{}, nil
}

func (s *stubCatalogRepo) ListStoreProducts(_ context.Context, storeID string) ([]domain.ProductView, error) {
	if storeID == "store-1" {
		return s.products, nil
	}
	return nil, nil
}

func TestRouter_GetStoreProducts(t *testing.T) {
	defer goleak.VerifyNone(t)

	repo := &stubCatalogRepo{
		products: []domain.ProductView{
			{
				StoreID:          "store-1",
				ProductID:        "prod-1",
				Name:             "BlinkPods Pro ANC",
				PriceCents:       299900,
				AvailableStock:   25,
				IsFlashSale:      true,
				LastEventVersion: 3,
				UpdatedAt:        time.Now().UTC(),
			},
		},
	}
	reader, err := application.NewReader(repo, nil, application.ReaderConfig{})
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	red := metrics.NewRED("catalog", prometheus.NewRegistry())
	router := httpadapter.NewRouter(httpadapter.RouterConfig{
		Reader: reader,
		RED:    red,
	})

	req := httptest.NewRequest(http.MethodGet, "/api/stores/store-1/products", nil)
	req.Header.Set(correlation.HeaderXCorrelationID, "corr-cat-1")
	rec := httptest.NewRecorder()

	start := time.Now()
	router.ServeHTTP(rec, req)
	elapsed := time.Since(start)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if elapsed > 50*time.Millisecond {
		t.Fatalf("response took %v, expected fast local read", elapsed)
	}
	if got := rec.Header().Get(correlation.HeaderXCorrelationID); got != "corr-cat-1" {
		t.Fatalf("X-Correlation-ID = %q, want corr-cat-1", got)
	}

	var body struct {
		StoreID  string `json:"store_id"`
		Products []struct {
			ProductID    string `json:"product_id"`
			PricePaise   int    `json:"price_paise"`
			AvailableQty int    `json:"available_qty"`
			IsFlashSale  bool   `json:"is_flash_sale"`
		} `json:"products"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.StoreID != "store-1" || len(body.Products) != 1 || body.Products[0].AvailableQty != 25 || body.Products[0].PricePaise != 299900 {
		t.Fatalf("unexpected JSON response: %+v", body)
	}

	// Missing store returns 404.
	req404 := httptest.NewRequest(http.MethodGet, "/api/stores/store-missing/products", nil)
	rec404 := httptest.NewRecorder()
	router.ServeHTTP(rec404, req404)
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("missing store status = %d, want 404", rec404.Code)
	}
}
