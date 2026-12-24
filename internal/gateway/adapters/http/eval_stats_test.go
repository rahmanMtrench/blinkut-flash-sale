package httpadapter_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

type stubStatsInventory struct {
	stubSeeder
}

func (stubStatsInventory) GetStockStats(_ context.Context, _, _ string) (ports.InventoryStats, error) {
	return ports.InventoryStats{AvailableStock: 40, ReservedStock: 0, TotalStock: 100}, nil
}

type stubStatsCheckout struct{}

func (stubStatsCheckout) GetOrderStats(_ context.Context, _, _ string) (ports.CheckoutStats, error) {
	return ports.CheckoutStats{ConfirmedOrders: 60}, nil
}

func TestEvalStatsEndpoint(t *testing.T) {
	t.Parallel()

	jwtMgr := auth.NewJWTManager([]byte("eval-secret"))
	uc := application.NewEvalSetupUseCase(
		&stubStatsInventory{},
		&stubCatalog{stock: 40, found: true},
		jwtMgr,
		application.EvalSetupConfig{Enabled: true},
	).WithCheckoutStats(stubStatsCheckout{})

	router := httpadapter.NewRouter(uc, logger.New("gateway", slog.LevelError, io.Discard), metrics.NewRED("gateway", prometheus.NewRegistry()))

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/eval/stats?store_id=s1&product_id=p1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/eval/stats status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var got domain.EvalStatsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if got.AvailableStock != 40 || got.ConfirmedOrders != 60 || got.CatalogAvailableQty != 40 {
		t.Fatalf("unexpected EvalStatsResponse: %+v", got)
	}

	// Disabled returns 404.
	ucDisabled := application.NewEvalSetupUseCase(&stubStatsInventory{}, &stubCatalog{}, jwtMgr, application.EvalSetupConfig{Enabled: false})
	rDisabled := httpadapter.NewRouter(ucDisabled, logger.New("gateway", slog.LevelError, io.Discard), nil)
	rec404 := httptest.NewRecorder()
	rDisabled.ServeHTTP(rec404, httptest.NewRequest(http.MethodGet, "/api/eval/stats?store_id=s1&product_id=p1", nil))
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("disabled GET /api/eval/stats status = %d, want 404", rec404.Code)
	}
}
