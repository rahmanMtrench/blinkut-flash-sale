package httpadapter_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/metrics"
)

// stubSeeder implements ports.InventorySeeder for HTTP handler tests.
type stubSeeder struct {
	err error
}

// SeedStock returns stubSeeder.err.
func (s *stubSeeder) SeedStock(ctx context.Context, storeID, productID string, stock int) error {
	return s.err
}

// stubCatalog implements ports.CatalogReader for HTTP handler tests.
type stubCatalog struct {
	stock int
	found bool
	err   error
}

// GetProductStock returns the configured stock snapshot.
func (s *stubCatalog) GetProductStock(ctx context.Context, storeID, productID string) (int, bool, error) {
	return s.stock, s.found, s.err
}

// TestGatewayRoutes_OpenAPIAndDocs verifies /openapi.yaml and /docs responses.
func TestGatewayRoutes_OpenAPIAndDocs(t *testing.T) {
	t.Parallel()

	jwtMgr := auth.NewJWTManager([]byte("test-key"))
	uc := application.NewEvalSetupUseCase(&stubSeeder{}, &stubCatalog{stock: 10, found: true}, jwtMgr, application.EvalSetupConfig{Enabled: true})
	h := httpadapter.NewRouter(uc, logger.New("gateway", slog.LevelError, io.Discard), metrics.NewRED("gateway", prometheus.NewRegistry()))

	specReq := httptest.NewRequest(http.MethodGet, "/openapi.yaml", nil)
	specRec := httptest.NewRecorder()
	h.ServeHTTP(specRec, specReq)
	if specRec.Code != http.StatusOK {
		t.Fatalf("GET /openapi.yaml status = %d, want 200", specRec.Code)
	}
	if !strings.Contains(specRec.Body.String(), "openapi: 3.1.0") {
		t.Fatal("GET /openapi.yaml missing openapi: 3.1.0 header")
	}

	docsReq := httptest.NewRequest(http.MethodGet, "/docs", nil)
	docsRec := httptest.NewRecorder()
	h.ServeHTTP(docsRec, docsReq)
	if docsRec.Code != http.StatusOK {
		t.Fatalf("GET /docs status = %d, want 200", docsRec.Code)
	}
	if !strings.Contains(docsRec.Body.String(), "/openapi.yaml") || !strings.Contains(docsRec.Body.String(), "swagger-ui") {
		t.Fatal("GET /docs HTML does not embed Swagger UI pointing to /openapi.yaml")
	}
}

// TestEvalSetupEndpoint verifies POST /api/eval/setup HTTP status codes, integer and array
// user payloads, signed JWT issuance, and 404 gating when ENABLE_EVAL_HOOKS is false.
func TestEvalSetupEndpoint(t *testing.T) {
	t.Parallel()

	jwtMgr := auth.NewJWTManager([]byte("eval-secret"))

	tests := []struct {
		name       string
		enabled    bool
		catalog    *stubCatalog
		body       string
		wantStatus int
		wantUsers  int
	}{
		{
			name:       "disabled returns 404",
			enabled:    false,
			catalog:    &stubCatalog{stock: 20, found: true},
			body:       `{"store_id":"store-1","product_id":"prod-1","stock":20,"users":3}`,
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "integer users returns 200 with valid JWTs",
			enabled:    true,
			catalog:    &stubCatalog{stock: 20, found: true},
			body:       `{"store_id":"store-1","product_id":"prod-1","stock":20,"users":4}`,
			wantStatus: http.StatusOK,
			wantUsers:  4,
		},
		{
			name:       "array users returns 200 with valid JWTs",
			enabled:    true,
			catalog:    &stubCatalog{stock: 15, found: true},
			body:       `{"store_id":"store-2","product_id":"prod-3","stock":15,"users":["u1","u2"]}`,
			wantStatus: http.StatusOK,
			wantUsers:  2,
		},
		{
			name:       "invalid payload returns 400",
			enabled:    true,
			catalog:    &stubCatalog{stock: 15, found: true},
			body:       `{"store_id":"","product_id":"prod-3","stock":-1,"users":0}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "catalog sync timeout returns 504",
			enabled:    true,
			catalog:    &stubCatalog{stock: 0, found: false},
			body:       `{"store_id":"store-1","product_id":"prod-1","stock":15,"users":1}`,
			wantStatus: http.StatusGatewayTimeout,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			uc := application.NewEvalSetupUseCase(&stubSeeder{}, tc.catalog, jwtMgr, application.EvalSetupConfig{
				Enabled:      tc.enabled,
				PollInterval: 5 * time.Millisecond,
				SyncTimeout:  25 * time.Millisecond,
				TokenTTL:     time.Hour,
			})
			h := httpadapter.NewRouter(uc, logger.New("gateway", slog.LevelError, io.Discard), metrics.NewRED("gateway", prometheus.NewRegistry()))

			req := httptest.NewRequest(http.MethodPost, "/api/eval/setup", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantStatus != http.StatusOK {
				return
			}

			var resp domain.EvalSetupResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response error: %v", err)
			}
			if len(resp.Users) != tc.wantUsers {
				t.Fatalf("len(users) = %d, want %d", len(resp.Users), tc.wantUsers)
			}
			for _, u := range resp.Users {
				claims, err := jwtMgr.Verify(u.Token)
				if err != nil {
					t.Fatalf("issued token failed verification for %s: %v", u.ID, err)
				}
				if claims.UserID != u.ID {
					t.Fatalf("token sub %q != user id %q", claims.UserID, u.ID)
				}
			}
		})
	}
}

func TestGatewayGrafanaRedirect(t *testing.T) {
	t.Parallel()

	const target = "https://example.grafana.net/public-dashboards/abc123"
	h := httpadapter.NewRouterWithConfig(httpadapter.RouterConfig{
		GrafanaRedirectURL: target,
		Logger:             logger.New("gateway", slog.LevelError, io.Discard),
	})

	for _, path := range []string{"/grafana", "/grafana/"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusTemporaryRedirect {
			t.Fatalf("GET %s status = %d, want 307", path, rec.Code)
		}
		if got := rec.Header().Get("Location"); got != target {
			t.Fatalf("GET %s Location = %q, want %q", path, got, target)
		}
	}
}
