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

	httpadapter "github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/http"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/llm"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/loki"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/mcp"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
)

type noopMetrics struct{}

func (noopMetrics) QueryRange(_ context.Context, _ string, _, _ time.Time, _ time.Duration) ([]domain.MetricSeries, error) {
	return nil, nil
}
func (noopMetrics) QueryInstant(_ context.Context, _ string, _ time.Time) ([]domain.MetricSeries, error) {
	return nil, nil
}

type stubHealth struct{}

func (stubHealth) CheckAll(_ context.Context) ([]domain.ServiceHealth, error) {
	return []domain.ServiceHealth{{Service: "checkout", Status: "up"}}, nil
}

type stubClock struct{ t time.Time }

func (c stubClock) Now() time.Time { return c.t }

func TestAIOpsHTTPHandler_Ask(t *testing.T) {
	t.Parallel()

	ts := time.Date(2026, 12, 24, 20, 3, 0, 0, time.UTC)
	logs := []domain.LogEntry{
		{Timestamp: ts, Service: "checkout", Level: "ERROR", CorrelationID: "corr-http-1", ErrorCode: "PAYMENT_WEBHOOK_TIMEOUT", Message: "timeout"},
	}
	analyzer, err := application.NewAnalyzer(noopMetrics{}, loki.NewInMemoryLogsReader(logs), llm.NewSynthesizer(llm.Config{}), stubHealth{}, stubClock{t: ts.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	router := httpadapter.NewRouter(httpadapter.RouterConfig{
		Analyzer:  analyzer,
		MCPServer: mcp.NewServer(analyzer),
		Logger:    logger.New("aiops", slog.LevelError, io.Discard),
	})

	req := httptest.NewRequest(http.MethodPost, "/api/ops/ask", strings.NewReader(`{"question":"why did checkout errors spike at 20:03?"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/ops/ask status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var resp domain.AskResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Service != "checkout" || len(resp.TopErrors) != 1 || resp.TopErrors[0].ErrorCode != "PAYMENT_WEBHOOK_TIMEOUT" {
		t.Fatalf("unexpected AskResponse: %+v", resp)
	}

	// Empty question returns 400.
	badReq := httptest.NewRequest(http.MethodPost, "/api/ops/ask", strings.NewReader(`{"question":"   "}`))
	badRec := httptest.NewRecorder()
	router.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("blank question status = %d, want 400", badRec.Code)
	}
}
