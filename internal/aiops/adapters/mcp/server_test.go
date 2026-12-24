package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/llm"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/loki"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/mcp"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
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
	return []domain.ServiceHealth{{Service: "gateway", Status: "up"}}, nil
}

type stubClock struct{ t time.Time }

func (c stubClock) Now() time.Time { return c.t }

func newTestServer(t *testing.T) *mcp.Server {
	t.Helper()
	ts := time.Date(2026, 12, 24, 20, 3, 0, 0, time.UTC)
	logs := []domain.LogEntry{
		{Timestamp: ts, Service: "checkout", Level: "ERROR", CorrelationID: "corr-mcp-1", ErrorCode: "PAYMENT_WEBHOOK_TIMEOUT", Message: "timeout"},
	}
	analyzer, err := application.NewAnalyzer(noopMetrics{}, loki.NewInMemoryLogsReader(logs), llm.NewSynthesizer(llm.Config{}), stubHealth{}, stubClock{t: ts.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	return mcp.NewServer(analyzer)
}

func TestMCPServer_ServeStdio_ToolsAndCalls(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t)
	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"query_error_spikes","arguments":{"start_time":"2026-12-24T20:01:00Z","end_time":"2026-12-24T20:05:00Z","service":"checkout"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"trace_correlation_id","arguments":{"correlation_id":"corr-mcp-1"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"get_system_health","arguments":{}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), strings.NewReader(in), &out); err != nil {
		t.Fatalf("ServeStdio error: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("expected 5 JSON-RPC responses, got %d: %s", len(lines), out.String())
	}

	// Verify tools/list contains all 3 required tools.
	var listResp struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &listResp); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	if len(listResp.Result.Tools) != 3 {
		t.Fatalf("expected 3 MCP tools, got %+v", listResp.Result.Tools)
	}

	// Verify query_error_spikes call returned PAYMENT_WEBHOOK_TIMEOUT.
	if !strings.Contains(lines[2], "PAYMENT_WEBHOOK_TIMEOUT") {
		t.Fatalf("expected PAYMENT_WEBHOOK_TIMEOUT in query_error_spikes result: %s", lines[2])
	}
	if !strings.Contains(lines[3], "corr-mcp-1") {
		t.Fatalf("expected corr-mcp-1 in trace_correlation_id result: %s", lines[3])
	}
	if !strings.Contains(lines[4], "gateway") {
		t.Fatalf("expected gateway in get_system_health result: %s", lines[4])
	}
}

func TestMCPServer_HTTPDirectJSONRPCOnSSE(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /mcp/sse", srv.HandleSSE)
	mux.HandleFunc("POST /mcp/sse", srv.HandleSSE)
	mux.HandleFunc("POST /mcp/message", srv.HandleMessage)

	req := httptest.NewRequest(http.MethodPost, "/mcp/sse", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "query_error_spikes") {
		t.Fatalf("POST /mcp/sse failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
}
