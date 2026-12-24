package loki_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	loki "github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/loki"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/ports"
)

func TestClient_QueryRange_HTTPAndFallback(t *testing.T) {
	t.Parallel()

	var seenQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenQuery = r.URL.Query().Get("query")
		_, _ = w.Write([]byte(`{
			"status": "success",
			"data": {
				"resultType": "streams",
				"result": [{
					"stream": {"service": "checkout", "level": "ERROR"},
					"values": [
						["1735070580000000000", "{\"time\":\"2026-12-24T20:03:00Z\",\"service\":\"checkout\",\"level\":\"ERROR\",\"correlation_id\":\"corr-1\",\"error_code\":\"PAYMENT_WEBHOOK_TIMEOUT\",\"msg\":\"payment webhook timed out\"}"]
					]
				}]
			}
		}`))
	}))
	defer srv.Close()

	cli := loki.NewClient(srv.URL, 2*time.Second, nil)
	start := time.Date(2026, 12, 24, 20, 1, 0, 0, time.UTC)
	end := time.Date(2026, 12, 24, 20, 5, 0, 0, time.UTC)

	entries, err := cli.QueryRange(context.Background(), ports.LogsQuery{
		Service: "checkout",
		Level:   "ERROR",
		Start:   start,
		End:     end,
		Limit:   100,
	})
	if err != nil {
		t.Fatalf("QueryRange error: %v", err)
	}
	if !strings.Contains(seenQuery, `service="checkout"`) || !strings.Contains(seenQuery, `level="ERROR"`) {
		t.Fatalf("unexpected LogQL query: %q", seenQuery)
	}
	if len(entries) != 1 || entries[0].ErrorCode != "PAYMENT_WEBHOOK_TIMEOUT" || entries[0].CorrelationID != "corr-1" {
		t.Fatalf("unexpected entries: %+v", entries)
	}
}

func TestClient_AutomaticJSONLFallback(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	jsonlPath := filepath.Join(tmpDir, "logs.jsonl")
	raw := `{"time":"2026-12-24T20:03:05Z","service":"checkout","level":"ERROR","correlation_id":"corr-fb-1","error_code":"INVENTORY_CIRCUIT_OPEN","msg":"inventory circuit breaker open"}` + "\n" +
		`{"time":"2026-12-24T20:03:06Z","service":"gateway","level":"INFO","correlation_id":"corr-fb-2","msg":"ok"}` + "\n"
	if err := os.WriteFile(jsonlPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	// Failing Loki server triggers automatic fallback to JSONL file reader.
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer badSrv.Close()

	fb, err := loki.NewJSONLReaderFromFile(jsonlPath)
	if err != nil {
		t.Fatalf("NewJSONLReaderFromFile: %v", err)
	}
	cli := loki.NewClient(badSrv.URL, time.Second, fb)

	entries, err := cli.QueryRange(context.Background(), ports.LogsQuery{
		Service: "checkout",
		Level:   "ERROR",
		Start:   time.Date(2026, 12, 24, 20, 1, 0, 0, time.UTC),
		End:     time.Date(2026, 12, 24, 20, 5, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("fallback QueryRange error: %v", err)
	}
	if len(entries) != 1 || entries[0].CorrelationID != "corr-fb-1" {
		t.Fatalf("unexpected fallback entries: %+v", entries)
	}

	// Also verify pure in-memory fallback with nil Loki URL.
	mem := loki.NewInMemoryLogsReader([]domain.LogEntry{
		{Timestamp: time.Date(2026, 12, 24, 20, 3, 10, 0, time.UTC), Service: "inventory", Level: "ERROR", CorrelationID: "corr-mem-1", Message: "db timeout"},
	})
	cli2 := loki.NewClient("", time.Second, mem)
	got2, err := cli2.QueryRange(context.Background(), ports.LogsQuery{CorrelationID: "corr-mem-1"})
	if err != nil || len(got2) != 1 {
		t.Fatalf("in-memory QueryRange failed: got=%+v err=%v", got2, err)
	}
}
