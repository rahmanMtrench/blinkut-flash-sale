package application_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/llm"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/adapters/loki"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
	"go.uber.org/goleak"
)

type stubClock struct {
	now time.Time
}

func (c stubClock) Now() time.Time { return c.now }

type stubMetrics struct {
	err error
}

func (m stubMetrics) QueryRange(_ context.Context, promQL string, start, _ time.Time, _ time.Duration) ([]domain.MetricSeries, error) {
	if m.err != nil {
		return nil, m.err
	}
	val := 0.0
	switch {
	case strings.Contains(promQL, "http_request_errors_total"):
		val = 15.0
	case strings.Contains(promQL, "http_request_duration_seconds_bucket"):
		val = 2.45
	case strings.Contains(promQL, "429"):
		val = 4.2
	case strings.Contains(promQL, "waiting_room_load_shed_total"):
		val = 1.5
	case strings.Contains(promQL, "outbox_lag_seconds"):
		val = 0.42
	case strings.Contains(promQL, "catalog_sync_lag_seconds_bucket"):
		val = 0.18
	}
	return []domain.MetricSeries{{
		Metric: map[string]string{"service": "checkout"},
		Points: []domain.MetricPoint{{Timestamp: start, Value: val}},
	}}, nil
}

func (m stubMetrics) QueryInstant(_ context.Context, promQL string, ts time.Time) ([]domain.MetricSeries, error) {
	if m.err != nil {
		return nil, m.err
	}
	if strings.Contains(promQL, "gateway_circuit_breaker_state") {
		return []domain.MetricSeries{{
			Metric: map[string]string{"downstream": "inventory"},
			Points: []domain.MetricPoint{{Timestamp: ts, Value: 1}},
		}}, nil
	}
	if strings.Contains(promQL, "dlq_messages_total") {
		return []domain.MetricSeries{{
			Metric: map[string]string{},
			Points: []domain.MetricPoint{{Timestamp: ts, Value: 3}},
		}}, nil
	}
	return nil, nil
}

type stubHealth struct{}

func (stubHealth) CheckAll(_ context.Context) ([]domain.ServiceHealth, error) {
	return []domain.ServiceHealth{
		{Service: "aiops", Status: "up", LatencyMs: 1},
		{Service: "catalog", Status: "up", LatencyMs: 2},
		{Service: "checkout", Status: "up", LatencyMs: 3},
		{Service: "gateway", Status: "up", LatencyMs: 1},
		{Service: "inventory", Status: "up", LatencyMs: 4},
		{Service: "notifier", Status: "up", LatencyMs: 2},
	}, nil
}

func TestAnalyzer_Ask_CheckoutSpikeAt2003_TDD(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	spikeTime := time.Date(2026, 12, 24, 20, 3, 15, 0, time.UTC)
	var logs []domain.LogEntry

	// Inject 42 payment webhook timeouts in checkout at 20:03.
	for i := 0; i < 42; i++ {
		corrID := fmt.Sprintf("corr-pay-%02d", i)
		logs = append(logs, domain.LogEntry{
			Timestamp:     spikeTime.Add(time.Duration(i) * 500 * time.Millisecond),
			Service:       "checkout",
			Level:         "ERROR",
			CorrelationID: corrID,
			ErrorCode:     "PAYMENT_WEBHOOK_TIMEOUT",
			Message:       "payment webhook timed out after 5s",
		})
	}
	// Inject 18 inventory circuit-breaker opens in checkout at 20:03.
	for i := 0; i < 18; i++ {
		corrID := fmt.Sprintf("corr-inv-cb-%02d", i)
		logs = append(logs, domain.LogEntry{
			Timestamp:     spikeTime.Add(time.Duration(i) * 500 * time.Millisecond),
			Service:       "checkout",
			Level:         "ERROR",
			CorrelationID: corrID,
			ErrorCode:     "INVENTORY_CIRCUIT_OPEN",
			Message:       "inventory circuit breaker open",
		})
	}
	// Cross-service trace entries for corr-pay-00 and corr-inv-cb-00.
	logs = append(logs,
		domain.LogEntry{
			Timestamp:     spikeTime.Add(-200 * time.Millisecond),
			Service:       "gateway",
			Level:         "INFO",
			CorrelationID: "corr-pay-00",
			Message:       "POST /api/checkout forwarded",
		},
		domain.LogEntry{
			Timestamp:     spikeTime.Add(-100 * time.Millisecond),
			Service:       "inventory",
			Level:         "ERROR",
			CorrelationID: "corr-inv-cb-00",
			ErrorCode:     "DB_POOL_SATURATED",
			Message:       "inventory pgxpool timeout",
		},
	)

	analyzer, err := application.NewAnalyzer(
		stubMetrics{},
		loki.NewInMemoryLogsReader(logs),
		llm.NewSynthesizer(llm.Config{}),
		stubHealth{},
		stubClock{now: time.Date(2026, 12, 24, 20, 5, 0, 0, time.UTC)},
	)
	if err != nil {
		t.Fatalf("NewAnalyzer error: %v", err)
	}

	resp, err := analyzer.Ask(context.Background(), "why did checkout errors spike at 20:03?")
	if err != nil {
		t.Fatalf("Ask error: %v", err)
	}

	if resp.Service != "checkout" {
		t.Fatalf("Service = %q, want checkout", resp.Service)
	}
	wantStart := time.Date(2026, 12, 24, 20, 1, 0, 0, time.UTC)
	wantEnd := time.Date(2026, 12, 24, 20, 5, 0, 0, time.UTC)
	if !resp.TimeWindow.Start.Equal(wantStart) || !resp.TimeWindow.End.Equal(wantEnd) {
		t.Fatalf("TimeWindow = [%s, %s], want [%s, %s]", resp.TimeWindow.Start, resp.TimeWindow.End, wantStart, wantEnd)
	}
	if len(resp.TopErrors) < 2 {
		t.Fatalf("expected at least 2 TopErrors, got %+v", resp.TopErrors)
	}
	if resp.TopErrors[0].ErrorCode != "PAYMENT_WEBHOOK_TIMEOUT" || resp.TopErrors[0].Count != 42 {
		t.Fatalf("TopErrors[0] = %+v, want PAYMENT_WEBHOOK_TIMEOUT count=42", resp.TopErrors[0])
	}
	if resp.TopErrors[1].ErrorCode != "INVENTORY_CIRCUIT_OPEN" || resp.TopErrors[1].Count != 18 {
		t.Fatalf("TopErrors[1] = %+v, want INVENTORY_CIRCUIT_OPEN count=18", resp.TopErrors[1])
	}
	if len(resp.SampleCorrelationIDs) == 0 {
		t.Fatal("expected SampleCorrelationIDs to be populated")
	}
	for _, token := range []string{"42", "18", "PAYMENT_WEBHOOK_TIMEOUT", "INVENTORY_CIRCUIT_OPEN"} {
		if !strings.Contains(resp.Answer, token) {
			t.Fatalf("Answer %q missing %q", resp.Answer, token)
		}
	}
}

func TestAnalyzer_TraceAndHealthAndDegradedProm(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	ts := time.Date(2026, 12, 24, 20, 3, 0, 0, time.UTC)
	logs := []domain.LogEntry{
		{Timestamp: ts, Service: "gateway", Level: "INFO", CorrelationID: "corr-trace-1", Message: "ingress"},
		{Timestamp: ts.Add(time.Second), Service: "checkout", Level: "ERROR", CorrelationID: "corr-trace-1", ErrorCode: "PAYMENT_WEBHOOK_TIMEOUT", Message: "timeout"},
	}

	analyzer, err := application.NewAnalyzer(
		stubMetrics{err: errors.New("prometheus unreachable")},
		loki.NewInMemoryLogsReader(logs),
		llm.NewSynthesizer(llm.Config{}),
		stubHealth{},
		stubClock{now: ts.Add(time.Minute)},
	)
	if err != nil {
		t.Fatalf("NewAnalyzer error: %v", err)
	}

	trace, err := analyzer.TraceCorrelationID(context.Background(), "corr-trace-1")
	if err != nil {
		t.Fatalf("TraceCorrelationID error: %v", err)
	}
	if trace.TotalEvents != 2 || trace.ErrorCount != 1 || len(trace.Services) != 2 {
		t.Fatalf("unexpected trace: %+v", trace)
	}

	healthRes, err := analyzer.GetSystemHealth(context.Background())
	if err != nil {
		t.Fatalf("GetSystemHealth error: %v", err)
	}
	if len(healthRes.Services) != 6 || healthRes.OverallStatus != "healthy" {
		t.Fatalf("unexpected healthRes: %+v", healthRes)
	}

	// Degraded Prometheus still returns grounded log-based AskResponse.
	resp, err := analyzer.Ask(context.Background(), "why did checkout errors spike at 20:03?")
	if err != nil {
		t.Fatalf("Ask with degraded prometheus failed: %v", err)
	}
	if resp.MetricsSnapshot.ErrorCount != 1 {
		t.Fatalf("ErrorCount = %d, want 1", resp.MetricsSnapshot.ErrorCount)
	}
}
