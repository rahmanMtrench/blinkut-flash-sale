// Package ports defines the outbound dependency interfaces (Prometheus, Loki,
// LLM synthesizer, service health checker, and clock) for the AI Ops Copilot.
package ports

import (
	"context"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
)

// LogsQuery specifies filters for querying structured service logs over a time window.
type LogsQuery struct {
	Service       string
	Level         string
	CorrelationID string
	Start         time.Time
	End           time.Time
	Limit         int
}

// MetricsReader queries Prometheus-compatible time-series metrics.
type MetricsReader interface {
	QueryRange(ctx context.Context, promQL string, start, end time.Time, step time.Duration) ([]domain.MetricSeries, error)
	QueryInstant(ctx context.Context, promQL string, ts time.Time) ([]domain.MetricSeries, error)
}

// LogsReader queries structured logs from Loki or a fallback JSONL/in-memory store.
type LogsReader interface {
	QueryRange(ctx context.Context, q LogsQuery) ([]domain.LogEntry, error)
}

// Synthesizer produces a human-readable root-cause explanation from gathered evidence.
type Synthesizer interface {
	Synthesize(ctx context.Context, question string, evidence domain.DiagnosticEvidence) (string, error)
}

// HealthChecker probes the /healthz endpoints of all Blinkut microservices.
type HealthChecker interface {
	CheckAll(ctx context.Context) ([]domain.ServiceHealth, error)
}

// Clock provides current UTC time for deterministic testing.
type Clock interface {
	Now() time.Time
}
