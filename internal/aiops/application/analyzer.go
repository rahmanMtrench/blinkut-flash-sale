// Package application implements the AI Ops Copilot diagnostic Analyzer shared by both
// the HTTP Copilot (POST /api/ops/ask) and the Model Context Protocol (MCP) server.
package application

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"golang.org/x/sync/errgroup"
)

const (
	defaultPromStep      = 15 * time.Second
	maxCorrelatedTraces  = 3
	maxSampleCorrIDs     = 10
	maxLogQueryLimit     = 1000
)

// Analyzer orchestrates concurrent Prometheus, Loki/JSONL, and health-probe queries
// to diagnose incidents, trace correlation IDs, and synthesize root-cause explanations.
// Safe for concurrent use by multiple goroutines.
type Analyzer struct {
	metrics ports.MetricsReader
	logs    ports.LogsReader
	synth   ports.Synthesizer
	health  ports.HealthChecker
	clock   ports.Clock
}

// NewAnalyzer constructs an Analyzer with all required ports.
// Returns an error if any dependency is nil.
func NewAnalyzer(
	metrics ports.MetricsReader,
	logs ports.LogsReader,
	synth ports.Synthesizer,
	health ports.HealthChecker,
	clock ports.Clock,
) (*Analyzer, error) {
	if metrics == nil {
		return nil, errors.New("aiops: metrics reader must not be nil")
	}
	if logs == nil {
		return nil, errors.New("aiops: logs reader must not be nil")
	}
	if synth == nil {
		return nil, errors.New("aiops: synthesizer must not be nil")
	}
	if health == nil {
		return nil, errors.New("aiops: health checker must not be nil")
	}
	if clock == nil {
		return nil, errors.New("aiops: clock must not be nil")
	}
	return &Analyzer{
		metrics: metrics,
		logs:    logs,
		synth:   synth,
		health:  health,
		clock:   clock,
	}, nil
}

// Ask parses a natural-language question, queries Prometheus and Loki concurrently via
// errgroup, correlates top correlation_ids across services, and synthesizes a grounded
// root-cause explanation.
func (a *Analyzer) Ask(ctx context.Context, question string) (domain.AskResponse, error) {
	trimmed := strings.TrimSpace(question)
	if trimmed == "" {
		return domain.AskResponse{}, domain.ErrInvalidQuestion
	}

	parsed := domain.ParseQuestion(trimmed, a.clock.Now())
	win := parsed.PrimaryWindow

	report, err := a.QueryErrorSpikes(ctx, win.Start, win.End, parsed.Service)
	if err != nil {
		return domain.AskResponse{}, err
	}

	// If bare HH:MM was asked and UTC window had zero errors/spikes, probe IST (+05:30).
	if parsed.AltISTWindow != nil && report.MetricsSnapshot.ErrorCount == 0 && report.MetricsSnapshot.ErrorRateRPS == 0 {
		altReport, altErr := a.QueryErrorSpikes(ctx, parsed.AltISTWindow.Start, parsed.AltISTWindow.End, parsed.Service)
		if altErr == nil && (altReport.MetricsSnapshot.ErrorCount > 0 || altReport.MetricsSnapshot.ErrorRateRPS > 0) {
			report = altReport
			win = *parsed.AltISTWindow
		}
	}

	traces := a.correlateSamples(ctx, report.SampleCorrelationIDs)
	evidence := domain.DiagnosticEvidence{
		Question:             trimmed,
		Service:              parsed.Service,
		TimeWindow:           win,
		Metrics:              report.MetricsSnapshot,
		TopErrors:            report.TopErrors,
		SampleCorrelationIDs: report.SampleCorrelationIDs,
		CorrelatedTraces:     traces,
		Warnings:             report.Warnings,
	}

	answer, err := a.synth.Synthesize(ctx, trimmed, evidence)
	if err != nil {
		return domain.AskResponse{}, fmt.Errorf("aiops: synthesize answer: %w", err)
	}

	_, corrID := correlation.EnsureContext(ctx)
	evLines := make([]string, 0, len(report.TopErrors))
	for _, g := range report.TopErrors {
		evLines = append(evLines, fmt.Sprintf("%s: %d (%s)", g.Key, g.Count, g.Message))
	}

	return domain.AskResponse{
		Answer:               answer,
		TimeWindow:           win,
		Service:              parsed.Service,
		MetricsSnapshot:      report.MetricsSnapshot,
		TopErrors:            report.TopErrors,
		SampleCorrelationIDs: report.SampleCorrelationIDs,
		CorrelationID:        corrID,
		ToolsUsed:            []string{"query_error_spikes", "trace_correlation_id"},
		Evidence:             evLines,
	}, nil
}

// QueryErrorSpikes inspects Prometheus metrics and ERROR logs in [start, end] for service
// ("all" for cluster-wide), returning grouped errors and a metrics snapshot.
func (a *Analyzer) QueryErrorSpikes(ctx context.Context, start, end time.Time, service string) (domain.SpikeReport, error) {
	if !end.After(start) {
		return domain.SpikeReport{}, domain.ErrInvalidTimeRange
	}
	if strings.TrimSpace(service) == "" {
		service = "all"
	}

	var (
		mu       sync.Mutex
		warnings []string
		snap     domain.MetricSnapshot
		errLogs  []domain.LogEntry
	)
	addWarn := func(w string) {
		mu.Lock()
		warnings = append(warnings, w)
		mu.Unlock()
	}

	svcFilter := ""
	if service != "all" {
		svcFilter = fmt.Sprintf(`service=%q`, service)
	}

	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		entries, err := a.logs.QueryRange(gCtx, ports.LogsQuery{
			Service: service,
			Level:   "ERROR",
			Start:   start,
			End:     end,
			Limit:   maxLogQueryLimit,
		})
		if err != nil {
			addWarn("loki_error_query: " + err.Error())
			return nil
		}
		mu.Lock()
		errLogs = entries
		mu.Unlock()
		return nil
	})

	g.Go(func() error {
		q := promExpr("sum(rate(http_request_errors_total{%s}[1m]))", svcFilter)
		series, err := a.metrics.QueryRange(gCtx, q, start, end, defaultPromStep)
		if err != nil {
			addWarn("prom_error_rate: " + err.Error())
			return nil
		}
		mu.Lock()
		snap.ErrorRateRPS = maxSeriesValue(series)
		mu.Unlock()
		return nil
	})

	g.Go(func() error {
		q := promExpr("histogram_quantile(0.95, sum(rate(http_request_duration_seconds_bucket{%s}[1m])) by (le))", svcFilter)
		series, err := a.metrics.QueryRange(gCtx, q, start, end, defaultPromStep)
		if err != nil {
			addWarn("prom_p95_latency: " + err.Error())
			return nil
		}
		mu.Lock()
		snap.P95LatencySeconds = maxSeriesValue(series)
		mu.Unlock()
		return nil
	})

	g.Go(func() error {
		series, err := a.metrics.QueryRange(gCtx, `sum(rate(http_requests_total{status="429"}[1m]))`, start, end, defaultPromStep)
		if err != nil {
			addWarn("prom_429_rate: " + err.Error())
			return nil
		}
		mu.Lock()
		snap.RateLimit429Rate = maxSeriesValue(series)
		mu.Unlock()
		return nil
	})

	g.Go(func() error {
		series, err := a.metrics.QueryRange(gCtx, `sum(rate(waiting_room_load_shed_total[1m]))`, start, end, defaultPromStep)
		if err != nil {
			return nil
		}
		mu.Lock()
		snap.WaitingRoomShedRate = maxSeriesValue(series)
		mu.Unlock()
		return nil
	})

	g.Go(func() error {
		series, err := a.metrics.QueryRange(gCtx, `max(outbox_lag_seconds)`, start, end, defaultPromStep)
		if err != nil {
			addWarn("prom_outbox_lag: " + err.Error())
			return nil
		}
		mu.Lock()
		snap.OutboxLagSeconds = maxSeriesValue(series)
		mu.Unlock()
		return nil
	})

	g.Go(func() error {
		series, err := a.metrics.QueryRange(gCtx, `histogram_quantile(0.95, sum(rate(catalog_sync_lag_seconds_bucket[1m])) by (le))`, start, end, defaultPromStep)
		if err != nil {
			return nil
		}
		mu.Lock()
		snap.CatalogSyncLagSeconds = maxSeriesValue(series)
		mu.Unlock()
		return nil
	})

	g.Go(func() error {
		series, err := a.metrics.QueryInstant(gCtx, `sum(dlq_messages_total)`, end)
		if err != nil {
			return nil
		}
		mu.Lock()
		snap.DLQTotal = maxSeriesValue(series)
		mu.Unlock()
		return nil
	})

	g.Go(func() error {
		series, err := a.metrics.QueryInstant(gCtx, `gateway_circuit_breaker_state`, end)
		if err != nil {
			return nil
		}
		cbMap := make(map[string]string)
		for _, s := range series {
			ds := s.Metric["downstream"]
			if ds == "" {
				ds = s.Metric["service"]
			}
			if ds != "" && len(s.Points) > 0 {
				cbMap[ds] = circuitStateName(s.Points[len(s.Points)-1].Value)
			}
		}
		if len(cbMap) > 0 {
			mu.Lock()
			snap.CircuitBreakers = cbMap
			mu.Unlock()
		}
		return nil
	})

	_ = g.Wait()

	groups := domain.GroupErrors(errLogs, maxSampleCorrIDs)
	snap.ErrorCount = len(errLogs)

	sampleCorrs := collectSampleCorrelationIDs(groups, maxSampleCorrIDs)

	return domain.SpikeReport{
		Service:              service,
		TimeWindow:           domain.TimeWindow{Start: start, End: end},
		MetricsSnapshot:      snap,
		TopErrors:            groups,
		SampleCorrelationIDs: sampleCorrs,
		Warnings:             warnings,
	}, nil
}

// TraceCorrelationID reconstructs the cross-service timeline for a single correlation_id.
func (a *Analyzer) TraceCorrelationID(ctx context.Context, correlationID string) (domain.CorrelationTrace, error) {
	trimmed := strings.TrimSpace(correlationID)
	if trimmed == "" {
		return domain.CorrelationTrace{}, domain.ErrInvalidCorrelationID
	}

	now := a.clock.Now().UTC()
	entries, err := a.logs.QueryRange(ctx, ports.LogsQuery{
		CorrelationID: trimmed,
		Start:         now.Add(-24 * time.Hour),
		End:           now.Add(5 * time.Minute),
		Limit:         maxLogQueryLimit,
	})
	if err != nil {
		return domain.CorrelationTrace{
			CorrelationID: trimmed,
			Warnings:      []string{"loki_trace_query: " + err.Error()},
		}, nil
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Timestamp.Before(entries[j].Timestamp)
	})

	svcSet := make(map[string]struct{})
	services := make([]string, 0)
	errCount := 0
	for _, e := range entries {
		if e.Service != "" {
			if _, ok := svcSet[e.Service]; !ok {
				svcSet[e.Service] = struct{}{}
				services = append(services, e.Service)
			}
		}
		if strings.EqualFold(e.Level, "ERROR") {
			errCount++
		}
	}

	return domain.CorrelationTrace{
		CorrelationID: trimmed,
		Services:      services,
		TotalEvents:   len(entries),
		ErrorCount:    errCount,
		Timeline:      entries,
	}, nil
}

// GetSystemHealth probes all 6 Blinkut services and snapshots current cluster metrics.
func (a *Analyzer) GetSystemHealth(ctx context.Context) (domain.SystemHealth, error) {
	now := a.clock.Now().UTC()

	var (
		services []domain.ServiceHealth
		report   domain.SpikeReport
		warnings []string
		mu       sync.Mutex
	)

	g, gCtx := errgroup.WithContext(ctx)
	g.Go(func() error {
		res, err := a.health.CheckAll(gCtx)
		if err != nil {
			mu.Lock()
			warnings = append(warnings, "health_check: "+err.Error())
			mu.Unlock()
			return nil
		}
		mu.Lock()
		services = res
		mu.Unlock()
		return nil
	})
	g.Go(func() error {
		rep, err := a.QueryErrorSpikes(gCtx, now.Add(-5*time.Minute), now, "all")
		if err != nil {
			mu.Lock()
			warnings = append(warnings, "metrics_snapshot: "+err.Error())
			mu.Unlock()
			return nil
		}
		mu.Lock()
		report = rep
		mu.Unlock()
		return nil
	})
	_ = g.Wait()

	overall := "healthy"
	upCount := 0
	for _, s := range services {
		if s.Status == "up" {
			upCount++
		}
	}
	if len(services) == 0 || upCount == 0 {
		overall = "unhealthy"
	} else if upCount < len(services) {
		overall = "degraded"
	}

	warnings = append(warnings, report.Warnings...)
	return domain.SystemHealth{
		CheckedAt:       now,
		OverallStatus:   overall,
		Services:        services,
		MetricsSnapshot: report.MetricsSnapshot,
		Warnings:        warnings,
	}, nil
}

func (a *Analyzer) correlateSamples(ctx context.Context, corrIDs []string) []domain.CorrelationTrace {
	limit := len(corrIDs)
	if limit > maxCorrelatedTraces {
		limit = maxCorrelatedTraces
	}
	if limit == 0 {
		return nil
	}

	var mu sync.Mutex
	traces := make([]domain.CorrelationTrace, 0, limit)
	g, gCtx := errgroup.WithContext(ctx)
	for i := 0; i < limit; i++ {
		cid := corrIDs[i]
		g.Go(func() error {
			tr, err := a.TraceCorrelationID(gCtx, cid)
			if err != nil {
				return nil
			}
			mu.Lock()
			traces = append(traces, tr)
			mu.Unlock()
			return nil
		})
	}
	_ = g.Wait()

	sort.Slice(traces, func(i, j int) bool {
		return traces[i].CorrelationID < traces[j].CorrelationID
	})
	return traces
}

func promExpr(tmpl, filter string) string {
	return fmt.Sprintf(tmpl, filter)
}

func maxSeriesValue(series []domain.MetricSeries) float64 {
	best := 0.0
	for _, s := range series {
		for _, pt := range s.Points {
			if pt.Value > best {
				best = pt.Value
			}
		}
	}
	return best
}

func circuitStateName(v float64) string {
	switch int(v) {
	case 0:
		return "CLOSED"
	case 1:
		return "OPEN"
	case 2:
		return "HALF_OPEN"
	default:
		return fmt.Sprintf("UNKNOWN(%.0f)", v)
	}
}

func collectSampleCorrelationIDs(groups []domain.ErrorGroup, max int) []string {
	seen := make(map[string]struct{})
	out := make([]string, 0, max)
	for _, g := range groups {
		for _, cid := range g.SampleCorrelationIDs {
			if _, ok := seen[cid]; ok {
				continue
			}
			seen[cid] = struct{}{}
			out = append(out, cid)
			if len(out) >= max {
				return out
			}
		}
	}
	return out
}
