// Package domain defines pure Go entities, value objects, errors, and deterministic
// question/error-grouping primitives for the Blinkut AI Ops Copilot.
// It has zero external infrastructure dependencies.
package domain

import (
	"errors"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

var (
	// ErrInvalidQuestion indicates a blank or malformed copilot question payload.
	ErrInvalidQuestion = errors.New("aiops: question must not be empty")
	// ErrInvalidTimeRange indicates an invalid or inverted [start, end] query window.
	ErrInvalidTimeRange = errors.New("aiops: end time must be after start time")
	// ErrInvalidCorrelationID indicates an empty correlation ID lookup.
	ErrInvalidCorrelationID = errors.New("aiops: correlation_id must not be empty")
)

const (
	defaultLookbackWindow = 15 * time.Minute
	anchorHalfWidth       = 2 * time.Minute
)

var (
	istZone        = time.FixedZone("IST", 5*3600+30*60)
	timeAnchorRe   = regexp.MustCompile(`(?i)\b(\d{1,2}):(\d{2})(?::(\d{2}))?\s*(am|pm)?\s*(utc|ist|z|\+05:?30)?\b`)
	knownServices  = []string{"checkout", "inventory", "catalog", "gateway", "notifier", "aiops"}
)

// TimeWindow represents an inclusive [Start, End] UTC diagnostic time range.
type TimeWindow struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

// ParsedQuery captures the service focus and resolved time windows extracted from
// a natural-language ops question.
type ParsedQuery struct {
	Question      string
	Service       string
	HasTimeAnchor bool
	PrimaryWindow TimeWindow
	AltISTWindow  *TimeWindow
}

// LogEntry represents a normalized structured log record emitted by Blinkut services.
type LogEntry struct {
	Timestamp     time.Time         `json:"timestamp"`
	Service       string            `json:"service"`
	Level         string            `json:"level"`
	CorrelationID string            `json:"correlation_id,omitempty"`
	ErrorCode     string            `json:"error_code,omitempty"`
	Message       string            `json:"msg"`
	Fields        map[string]string `json:"fields,omitempty"`
}

// MetricPoint is a single timestamped Prometheus sample value.
type MetricPoint struct {
	Timestamp time.Time `json:"timestamp"`
	Value     float64   `json:"value"`
}

// MetricSeries represents a labeled time series returned from a Prometheus range query.
type MetricSeries struct {
	Metric map[string]string `json:"metric"`
	Points []MetricPoint     `json:"points"`
}

// MetricSnapshot summarizes key RED, spike-protection, lag, and resilience metrics
// observed during a diagnostic window.
type MetricSnapshot struct {
	ErrorRateRPS          float64            `json:"error_rate_rps"`
	ErrorCount            int                `json:"error_count"`
	P95LatencySeconds     float64            `json:"p95_latency_seconds"`
	RateLimit429Rate      float64            `json:"rate_limit_429_rate"`
	WaitingRoomShedRate   float64            `json:"waiting_room_shed_rate"`
	OutboxLagSeconds      float64            `json:"outbox_lag_seconds"`
	CatalogSyncLagSeconds float64            `json:"catalog_sync_lag_seconds"`
	DLQTotal              float64            `json:"dlq_total"`
	CircuitBreakers       map[string]string  `json:"circuit_breakers,omitempty"`
	Additional            map[string]float64 `json:"additional,omitempty"`
}

// ErrorGroup aggregates identical or related error log entries by ErrorCode or Message.
type ErrorGroup struct {
	Key                  string   `json:"key"`
	ErrorCode            string   `json:"error_code,omitempty"`
	Message              string   `json:"message"`
	Count                int      `json:"count"`
	Services             []string `json:"services"`
	SampleCorrelationIDs []string `json:"sample_correlation_ids"`
}

// DiagnosticEvidence bundles all Prometheus metrics, grouped error logs, cross-service
// correlation traces, and degraded-source warnings passed to a Synthesizer.
type DiagnosticEvidence struct {
	Question             string             `json:"question"`
	Service              string             `json:"service"`
	TimeWindow           TimeWindow         `json:"time_window"`
	Metrics              MetricSnapshot     `json:"metrics_snapshot"`
	TopErrors            []ErrorGroup       `json:"top_errors"`
	SampleCorrelationIDs []string           `json:"sample_correlation_ids"`
	CorrelatedTraces     []CorrelationTrace `json:"correlated_traces,omitempty"`
	Warnings             []string           `json:"warnings,omitempty"`
}

// SpikeReport is returned by QueryErrorSpikes for MCP and internal diagnostics.
type SpikeReport struct {
	Service              string         `json:"service"`
	TimeWindow           TimeWindow     `json:"time_window"`
	MetricsSnapshot      MetricSnapshot `json:"metrics_snapshot"`
	TopErrors            []ErrorGroup   `json:"top_errors"`
	SampleCorrelationIDs []string       `json:"sample_correlation_ids"`
	Warnings             []string       `json:"warnings,omitempty"`
}

// CorrelationTrace represents all log events across services sharing a correlation_id.
type CorrelationTrace struct {
	CorrelationID string     `json:"correlation_id"`
	Services      []string   `json:"services"`
	TotalEvents   int        `json:"total_events"`
	ErrorCount    int        `json:"error_count"`
	Timeline      []LogEntry `json:"timeline"`
	Warnings      []string   `json:"warnings,omitempty"`
}

// ServiceHealth describes the live health status of a single Blinkut microservice.
type ServiceHealth struct {
	Service   string `json:"service"`
	URL       string `json:"url,omitempty"`
	Status    string `json:"status"`
	LatencyMs int64  `json:"latency_ms"`
	Error     string `json:"error,omitempty"`
}

// SystemHealth aggregates live health checks and key cluster metrics across all 6 services.
type SystemHealth struct {
	CheckedAt       time.Time       `json:"checked_at"`
	OverallStatus   string          `json:"overall_status"`
	Services        []ServiceHealth `json:"services"`
	MetricsSnapshot MetricSnapshot  `json:"metrics_snapshot"`
	Warnings        []string        `json:"warnings,omitempty"`
}

// AskResponse is the HTTP JSON contract for POST /api/ops/ask, satisfying both the
// diagnostic response schema and OpenAPI OpsAskResponse fields.
type AskResponse struct {
	Answer               string         `json:"answer"`
	TimeWindow           TimeWindow     `json:"time_window"`
	Service              string         `json:"service"`
	MetricsSnapshot      MetricSnapshot `json:"metrics_snapshot"`
	TopErrors            []ErrorGroup   `json:"top_errors"`
	SampleCorrelationIDs []string       `json:"sample_correlation_ids"`
	CorrelationID        string         `json:"correlation_id,omitempty"`
	ToolsUsed            []string       `json:"tools_used,omitempty"`
	Evidence             []string       `json:"evidence,omitempty"`
}

// ParseQuestion extracts the target service ("all" if unspecified) and time window
// (±2 minutes around an explicit HH:MM anchor, or last 15 minutes relative to now).
// When a bare HH:MM without timezone is provided, PrimaryWindow uses UTC and AltISTWindow
// provides the corresponding IST (UTC+05:30) window so callers can probe both if needed.
func ParseQuestion(question string, now time.Time) ParsedQuery {
	ref := now.UTC()
	lower := strings.ToLower(question)

	service := "all"
	for _, svc := range knownServices {
		if strings.Contains(lower, svc) {
			service = svc
			break
		}
	}

	m := timeAnchorRe.FindStringSubmatch(question)
	if m == nil {
		return ParsedQuery{
			Question:      strings.TrimSpace(question),
			Service:       service,
			HasTimeAnchor: false,
			PrimaryWindow: TimeWindow{
				Start: ref.Add(-defaultLookbackWindow),
				End:   ref,
			},
		}
	}

	hour, _ := strconv.Atoi(m[1])
	minute, _ := strconv.Atoi(m[2])
	second := 0
	if m[3] != "" {
		second, _ = strconv.Atoi(m[3])
	}
	ampm := strings.ToLower(m[4])
	if ampm == "pm" && hour < 12 {
		hour += 12
	} else if ampm == "am" && hour == 12 {
		hour = 0
	}
	if hour > 23 {
		hour = 23
	}
	if minute > 59 {
		minute = 59
	}
	if second > 59 {
		second = 59
	}

	tz := strings.ToLower(strings.TrimSpace(m[5]))
	switch tz {
	case "ist", "+05:30", "+0530":
		anchor := recentAnchorInZone(ref, istZone, hour, minute, second).UTC()
		return ParsedQuery{
			Question:      strings.TrimSpace(question),
			Service:       service,
			HasTimeAnchor: true,
			PrimaryWindow: TimeWindow{
				Start: anchor.Add(-anchorHalfWidth),
				End:   anchor.Add(anchorHalfWidth),
			},
		}
	case "utc", "z":
		anchor := time.Date(ref.Year(), ref.Month(), ref.Day(), hour, minute, second, 0, time.UTC)
		return ParsedQuery{
			Question:      strings.TrimSpace(question),
			Service:       service,
			HasTimeAnchor: true,
			PrimaryWindow: TimeWindow{
				Start: anchor.Add(-anchorHalfWidth),
				End:   anchor.Add(anchorHalfWidth),
			},
		}
	default:
		utcAnchor := time.Date(ref.Year(), ref.Month(), ref.Day(), hour, minute, second, 0, time.UTC)
		istAnchor := recentAnchorInZone(ref, istZone, hour, minute, second).UTC()
		alt := TimeWindow{
			Start: istAnchor.Add(-anchorHalfWidth),
			End:   istAnchor.Add(anchorHalfWidth),
		}
		return ParsedQuery{
			Question:      strings.TrimSpace(question),
			Service:       service,
			HasTimeAnchor: true,
			PrimaryWindow: TimeWindow{
				Start: utcAnchor.Add(-anchorHalfWidth),
				End:   utcAnchor.Add(anchorHalfWidth),
			},
			AltISTWindow: &alt,
		}
	}
}

// recentAnchorInZone resolves (hour, minute, second) in loc on ref's local date,
// shifting back 24h if the resulting timestamp is more than 6h in the future vs ref.
func recentAnchorInZone(ref time.Time, loc *time.Location, hour, minute, second int) time.Time {
	localRef := ref.In(loc)
	anchor := time.Date(localRef.Year(), localRef.Month(), localRef.Day(), hour, minute, second, 0, loc)
	if anchor.After(ref.Add(6 * time.Hour)) {
		anchor = anchor.AddDate(0, 0, -1)
	}
	return anchor
}

// GroupErrors aggregates log entries by ErrorCode (falling back to Message),
// deduplicates services and up to maxSampleCorrs correlation IDs per group, and
// returns groups sorted descending by Count.
func GroupErrors(entries []LogEntry, maxSampleCorrs int) []ErrorGroup {
	if maxSampleCorrs <= 0 {
		maxSampleCorrs = 5
	}

	type acc struct {
		group   ErrorGroup
		svcSet  map[string]struct{}
		corrSet map[string]struct{}
	}

	byKey := make(map[string]*acc)
	for _, e := range entries {
		key := strings.TrimSpace(e.ErrorCode)
		if key == "" {
			key = strings.TrimSpace(e.Message)
		}
		if key == "" {
			key = "unknown_error"
		}

		bucket, ok := byKey[key]
		if !ok {
			bucket = &acc{
				group: ErrorGroup{
					Key:       key,
					ErrorCode: strings.TrimSpace(e.ErrorCode),
					Message:   strings.TrimSpace(e.Message),
				},
				svcSet:  make(map[string]struct{}),
				corrSet: make(map[string]struct{}),
			}
			byKey[key] = bucket
		}
		bucket.group.Count++
		if bucket.group.Message == "" && e.Message != "" {
			bucket.group.Message = strings.TrimSpace(e.Message)
		}
		if e.Service != "" {
			if _, exists := bucket.svcSet[e.Service]; !exists {
				bucket.svcSet[e.Service] = struct{}{}
				bucket.group.Services = append(bucket.group.Services, e.Service)
			}
		}
		if e.CorrelationID != "" && len(bucket.group.SampleCorrelationIDs) < maxSampleCorrs {
			if _, exists := bucket.corrSet[e.CorrelationID]; !exists {
				bucket.corrSet[e.CorrelationID] = struct{}{}
				bucket.group.SampleCorrelationIDs = append(bucket.group.SampleCorrelationIDs, e.CorrelationID)
			}
		}
	}

	out := make([]ErrorGroup, 0, len(byKey))
	for _, b := range byKey {
		sort.Strings(b.group.Services)
		out = append(out, b.group)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count != out[j].Count {
			return out[i].Count > out[j].Count
		}
		return out[i].Key < out[j].Key
	})
	return out
}
