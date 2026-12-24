// Package loki implements ports.LogsReader against the Grafana Loki HTTP API
// with automatic fallback to an in-memory or JSONL file log reader.
package loki

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/ports"
)

const (
	defaultLokiTimeout = 3 * time.Second
	defaultLogLimit    = 500
	maxLokiBodyBytes   = 8 << 20
)

// Client queries Loki /loki/api/v1/query_range and transparently falls back to
// fallback when Loki is unconfigured or unreachable. Safe for concurrent use.
type Client struct {
	baseURL    string
	httpClient *http.Client
	fallback   ports.LogsReader
}

// NewClient constructs a Loki HTTP client with optional fallback LogsReader.
func NewClient(baseURL string, timeout time.Duration, fallback ports.LogsReader) *Client {
	if timeout <= 0 {
		timeout = defaultLokiTimeout
	}
	return &Client{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		httpClient: &http.Client{
			Timeout: timeout,
		},
		fallback: fallback,
	}
}

type lokiRangeResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Stream map[string]string `json:"stream"`
			Values [][]string        `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// QueryRange executes a LogQL range query against Loki, automatically falling back
// to the configured JSONL/in-memory reader if Loki is unavailable.
func (c *Client) QueryRange(ctx context.Context, q ports.LogsQuery) ([]domain.LogEntry, error) {
	if c.baseURL == "" {
		if c.fallback != nil {
			return c.fallback.QueryRange(ctx, q)
		}
		return nil, fmt.Errorf("loki: base URL and fallback reader are both nil")
	}

	entries, err := c.queryHTTP(ctx, q)
	if err != nil {
		if c.fallback != nil {
			return c.fallback.QueryRange(ctx, q)
		}
		return nil, err
	}
	return entries, nil
}

func (c *Client) queryHTTP(ctx context.Context, q ports.LogsQuery) ([]domain.LogEntry, error) {
	limit := q.Limit
	if limit <= 0 {
		limit = defaultLogLimit
	}
	params := url.Values{}
	params.Set("query", buildLogQL(q))
	params.Set("limit", strconv.Itoa(limit))
	if !q.Start.IsZero() {
		params.Set("start", strconv.FormatInt(q.Start.UTC().UnixNano(), 10))
	}
	if !q.End.IsZero() {
		params.Set("end", strconv.FormatInt(q.End.UTC().UnixNano(), 10))
	}
	params.Set("direction", "BACKWARD")

	endpoint := c.baseURL + "/loki/api/v1/query_range?" + params.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("loki: build request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("loki: request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxLokiBodyBytes))
	if err != nil {
		return nil, fmt.Errorf("loki: read body: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("loki: status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed lokiRangeResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("loki: decode response: %w", err)
	}
	if parsed.Status != "success" {
		return nil, fmt.Errorf("loki: non-success status %q", parsed.Status)
	}

	out := make([]domain.LogEntry, 0)
	for _, stream := range parsed.Data.Result {
		for _, pair := range stream.Values {
			if len(pair) != 2 {
				continue
			}
			entry := parseLogLine(pair[1], pair[0], stream.Stream)
			out = append(out, entry)
		}
	}
	return out, nil
}

func buildLogQL(q ports.LogsQuery) string {
	var selectors []string
	if q.Service != "" && q.Service != "all" {
		selectors = append(selectors, fmt.Sprintf(`service=%q`, q.Service))
	}
	if q.Level != "" {
		selectors = append(selectors, fmt.Sprintf(`level=%q`, strings.ToUpper(q.Level)))
	}
	if q.CorrelationID != "" {
		selectors = append(selectors, fmt.Sprintf(`correlation_id=%q`, q.CorrelationID))
	}
	if len(selectors) == 0 {
		selectors = append(selectors, `service=~".+"`)
	}
	return "{" + strings.Join(selectors, ", ") + "}"
}

func parseLogLine(line, nsStr string, stream map[string]string) domain.LogEntry {
	entry := domain.LogEntry{
		Service:       stream["service"],
		Level:         stream["level"],
		CorrelationID: stream["correlation_id"],
	}
	if ns, err := strconv.ParseInt(nsStr, 10, 64); err == nil {
		entry.Timestamp = time.Unix(0, ns).UTC()
	}

	var raw map[string]any
	if err := json.Unmarshal([]byte(line), &raw); err != nil {
		entry.Message = strings.TrimSpace(line)
		return entry
	}

	if v, ok := raw["time"].(string); ok {
		if ts, err := time.Parse(time.RFC3339Nano, v); err == nil {
			entry.Timestamp = ts.UTC()
		}
	} else if v, ok := raw["timestamp"].(string); ok {
		if ts, err := time.Parse(time.RFC3339Nano, v); err == nil {
			entry.Timestamp = ts.UTC()
		}
	}
	if v, ok := raw["service"].(string); ok && v != "" {
		entry.Service = v
	}
	if v, ok := raw["level"].(string); ok && v != "" {
		entry.Level = strings.ToUpper(v)
	}
	if v, ok := raw["correlation_id"].(string); ok && v != "" {
		entry.CorrelationID = v
	}
	if v, ok := raw["error_code"].(string); ok && v != "" {
		entry.ErrorCode = v
	}
	if v, ok := raw["msg"].(string); ok {
		entry.Message = v
	} else if v, ok := raw["message"].(string); ok {
		entry.Message = v
	}
	if entry.Message == "" {
		if v, ok := raw["error"].(string); ok {
			entry.Message = v
		}
	}

	fields := make(map[string]string)
	for k, v := range raw {
		switch k {
		case "time", "timestamp", "service", "level", "correlation_id", "error_code", "msg", "message":
			continue
		default:
			if s, ok := v.(string); ok {
				fields[k] = s
			} else if b, err := json.Marshal(v); err == nil {
				fields[k] = string(b)
			}
		}
	}
	if len(fields) > 0 {
		entry.Fields = fields
	}
	return entry
}

// MemoryLogsReader is a thread-safe in-memory/JSONL implementation of ports.LogsReader.
type MemoryLogsReader struct {
	mu      sync.RWMutex
	entries []domain.LogEntry
}

// NewInMemoryLogsReader constructs a MemoryLogsReader pre-seeded with entries.
func NewInMemoryLogsReader(entries []domain.LogEntry) *MemoryLogsReader {
	copied := make([]domain.LogEntry, len(entries))
	copy(copied, entries)
	return &MemoryLogsReader{entries: copied}
}

// NewJSONLReaderFromFile reads newline-delimited JSON log records from path.
func NewJSONLReaderFromFile(path string) (*MemoryLogsReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("loki fallback: open %q: %w", path, err)
	}
	defer f.Close()

	var entries []domain.LogEntry
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		entries = append(entries, parseLogLine(line, "", nil))
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("loki fallback: scan %q: %w", path, err)
	}
	return NewInMemoryLogsReader(entries), nil
}

// QueryRange filters in-memory/JSONL log entries using the exact same semantics as Loki.
func (m *MemoryLogsReader) QueryRange(ctx context.Context, q ports.LogsQuery) ([]domain.LogEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	limit := q.Limit
	if limit <= 0 {
		limit = defaultLogLimit
	}

	out := make([]domain.LogEntry, 0)
	for _, e := range m.entries {
		if q.Service != "" && q.Service != "all" && !strings.EqualFold(e.Service, q.Service) {
			continue
		}
		if q.Level != "" && !strings.EqualFold(e.Level, q.Level) {
			continue
		}
		if q.CorrelationID != "" && e.CorrelationID != q.CorrelationID {
			continue
		}
		if !q.Start.IsZero() && e.Timestamp.Before(q.Start) {
			continue
		}
		if !q.End.IsZero() && e.Timestamp.After(q.End) {
			continue
		}
		out = append(out, e)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}
