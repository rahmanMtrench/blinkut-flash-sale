// Package prometheus implements ports.MetricsReader against the Prometheus HTTP v1 API.
package prometheus

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
)

const (
	defaultPromTimeout = 3 * time.Second
	maxPromBodyBytes   = 4 << 20
)

// Client queries a Prometheus server via /api/v1/query_range and /api/v1/query.
// Safe for concurrent use by multiple goroutines.
type Client struct {
	baseURL    string
	httpClient *http.Client
}

// NewClient constructs a Prometheus HTTP API client targeting baseURL with the given timeout.
func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = defaultPromTimeout
	}
	return &Client{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

type apiResponse struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Values [][]any           `json:"values,omitempty"`
			Value  []any             `json:"value,omitempty"`
		} `json:"result"`
	} `json:"data"`
}

// QueryRange executes a PromQL range query over [start, end] at step resolution.
func (c *Client) QueryRange(ctx context.Context, promQL string, start, end time.Time, step time.Duration) ([]domain.MetricSeries, error) {
	if c.baseURL == "" {
		return nil, fmt.Errorf("prometheus: base URL not configured")
	}
	if step <= 0 {
		step = 15 * time.Second
	}
	q := url.Values{}
	q.Set("query", promQL)
	q.Set("start", strconv.FormatFloat(float64(start.UnixNano())/1e9, 'f', 3, 64))
	q.Set("end", strconv.FormatFloat(float64(end.UnixNano())/1e9, 'f', 3, 64))
	q.Set("step", strconv.FormatInt(int64(step.Seconds()), 10)+"s")

	endpoint := c.baseURL + "/api/v1/query_range?" + q.Encode()
	return c.doQuery(ctx, endpoint)
}

// QueryInstant executes a PromQL instant query at timestamp ts.
func (c *Client) QueryInstant(ctx context.Context, promQL string, ts time.Time) ([]domain.MetricSeries, error) {
	if c.baseURL == "" {
		return nil, fmt.Errorf("prometheus: base URL not configured")
	}
	q := url.Values{}
	q.Set("query", promQL)
	if !ts.IsZero() {
		q.Set("time", strconv.FormatFloat(float64(ts.UnixNano())/1e9, 'f', 3, 64))
	}
	endpoint := c.baseURL + "/api/v1/query?" + q.Encode()
	return c.doQuery(ctx, endpoint)
}

func (c *Client) doQuery(ctx context.Context, endpoint string) ([]domain.MetricSeries, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("prometheus: build request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("prometheus: request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPromBodyBytes))
	if err != nil {
		return nil, fmt.Errorf("prometheus: read body: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("prometheus: status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed apiResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("prometheus: decode response: %w", err)
	}
	if parsed.Status != "success" {
		return nil, fmt.Errorf("prometheus: api error: %s", parsed.Error)
	}

	out := make([]domain.MetricSeries, 0, len(parsed.Data.Result))
	for _, item := range parsed.Data.Result {
		ms := domain.MetricSeries{Metric: item.Metric}
		if len(item.Values) > 0 {
			for _, pair := range item.Values {
				if pt, ok := parseSamplePair(pair); ok {
					ms.Points = append(ms.Points, pt)
				}
			}
		} else if len(item.Value) == 2 {
			if pt, ok := parseSamplePair(item.Value); ok {
				ms.Points = append(ms.Points, pt)
			}
		}
		out = append(out, ms)
	}
	return out, nil
}

func parseSamplePair(pair []any) (domain.MetricPoint, bool) {
	if len(pair) != 2 {
		return domain.MetricPoint{}, false
	}
	tsFloat, ok := pair[0].(float64)
	if !ok {
		return domain.MetricPoint{}, false
	}
	valStr, ok := pair[1].(string)
	if !ok {
		return domain.MetricPoint{}, false
	}
	val, err := strconv.ParseFloat(valStr, 64)
	if err != nil {
		return domain.MetricPoint{}, false
	}
	sec := int64(tsFloat)
	nsec := int64((tsFloat - float64(sec)) * 1e9)
	return domain.MetricPoint{
		Timestamp: time.Unix(sec, nsec).UTC(),
		Value:     val,
	}, true
}
