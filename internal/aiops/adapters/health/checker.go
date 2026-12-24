// Package health implements ports.HealthChecker by probing /healthz across all
// Blinkut microservices concurrently via errgroup.
package health

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/aiops/domain"
	"golang.org/x/sync/errgroup"
)

const defaultProbeTimeout = 500 * time.Millisecond

// Checker probes /healthz endpoints concurrently. Safe for concurrent use.
type Checker struct {
	services   map[string]string
	timeout    time.Duration
	httpClient *http.Client
}

// NewChecker constructs a Checker for the given service -> baseURL map.
func NewChecker(services map[string]string, timeout time.Duration) *Checker {
	if timeout <= 0 {
		timeout = defaultProbeTimeout
	}
	copied := make(map[string]string, len(services))
	for k, v := range services {
		copied[k] = strings.TrimRight(strings.TrimSpace(v), "/")
	}
	return &Checker{
		services: copied,
		timeout:  timeout,
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

// CheckAll probes all configured services concurrently and returns sorted ServiceHealth entries.
func (c *Checker) CheckAll(ctx context.Context) ([]domain.ServiceHealth, error) {
	if len(c.services) == 0 {
		return nil, nil
	}

	var mu sync.Mutex
	results := make([]domain.ServiceHealth, 0, len(c.services))

	g, gCtx := errgroup.WithContext(ctx)
	for name, baseURL := range c.services {
		name, baseURL := name, baseURL
		g.Go(func() error {
			res := c.probeOne(gCtx, name, baseURL)
			mu.Lock()
			results = append(results, res)
			mu.Unlock()
			return nil
		})
	}
	_ = g.Wait()

	sort.Slice(results, func(i, j int) bool {
		return results[i].Service < results[j].Service
	})
	return results, nil
}

func (c *Checker) probeOne(ctx context.Context, name, baseURL string) domain.ServiceHealth {
	start := time.Now()
	if baseURL == "" {
		return domain.ServiceHealth{
			Service: name,
			Status:  "down",
			Error:   "url not configured",
		}
	}

	probeCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, baseURL+"/healthz", nil)
	if err != nil {
		return domain.ServiceHealth{
			Service: name,
			URL:     baseURL,
			Status:  "down",
			Error:   err.Error(),
		}
	}
	resp, err := c.httpClient.Do(req)
	latMs := time.Since(start).Milliseconds()
	if err != nil {
		return domain.ServiceHealth{
			Service:   name,
			URL:       baseURL,
			Status:    "down",
			LatencyMs: latMs,
			Error:     err.Error(),
		}
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return domain.ServiceHealth{
			Service:   name,
			URL:       baseURL,
			Status:    "up",
			LatencyMs: latMs,
		}
	}
	return domain.ServiceHealth{
		Service:   name,
		URL:       baseURL,
		Status:    "down",
		LatencyMs: latMs,
		Error:     fmt.Sprintf("http %d", resp.StatusCode),
	}
}
