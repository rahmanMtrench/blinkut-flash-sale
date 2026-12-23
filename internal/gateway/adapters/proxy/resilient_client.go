// Package proxy implements per-downstream-service resilient HTTP clients combining
// independent concurrency bulkheads, CLOSED/OPEN/HALF_OPEN circuit breakers, and strict timeouts.
package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
)

const (
	defaultFailureThreshold  = 5
	defaultSuccessThreshold  = 2
	defaultOpenDuration      = 10 * time.Second
	defaultHalfOpenMaxProbes = 2
	defaultMaxConcurrent     = 128
	defaultRequestTimeout    = 2 * time.Second
)

// CircuitBreakerConfig configures failure/success thresholds and open-state cooldown.
type CircuitBreakerConfig struct {
	FailureThreshold  int
	SuccessThreshold  int
	OpenDuration      time.Duration
	HalfOpenMaxProbes int
	Now               func() time.Time
}

// CircuitBreaker implements a thread-safe CLOSED -> OPEN -> HALF_OPEN state machine.
type CircuitBreaker struct {
	cfg CircuitBreakerConfig

	mu                  sync.Mutex
	state               domain.CircuitState
	consecutiveFailures int
	halfOpenSuccesses   int
	halfOpenInFlight    int
	openUntil           time.Time
}

// NewCircuitBreaker constructs a CircuitBreaker in the CLOSED state.
func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = defaultFailureThreshold
	}
	if cfg.SuccessThreshold <= 0 {
		cfg.SuccessThreshold = defaultSuccessThreshold
	}
	if cfg.OpenDuration <= 0 {
		cfg.OpenDuration = defaultOpenDuration
	}
	if cfg.HalfOpenMaxProbes <= 0 {
		cfg.HalfOpenMaxProbes = defaultHalfOpenMaxProbes
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &CircuitBreaker{
		cfg:   cfg,
		state: domain.StateClosed,
	}
}

// State returns the current CircuitState (evaluating OPEN -> HALF_OPEN cooldown expiry).
func (cb *CircuitBreaker) State() domain.CircuitState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == domain.StateOpen && !cb.cfg.Now().Before(cb.openUntil) {
		cb.state = domain.StateHalfOpen
		cb.halfOpenSuccesses = 0
		cb.halfOpenInFlight = 0
	}
	return cb.state
}

// Allow checks if a request may proceed, returning (finishCallback, true) or (nil, false).
func (cb *CircuitBreaker) Allow() (func(success bool), bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.cfg.Now()
	if cb.state == domain.StateOpen {
		if now.Before(cb.openUntil) {
			return nil, false
		}
		cb.state = domain.StateHalfOpen
		cb.halfOpenSuccesses = 0
		cb.halfOpenInFlight = 0
	}

	if cb.state == domain.StateHalfOpen {
		if cb.halfOpenInFlight >= cb.cfg.HalfOpenMaxProbes {
			return nil, false
		}
		cb.halfOpenInFlight++
		var once sync.Once
		return func(success bool) {
			once.Do(func() {
				cb.recordHalfOpen(success)
			})
		}, true
	}

	var once sync.Once
	return func(success bool) {
		once.Do(func() {
			cb.recordClosed(success)
		})
	}, true
}

func (cb *CircuitBreaker) recordClosed(success bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state != domain.StateClosed {
		return
	}
	if success {
		cb.consecutiveFailures = 0
		return
	}
	cb.consecutiveFailures++
	if cb.consecutiveFailures >= cb.cfg.FailureThreshold {
		cb.state = domain.StateOpen
		cb.openUntil = cb.cfg.Now().Add(cb.cfg.OpenDuration)
		cb.consecutiveFailures = 0
	}
}

func (cb *CircuitBreaker) recordHalfOpen(success bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.halfOpenInFlight > 0 {
		cb.halfOpenInFlight--
	}
	if cb.state != domain.StateHalfOpen {
		return
	}
	if !success {
		cb.state = domain.StateOpen
		cb.openUntil = cb.cfg.Now().Add(cb.cfg.OpenDuration)
		cb.halfOpenSuccesses = 0
		return
	}
	cb.halfOpenSuccesses++
	if cb.halfOpenSuccesses >= cb.cfg.SuccessThreshold {
		cb.state = domain.StateClosed
		cb.consecutiveFailures = 0
		cb.halfOpenSuccesses = 0
	}
}

// ClientConfig configures a per-service ResilientClient.
type ClientConfig struct {
	ServiceName   string
	BaseURL       string
	Timeout       time.Duration
	MaxConcurrent int
	Breaker       CircuitBreakerConfig
	InternalAuth  *auth.InternalAuth
	HTTPClient    *http.Client
	Registerer    prometheus.Registerer
}

// ResilientClient wraps HTTP calls to a single downstream microservice with an
// independent concurrency bulkhead, CircuitBreaker, and strict context timeout.
type ResilientClient struct {
	serviceName  string
	baseURL      *url.URL
	timeout      time.Duration
	bulkhead     chan struct{}
	breaker      *CircuitBreaker
	internalAuth *auth.InternalAuth
	httpClient   *http.Client
	cbGauge      prometheus.Gauge
	bhRejected   prometheus.Counter
}

// NewResilientClient constructs a ResilientClient for a single downstream service.
func NewResilientClient(cfg ClientConfig) (*ResilientClient, error) {
	parsed, err := url.Parse(strings.TrimRight(cfg.BaseURL, "/"))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("proxy: invalid base URL %q", cfg.BaseURL)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultRequestTimeout
	}
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = defaultMaxConcurrent
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{
			Timeout: cfg.Timeout + 500*time.Millisecond,
		}
	}
	if cfg.Registerer == nil {
		cfg.Registerer = prometheus.DefaultRegisterer
	}

	cbGauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        "gateway_circuit_breaker_state",
		Help:        "Circuit breaker state (0=CLOSED, 1=OPEN, 2=HALF_OPEN).",
		ConstLabels: prometheus.Labels{"downstream": cfg.ServiceName},
	})
	bhRejected := prometheus.NewCounter(prometheus.CounterOpts{
		Name:        "gateway_bulkhead_rejected_total",
		Help:        "Total requests rejected by downstream concurrency bulkhead.",
		ConstLabels: prometheus.Labels{"downstream": cfg.ServiceName},
	})
	for _, col := range []prometheus.Collector{cbGauge, bhRejected} {
		if err := cfg.Registerer.Register(col); err != nil {
			var already prometheus.AlreadyRegisteredError
			if !errors.As(err, &already) {
				return nil, fmt.Errorf("proxy: register metric for %s: %w", cfg.ServiceName, err)
			}
		}
	}

	return &ResilientClient{
		serviceName:  cfg.ServiceName,
		baseURL:      parsed,
		timeout:      cfg.Timeout,
		bulkhead:     make(chan struct{}, cfg.MaxConcurrent),
		breaker:      NewCircuitBreaker(cfg.Breaker),
		internalAuth: cfg.InternalAuth,
		httpClient:   cfg.HTTPClient,
		cbGauge:      cbGauge,
		bhRejected:   bhRejected,
	}, nil
}

// Forward executes an outbound HTTP request against the configured downstream service,
// enforcing bulkhead capacity, circuit breaker state, strict timeout, X-Correlation-ID,
// and X-Internal-Auth + X-User-ID forwarding when authenticated.
func (c *ResilientClient) Forward(ctx context.Context, inReq *http.Request) (*http.Response, error) {
	finishCB, allowed := c.breaker.Allow()
	c.cbGauge.Set(float64(c.breaker.State()))
	if !allowed {
		return nil, domain.ErrCircuitOpen
	}

	select {
	case c.bulkhead <- struct{}{}:
		defer func() { <-c.bulkhead }()
	default:
		c.bhRejected.Inc()
		finishCB(false)
		c.cbGauge.Set(float64(c.breaker.State()))
		return nil, domain.ErrBulkheadFull
	}

	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	var bodyBytes []byte
	if inReq.Body != nil {
		var err error
		bodyBytes, err = io.ReadAll(inReq.Body)
		if err != nil {
			return nil, fmt.Errorf("proxy: read request body: %w", err)
		}
	}

	targetURL := *c.baseURL
	targetURL.Path = inReq.URL.Path
	targetURL.RawQuery = inReq.URL.RawQuery

	var bodyReader io.Reader
	if len(bodyBytes) > 0 {
		bodyReader = bytes.NewReader(bodyBytes)
	}
	outReq, err := http.NewRequestWithContext(reqCtx, inReq.Method, targetURL.String(), bodyReader)
	if err != nil {
		return nil, fmt.Errorf("proxy: build downstream request: %w", err)
	}

	copyHeaderIfSet(inReq.Header, outReq.Header, "Content-Type")
	copyHeaderIfSet(inReq.Header, outReq.Header, "Authorization")
	copyHeaderIfSet(inReq.Header, outReq.Header, "Idempotency-Key")
	copyHeaderIfSet(inReq.Header, outReq.Header, auth.HeaderXSignature)
	copyHeaderIfSet(inReq.Header, outReq.Header, "X-Mock-Payment-Fail")
	correlation.InjectHTTP(reqCtx, outReq)

	if c.internalAuth != nil {
		if uid, ok := auth.UserIDFromContext(ctx); ok {
			outReq.Header.Set(auth.HeaderXInternalAuth, c.internalAuth.Sign("gateway", time.Now()))
			outReq.Header.Set("X-User-ID", uid)
		}
	}

	resp, err := c.httpClient.Do(outReq)
	if err != nil {
		finishCB(false)
		c.cbGauge.Set(float64(c.breaker.State()))
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
			return nil, domain.ErrUpstreamTimeout
		}
		return nil, fmt.Errorf("%w: %v", domain.ErrUpstreamUnavailable, err)
	}

	// Only 5xx responses indicate downstream health failure; 4xx are client business outcomes.
	if resp.StatusCode >= http.StatusInternalServerError {
		finishCB(false)
	} else {
		finishCB(true)
	}
	c.cbGauge.Set(float64(c.breaker.State()))
	return resp, nil
}

func copyHeaderIfSet(src, dst http.Header, key string) {
	if v := src.Get(key); v != "" {
		dst.Set(key, v)
	}
}
