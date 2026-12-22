// Package payment implements PaymentProvider adapters for the Blinkut Checkout Service.
package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/httpx"
)

const (
	defaultNumWorkers     = 16
	defaultQueueCapacity  = 1024
	defaultMinDelay       = 300 * time.Millisecond
	defaultMaxDelay       = 700 * time.Millisecond
	defaultWebhookTimeout = 3 * time.Second
	defaultMaxRetries     = 3
	defaultBaseBackoff    = 50 * time.Millisecond
)

// PaymentJob represents an asynchronous payment settlement task queued for the
// MockProvider worker pool.
type PaymentJob struct {
	WebhookID       string
	OrderID         string
	ReservationID   string
	UserID          string
	AmountCents     int64
	PaymentIntentID string
	ForceFail       bool
	CorrelationID   string
}

// MockConfig configures MockProvider worker pool behavior, delay bounds, failure injection,
// and signed callback delivery.
type MockConfig struct {
	AutoWebhook   bool
	MinDelay      time.Duration
	MaxDelay      time.Duration
	FailureRate   float64
	WebhookSecret string
	WebhookURL    string
	NumWorkers    int
	QueueSize     int
	HTTPTimeout   time.Duration
	MaxRetries    int
	BaseBackoff   time.Duration
	Logger        *slog.Logger
}

// MockConfigFromEnv constructs MockConfig from standard environment variables:
// MOCK_PAYMENT_AUTO_WEBHOOK (default true), MOCK_PAYMENT_MIN_DELAY_MS (default 300),
// MOCK_PAYMENT_MAX_DELAY_MS (default 700), MOCK_PAYMENT_FAILURE_RATE (default 0.0),
// PAYMENT_WEBHOOK_SECRET (default whsec_aiopen_r2_test), and PAYMENT_WEBHOOK_URL.
func MockConfigFromEnv(defaultWebhookURL string, log *slog.Logger) MockConfig {
	autoWebhook := true
	if raw := strings.TrimSpace(os.Getenv("MOCK_PAYMENT_AUTO_WEBHOOK")); raw != "" {
		if parsed, err := strconv.ParseBool(raw); err == nil {
			autoWebhook = parsed
		}
	}

	minDelay := defaultMinDelay
	if raw := strings.TrimSpace(os.Getenv("MOCK_PAYMENT_MIN_DELAY_MS")); raw != "" {
		if ms, err := strconv.Atoi(raw); err == nil && ms >= 0 {
			minDelay = time.Duration(ms) * time.Millisecond
		}
	}

	maxDelay := defaultMaxDelay
	if raw := strings.TrimSpace(os.Getenv("MOCK_PAYMENT_MAX_DELAY_MS")); raw != "" {
		if ms, err := strconv.Atoi(raw); err == nil && ms >= 0 {
			maxDelay = time.Duration(ms) * time.Millisecond
		}
	}
	if maxDelay < minDelay {
		maxDelay = minDelay
	}

	failureRate := 0.0
	if raw := strings.TrimSpace(os.Getenv("MOCK_PAYMENT_FAILURE_RATE")); raw != "" {
		if f, err := strconv.ParseFloat(raw, 64); err == nil && f >= 0 && f <= 1 {
			failureRate = f
		}
	}

	secret := os.Getenv("PAYMENT_WEBHOOK_SECRET")
	if secret == "" {
		secret = auth.DefaultWebhookSecret
	}

	webhookURL := os.Getenv("PAYMENT_WEBHOOK_URL")
	if webhookURL == "" {
		webhookURL = defaultWebhookURL
	}

	return MockConfig{
		AutoWebhook:   autoWebhook,
		MinDelay:      minDelay,
		MaxDelay:      maxDelay,
		FailureRate:   failureRate,
		WebhookSecret: secret,
		WebhookURL:    webhookURL,
		NumWorkers:    defaultNumWorkers,
		QueueSize:     defaultQueueCapacity,
		HTTPTimeout:   defaultWebhookTimeout,
		MaxRetries:    defaultMaxRetries,
		BaseBackoff:   defaultBaseBackoff,
		Logger:        log,
	}
}

// MockProvider implements ports.PaymentProvider with a decoupled 16-worker pool reading
// from a buffered channel (capacity 1024) and dispatching HMAC-SHA256 signed webhooks.
type MockProvider struct {
	cfg         MockConfig
	paymentJobs chan PaymentJob
	httpClient  *http.Client
	webhookAuth *auth.WebhookAuth

	mu        sync.RWMutex
	closed    bool
	startOnce sync.Once
	closeOnce sync.Once
	wg        sync.WaitGroup
	refunds   atomic.Int64
}

// NewMockProvider constructs a MockProvider configured by cfg.
// Call Start(ctx) to launch the 16-worker pool and Close(ctx) on shutdown.
func NewMockProvider(cfg MockConfig) *MockProvider {
	if cfg.NumWorkers <= 0 {
		cfg.NumWorkers = defaultNumWorkers
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = defaultQueueCapacity
	}
	if cfg.MinDelay < 0 {
		cfg.MinDelay = 0
	}
	if cfg.MaxDelay < cfg.MinDelay {
		cfg.MaxDelay = cfg.MinDelay
	}
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = defaultWebhookTimeout
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = defaultMaxRetries
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = defaultBaseBackoff
	}
	if cfg.WebhookSecret == "" {
		cfg.WebhookSecret = auth.DefaultWebhookSecret
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &MockProvider{
		cfg:         cfg,
		paymentJobs: make(chan PaymentJob, cfg.QueueSize),
		httpClient:  httpx.NewClient(cfg.HTTPTimeout),
		webhookAuth: auth.NewWebhookAuth(cfg.WebhookSecret, 5*time.Minute),
	}
}

// Start launches NumWorkers (16) background worker goroutines consuming paymentJobs.
// Safe to call multiple times; subsequent calls are no-ops.
func (p *MockProvider) Start(ctx context.Context) {
	p.startOnce.Do(func() {
		for i := 0; i < p.cfg.NumWorkers; i++ {
			p.wg.Add(1)
			go p.runWorker(ctx)
		}
	})
}

// Close stops accepting new jobs, closes paymentJobs, and waits for all workers to drain
// or until ctx expires.
func (p *MockProvider) Close(ctx context.Context) error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.paymentJobs)
		p.mu.Unlock()
	})
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// InitiatePayment generates a payment_intent_id and, if AutoWebhook is enabled, enqueues a
// PaymentJob onto the buffered paymentJobs channel for asynchronous callback delivery.
func (p *MockProvider) InitiatePayment(ctx context.Context, req ports.PaymentInitiationRequest) (ports.PaymentInitiationResult, error) {
	if err := ctx.Err(); err != nil {
		return ports.PaymentInitiationResult{}, err
	}
	intentID := "pi_" + uuid.NewString()
	corrID, _ := correlation.FromContext(ctx)

	p.cfg.Logger.InfoContext(ctx, "payment initiation recorded",
		slog.String("order_id", req.OrderID),
		slog.String("payment_intent_id", intentID),
		slog.Int64("amount_cents", req.AmountCents),
		slog.Bool("auto_webhook", p.cfg.AutoWebhook),
	)

	if !p.cfg.AutoWebhook || strings.TrimSpace(p.cfg.WebhookURL) == "" {
		return ports.PaymentInitiationResult{PaymentIntentID: intentID}, nil
	}

	job := PaymentJob{
		WebhookID:       "wh_" + uuid.NewString(),
		OrderID:         req.OrderID,
		ReservationID:   req.ReservationID,
		UserID:          req.UserID,
		AmountCents:     req.AmountCents,
		PaymentIntentID: intentID,
		ForceFail:       req.ForceFail,
		CorrelationID:   corrID,
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ports.PaymentInitiationResult{}, errors.New("payment: mock provider is closed")
	}

	select {
	case p.paymentJobs <- job:
		return ports.PaymentInitiationResult{PaymentIntentID: intentID}, nil
	case <-ctx.Done():
		return ports.PaymentInitiationResult{}, ctx.Err()
	}
}

// InitiateRefund records an asynchronous refund for a late payment arriving after TTL expiry.
func (p *MockProvider) InitiateRefund(ctx context.Context, req ports.RefundRequest) error {
	p.refunds.Add(1)
	p.cfg.Logger.InfoContext(ctx, "mock refund enqueued",
		slog.String("order_id", req.OrderID),
		slog.String("payment_intent_id", req.PaymentIntentID),
		slog.Int64("amount_cents", req.AmountCents),
		slog.String("reason", req.Reason),
	)
	return nil
}

// RefundCount returns the number of mock refunds enqueued (useful for tests/metrics).
func (p *MockProvider) RefundCount() int64 {
	return p.refunds.Load()
}

func (p *MockProvider) runWorker(ctx context.Context) {
	defer p.wg.Done()
	for job := range p.paymentJobs {
		p.deliverWebhook(ctx, job)
	}
}

func (p *MockProvider) deliverWebhook(ctx context.Context, job PaymentJob) {
	delay := p.pickDelay()
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}

	status := "succeeded"
	reason := ""
	if job.ForceFail || (p.cfg.FailureRate > 0 && rand.Float64() < p.cfg.FailureRate) {
		status = "failed"
		reason = "mock_payment_declined"
	}

	payloadMap := map[string]any{
		"webhook_id": job.WebhookID,
		"order_id":   job.OrderID,
		"payment_id": job.PaymentIntentID,
		"status":     status,
	}
	if reason != "" {
		payloadMap["reason"] = reason
	}
	rawBody, err := json.Marshal(payloadMap)
	if err != nil {
		return
	}

	jobCtx := context.WithoutCancel(ctx)
	if job.CorrelationID != "" {
		jobCtx = correlation.WithContext(jobCtx, job.CorrelationID)
	}

	for attempt := 0; attempt <= p.cfg.MaxRetries; attempt++ {
		if ctx.Err() != nil {
			return
		}
		sig := p.webhookAuth.Sign(time.Now().UTC(), rawBody)
		reqCtx, cancel := context.WithTimeout(jobCtx, p.cfg.HTTPTimeout)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, p.cfg.WebhookURL, bytes.NewReader(rawBody))
		if err != nil {
			cancel()
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderXSignature, sig)
		correlation.InjectHTTP(reqCtx, req)

		resp, err := p.httpClient.Do(req)
		cancel()
		if err == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			if resp.StatusCode < 500 {
				return
			}
			err = fmt.Errorf("webhook returned %d", resp.StatusCode)
		}

		if attempt < p.cfg.MaxRetries {
			backoff := p.cfg.BaseBackoff << attempt
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		} else {
			p.cfg.Logger.WarnContext(jobCtx, "mock webhook delivery exhausted retries",
				slog.String("order_id", job.OrderID),
				slog.String("error", err.Error()),
			)
		}
	}
}

func (p *MockProvider) pickDelay() time.Duration {
	if p.cfg.MaxDelay <= p.cfg.MinDelay {
		return p.cfg.MinDelay
	}
	spread := int64(p.cfg.MaxDelay - p.cfg.MinDelay)
	return p.cfg.MinDelay + time.Duration(rand.Int64N(spread+1))
}
