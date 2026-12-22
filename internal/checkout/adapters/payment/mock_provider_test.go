package payment_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/payment"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"go.uber.org/goleak"
)

func TestMockProvider_WorkerPoolAndSignedWebhookRetries(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	var attempts atomic.Int32
	delivered := make(chan string, 2)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		sig := r.Header.Get(auth.HeaderXSignature)
		if err := auth.VerifyWebhookSignature(raw, sig, auth.DefaultWebhookSecret); err != nil {
			http.Error(w, "invalid signature", http.StatusUnauthorized)
			return
		}
		if attempts.Add(1) == 1 {
			http.Error(w, "transient 503", http.StatusServiceUnavailable)
			return
		}
		delivered <- string(raw)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	p := payment.NewMockProvider(payment.MockConfig{
		AutoWebhook:   true,
		MinDelay:      5 * time.Millisecond,
		MaxDelay:      10 * time.Millisecond,
		FailureRate:   0,
		WebhookSecret: auth.DefaultWebhookSecret,
		WebhookURL:    srv.URL,
		NumWorkers:    16,
		QueueSize:     1024,
		MaxRetries:    3,
		BaseBackoff:   10 * time.Millisecond,
		Logger:        logger.New("checkout", slog.LevelError, io.Discard),
	})
	ctx, cancel := context.WithCancel(context.Background())
	p.Start(ctx)
	t.Cleanup(func() {
		cancel()
		_ = p.Close(context.Background())
	})

	// 1. ForceFail=true sends signed "failed" webhook after retry on 503
	res, err := p.InitiatePayment(ctx, ports.PaymentInitiationRequest{
		OrderID:     "ord-1",
		AmountCents: 99900,
		ForceFail:   true,
	})
	if err != nil {
		t.Fatalf("InitiatePayment() error: %v", err)
	}
	if !strings.HasPrefix(res.PaymentIntentID, "pi_") {
		t.Fatalf("expected pi_ prefix, got %q", res.PaymentIntentID)
	}

	select {
	case body := <-delivered:
		if !strings.Contains(body, `"status":"failed"`) || !strings.Contains(body, `"order_id":"ord-1"`) {
			t.Fatalf("unexpected webhook body: %s", body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for signed webhook delivery")
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 delivery attempts (1 retry), got %d", attempts.Load())
	}

	// 2. InitiateRefund increments counter cleanly
	if err := p.InitiateRefund(ctx, ports.RefundRequest{OrderID: "ord-1", AmountCents: 99900}); err != nil {
		t.Fatalf("InitiateRefund() error: %v", err)
	}
	if p.RefundCount() != 1 {
		t.Fatalf("expected 1 refund, got %d", p.RefundCount())
	}
}

func TestMockProvider_AutoWebhookFalseSkipsCallback(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	p := payment.NewMockProvider(payment.MockConfig{
		AutoWebhook: false,
		WebhookURL:  srv.URL,
		Logger:      logger.New("checkout", slog.LevelError, io.Discard),
	})
	ctx, cancel := context.WithCancel(context.Background())
	p.Start(ctx)
	defer func() {
		cancel()
		_ = p.Close(context.Background())
	}()

	if _, err := p.InitiatePayment(ctx, ports.PaymentInitiationRequest{OrderID: "ord-eval"}); err != nil {
		t.Fatalf("InitiatePayment() error: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	if calls.Load() != 0 {
		t.Fatalf("expected 0 callbacks when AutoWebhook=false, got %d", calls.Load())
	}
}
