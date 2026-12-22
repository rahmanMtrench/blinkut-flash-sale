package payment_test

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/payment"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
)

func TestMockProvider_InitiatePayment(t *testing.T) {
	t.Parallel()

	p := payment.NewMockProvider(logger.New("checkout", slog.LevelError, io.Discard))
	res, err := p.InitiatePayment(context.Background(), ports.PaymentInitiationRequest{
		OrderID:        "ord-1",
		ReservationID:  "res-1",
		UserID:         "user-1",
		AmountCents:    99900,
		IdempotencyKey: "idem-1",
	})
	if err != nil {
		t.Fatalf("InitiatePayment() error: %v", err)
	}
	if !strings.HasPrefix(res.PaymentIntentID, "pi_") {
		t.Fatalf("expected pi_ prefix, got %q", res.PaymentIntentID)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.InitiatePayment(canceledCtx, ports.PaymentInitiationRequest{OrderID: "ord-2"}); err == nil {
		t.Fatal("expected error on canceled context")
	}
}
