// Package payment implements PaymentProvider adapters for the Blinkut Checkout Service.
package payment

import (
	"context"
	"log/slog"

	"github.com/google/uuid"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
)

// MockProvider implements ports.PaymentProvider for local development and tests,
// generating a unique payment_intent_id and logging payment initiation with correlation context.
type MockProvider struct {
	log *slog.Logger
}

// NewMockProvider constructs a MockProvider using log (or slog.Default() if nil).
func NewMockProvider(log *slog.Logger) *MockProvider {
	if log == nil {
		log = slog.Default()
	}
	return &MockProvider{log: log}
}

// InitiatePayment simulates asynchronous payment intent creation with the external gateway.
func (p *MockProvider) InitiatePayment(ctx context.Context, req ports.PaymentInitiationRequest) (ports.PaymentInitiationResult, error) {
	if err := ctx.Err(); err != nil {
		return ports.PaymentInitiationResult{}, err
	}
	intentID := "pi_" + uuid.NewString()
	p.log.InfoContext(ctx, "payment initiation dispatched",
		slog.String("order_id", req.OrderID),
		slog.String("payment_intent_id", intentID),
		slog.Int64("amount_cents", req.AmountCents),
	)
	return ports.PaymentInitiationResult{PaymentIntentID: intentID}, nil
}
