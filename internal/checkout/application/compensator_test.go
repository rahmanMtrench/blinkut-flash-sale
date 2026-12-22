package application_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"go.uber.org/goleak"
)

func TestTimeoutCompensator_RunOnceAndLifecycle(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	now := time.Date(2026, 12, 22, 12, 10, 0, 0, time.UTC)
	repo := newWebhookTestRepo()
	// Expired PAYMENT_PENDING order (created 6m ago, TTL 5m)
	repo.orders["ord-stale"] = &domain.Order{
		ID:            "ord-stale",
		ReservationID: "res-stale",
		UserID:        "u1",
		StoreID:       "s1",
		ProductID:     "p1",
		Qty:           1,
		Status:        domain.StatusPaymentPending,
		CreatedAt:     now.Add(-6 * time.Minute),
	}
	// Fresh PAYMENT_PENDING order (created 1m ago, TTL 5m)
	repo.orders["ord-fresh"] = &domain.Order{
		ID:            "ord-fresh",
		ReservationID: "res-fresh",
		UserID:        "u2",
		StoreID:       "s1",
		ProductID:     "p1",
		Qty:           1,
		Status:        domain.StatusPaymentPending,
		CreatedAt:     now.Add(-1 * time.Minute),
	}

	inv := &mockWebhookInvClient{}
	comp, err := application.NewTimeoutCompensator(repo, inv, &seqIDGen{}, fixedClock{now: now}, application.CompensatorConfig{
		PollInterval: 20 * time.Millisecond,
		PaymentTTL:   5 * time.Minute,
		BatchSize:    50,
		Logger:       logger.New("checkout", slog.LevelError, io.Discard),
	})
	if err != nil {
		t.Fatalf("NewTimeoutCompensator() error: %v", err)
	}

	if err := comp.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce() error: %v", err)
	}

	if inv.releaseCalls.Load() != 1 {
		t.Fatalf("expected 1 release call for stale order, got %d", inv.releaseCalls.Load())
	}
	stale, _ := repo.GetOrder(context.Background(), "ord-stale")
	if stale.Status != domain.StatusFailed || stale.FailureReason != "payment_timeout" {
		t.Fatalf("expected stale order FAILED/payment_timeout, got %s/%s", stale.Status, stale.FailureReason)
	}
	fresh, _ := repo.GetOrder(context.Background(), "ord-fresh")
	if fresh.Status != domain.StatusPaymentPending {
		t.Fatalf("expected fresh order still PAYMENT_PENDING, got %s", fresh.Status)
	}
	if len(repo.outbox) != 1 || repo.outbox[0].EventType != events.EventTypeOrderCancelled {
		t.Fatalf("expected 1 OrderCancelled outbox event, got %+v", repo.outbox)
	}

	// Verify clean Run() cancellation with zero goroutine leaks
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- comp.Run(runCtx) }()
	time.Sleep(35 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() returned error: %v", err)
	}
}
