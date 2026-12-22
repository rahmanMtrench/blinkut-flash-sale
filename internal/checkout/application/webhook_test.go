package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"go.uber.org/goleak"
)

type webhookTestRepo struct {
	mu                sync.Mutex
	orders            map[string]*domain.Order
	processedWebhooks map[string]struct{}
	outbox            []ports.OutboxMessage
}

func newWebhookTestRepo() *webhookTestRepo {
	return &webhookTestRepo{
		orders:            make(map[string]*domain.Order),
		processedWebhooks: make(map[string]struct{}),
	}
}

func (r *webhookTestRepo) CreateOrderWithOutbox(_ context.Context, order domain.Order, outbox ports.OutboxMessage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := order
	r.orders[order.ID] = &cp
	r.outbox = append(r.outbox, outbox)
	return nil
}

func (r *webhookTestRepo) GetOrder(_ context.Context, orderID string) (domain.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ord, ok := r.orders[orderID]
	if !ok {
		return domain.Order{}, domain.ErrOrderNotFound
	}
	return *ord, nil
}

func (r *webhookTestRepo) UpdatePaymentIntent(_ context.Context, orderID, paymentIntentID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ord, ok := r.orders[orderID]; ok {
		ord.PaymentIntentID = paymentIntentID
		return nil
	}
	return domain.ErrOrderNotFound
}

func (r *webhookTestRepo) ProcessSucceededWebhook(ctx context.Context, params ports.SucceededWebhookParams) (ports.SucceededWebhookResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, dup := r.processedWebhooks[params.WebhookID]; dup {
		return ports.SucceededWebhookResult{Duplicate: true}, nil
	}

	ord, ok := r.orders[params.OrderID]
	if !ok {
		return ports.SucceededWebhookResult{}, domain.ErrOrderNotFound
	}
	if ord.Status == domain.StatusConfirmed {
		r.processedWebhooks[params.WebhookID] = struct{}{}
		return ports.SucceededWebhookResult{AlreadyConfirmed: true, Order: *ord}, nil
	}

	if err := params.ConfirmInventory(ctx, *ord); err != nil {
		if errors.Is(err, domain.ErrReservationExpired) || errors.Is(err, domain.ErrReservationReleased) {
			ord.Status = domain.StatusCancelled
			ord.FailureReason = "reservation_expired_refunded"
			ord.UpdatedAt = params.Now
			msg, mErr := params.BuildCancelledMsg(*ord, ord.FailureReason)
			if mErr != nil {
				return ports.SucceededWebhookResult{}, mErr
			}
			r.outbox = append(r.outbox, msg)
			r.processedWebhooks[params.WebhookID] = struct{}{}
			return ports.SucceededWebhookResult{ExpiredAndRefund: true, Order: *ord}, nil
		}
		return ports.SucceededWebhookResult{}, err
	}

	ord.Status = domain.StatusConfirmed
	ord.UpdatedAt = params.Now
	if params.PaymentID != "" && ord.PaymentIntentID == "" {
		ord.PaymentIntentID = params.PaymentID
	}
	msg, err := params.BuildConfirmedMsg(*ord)
	if err != nil {
		return ports.SucceededWebhookResult{}, err
	}
	r.outbox = append(r.outbox, msg)
	r.processedWebhooks[params.WebhookID] = struct{}{}
	return ports.SucceededWebhookResult{Order: *ord}, nil
}

func (r *webhookTestRepo) BeginFailedWebhookCompensation(_ context.Context, params ports.FailedWebhookParams) (ports.CompensationJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, dup := r.processedWebhooks[params.WebhookID]; dup {
		return ports.CompensationJob{}, false, nil
	}
	ord, ok := r.orders[params.OrderID]
	if !ok {
		return ports.CompensationJob{}, false, domain.ErrOrderNotFound
	}
	r.processedWebhooks[params.WebhookID] = struct{}{}
	if ord.Status == domain.StatusConfirmed || ord.Status == domain.StatusFailed || ord.Status == domain.StatusCancelled {
		return ports.CompensationJob{}, false, nil
	}
	ord.Status = domain.StatusCompensating
	ord.FailureReason = params.Reason
	ord.UpdatedAt = params.Now
	return ports.CompensationJob{
		OrderID:       ord.ID,
		ReservationID: ord.ReservationID,
		UserID:        ord.UserID,
		StoreID:       ord.StoreID,
		ProductID:     ord.ProductID,
		Reason:        params.Reason,
	}, true, nil
}

func (r *webhookTestRepo) FinalizeCompensation(_ context.Context, params ports.FinalizeCompensationParams) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	ord, ok := r.orders[params.OrderID]
	if !ok {
		return domain.ErrOrderNotFound
	}
	ord.Status = params.TargetStatus
	ord.FailureReason = params.Reason
	ord.UpdatedAt = params.Now
	msg, err := params.BuildOutbox(*ord)
	if err != nil {
		return err
	}
	r.outbox = append(r.outbox, msg)
	return nil
}

func (r *webhookTestRepo) ListTimedOutPaymentPendingOrders(_ context.Context, cutoff time.Time, limit int) ([]domain.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []domain.Order
	for _, ord := range r.orders {
		if ord.Status == domain.StatusPaymentPending && ord.CreatedAt.Before(cutoff) {
			out = append(out, *ord)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (r *webhookTestRepo) FailTimedOutOrder(_ context.Context, params ports.TimeoutFailParams) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ord, ok := r.orders[params.OrderID]
	if !ok || ord.Status != domain.StatusPaymentPending {
		return false, nil
	}
	ord.Status = domain.StatusFailed
	ord.FailureReason = params.Reason
	ord.UpdatedAt = params.Now
	msg, err := params.BuildOutbox(*ord)
	if err != nil {
		return false, err
	}
	r.outbox = append(r.outbox, msg)
	return true, nil
}

type mockWebhookInvClient struct {
	mu           sync.Mutex
	confirmErr   error
	confirmCalls atomic.Int32
	releaseErrs  []error
	releaseCalls atomic.Int32
}

func (c *mockWebhookInvClient) GetReservation(_ context.Context, _ string) (domain.ReservationSnapshot, error) {
	return domain.ReservationSnapshot{}, nil
}

func (c *mockWebhookInvClient) ConfirmReservation(_ context.Context, _, _ string) error {
	c.confirmCalls.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.confirmErr
}

func (c *mockWebhookInvClient) ReleaseReservation(_ context.Context, _, _ string) error {
	idx := int(c.releaseCalls.Add(1)) - 1
	c.mu.Lock()
	defer c.mu.Unlock()
	if idx < len(c.releaseErrs) {
		return c.releaseErrs[idx]
	}
	return nil
}

type mockWebhookPayProvider struct {
	refunds atomic.Int32
}

func (p *mockWebhookPayProvider) InitiatePayment(_ context.Context, req ports.PaymentInitiationRequest) (ports.PaymentInitiationResult, error) {
	return ports.PaymentInitiationResult{PaymentIntentID: "pi_" + req.OrderID}, nil
}

func (p *mockWebhookPayProvider) InitiateRefund(_ context.Context, _ ports.RefundRequest) error {
	p.refunds.Add(1)
	return nil
}

func TestWebhookProcessor_Flows(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	t.Run("succeeded webhook confirms inventory and emits OrderConfirmed idempotently", func(t *testing.T) {
		repo := newWebhookTestRepo()
		repo.orders["ord-1"] = &domain.Order{
			ID: "ord-1", ReservationID: "res-1", UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 2, AmountCents: 1000, Status: domain.StatusPaymentPending,
		}
		inv := &mockWebhookInvClient{}
		pay := &mockWebhookPayProvider{}
		wp, err := application.NewWebhookProcessor(repo, inv, pay, &seqIDGen{}, fixedClock{now: now}, application.WebhookConfig{
			Logger: logger.New("checkout", slog.LevelError, io.Discard),
		})
		if err != nil {
			t.Fatalf("NewWebhookProcessor() error: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		wp.Start(ctx)
		t.Cleanup(func() {
			cancel()
			_ = wp.Drain(context.Background())
		})

		reqCtx := correlation.WithContext(ctx, "corr-wh-1")
		wh := domain.PaymentWebhook{WebhookID: "wh-1", OrderID: "ord-1", PaymentID: "pi-1", Outcome: domain.WebhookSucceeded}
		if err := wp.HandleWebhook(reqCtx, wh); err != nil {
			t.Fatalf("HandleWebhook(succeeded) error: %v", err)
		}
		// Duplicate delivery -> idempotent, no double confirm
		if err := wp.HandleWebhook(reqCtx, wh); err != nil {
			t.Fatalf("HandleWebhook(duplicate) error: %v", err)
		}

		if inv.confirmCalls.Load() != 1 {
			t.Fatalf("expected 1 inventory confirm, got %d", inv.confirmCalls.Load())
		}
		ord, _ := repo.GetOrder(ctx, "ord-1")
		if ord.Status != domain.StatusConfirmed {
			t.Fatalf("expected CONFIRMED, got %s", ord.Status)
		}
		if len(repo.outbox) != 1 || repo.outbox[0].EventType != events.EventTypeOrderConfirmed {
			t.Fatalf("expected 1 OrderConfirmed outbox event, got %+v", repo.outbox)
		}
	})

	t.Run("late succeeded webhook after reservation expiry cancels, refunds, and emits OrderCancelled", func(t *testing.T) {
		repo := newWebhookTestRepo()
		repo.orders["ord-late"] = &domain.Order{
			ID: "ord-late", ReservationID: "res-late", UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 1, AmountCents: 99900, Status: domain.StatusPaymentPending,
		}
		inv := &mockWebhookInvClient{confirmErr: domain.ErrReservationExpired}
		pay := &mockWebhookPayProvider{}
		wp, _ := application.NewWebhookProcessor(repo, inv, pay, &seqIDGen{}, fixedClock{now: now}, application.WebhookConfig{
			Logger: logger.New("checkout", slog.LevelError, io.Discard),
		})
		ctx, cancel := context.WithCancel(context.Background())
		wp.Start(ctx)
		t.Cleanup(func() {
			cancel()
			_ = wp.Drain(context.Background())
		})

		err := wp.HandleWebhook(ctx, domain.PaymentWebhook{
			WebhookID: "wh-late", OrderID: "ord-late", PaymentID: "pi-late", Outcome: domain.WebhookSucceeded,
		})
		if err != nil {
			t.Fatalf("HandleWebhook(late) error: %v", err)
		}
		ord, _ := repo.GetOrder(ctx, "ord-late")
		if ord.Status != domain.StatusCancelled || ord.FailureReason != "reservation_expired_refunded" {
			t.Fatalf("expected CANCELLED/reservation_expired_refunded, got %s/%s", ord.Status, ord.FailureReason)
		}
		if pay.refunds.Load() != 1 {
			t.Fatalf("expected 1 refund enqueued, got %d", pay.refunds.Load())
		}
		if len(repo.outbox) != 1 || repo.outbox[0].EventType != events.EventTypeOrderCancelled {
			t.Fatalf("expected OrderCancelled outbox event, got %+v", repo.outbox)
		}
	})

	t.Run("failed webhook retries release via bounded compCh and transitions to FAILED", func(t *testing.T) {
		repo := newWebhookTestRepo()
		repo.orders["ord-fail"] = &domain.Order{
			ID: "ord-fail", ReservationID: "res-fail", UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 1, AmountCents: 99900, Status: domain.StatusPaymentPending,
		}
		inv := &mockWebhookInvClient{
			releaseErrs: []error{domain.ErrInventoryUnavailable, nil},
		}
		pay := &mockWebhookPayProvider{}
		wp, _ := application.NewWebhookProcessor(repo, inv, pay, &seqIDGen{}, fixedClock{now: now}, application.WebhookConfig{
			CompWorkers:     4,
			CompQueueSize:   512,
			CompBaseBackoff: 5 * time.Millisecond,
			Logger:          logger.New("checkout", slog.LevelError, io.Discard),
		})
		ctx, cancel := context.WithCancel(context.Background())
		wp.Start(ctx)

		err := wp.HandleWebhook(ctx, domain.PaymentWebhook{
			WebhookID: "wh-fail", OrderID: "ord-fail", Outcome: domain.WebhookFailed, Reason: "card_declined",
		})
		if err != nil {
			t.Fatalf("HandleWebhook(failed) error: %v", err)
		}

		// Wait briefly for async worker pool retry to finalize compensation
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			ord, _ := repo.GetOrder(ctx, "ord-fail")
			if ord.Status == domain.StatusFailed {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		_ = wp.Drain(context.Background())

		ord, _ := repo.GetOrder(context.Background(), "ord-fail")
		if ord.Status != domain.StatusFailed || ord.FailureReason != "card_declined" {
			t.Fatalf("expected FAILED/card_declined, got %s/%s", ord.Status, ord.FailureReason)
		}
		if inv.releaseCalls.Load() != 2 {
			t.Fatalf("expected 2 release attempts (1 retry), got %d", inv.releaseCalls.Load())
		}
		var env events.Envelope
		_ = json.Unmarshal(repo.outbox[0].Payload, &env)
		if env.EventType != events.EventTypeOrderCancelled {
			t.Fatalf("expected OrderCancelled, got %s", env.EventType)
		}
	})
}
