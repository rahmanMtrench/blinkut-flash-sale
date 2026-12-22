package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"go.uber.org/goleak"
)

type seqIDGen struct {
	seq atomic.Uint64
}

func (g *seqIDGen) NewID() string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", g.seq.Add(1))
}

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time { return c.now }

type memOrderRepo struct {
	mu     sync.Mutex
	orders map[string]*domain.Order
	byRes  map[string]string
	outbox []ports.OutboxMessage
}

func newMemOrderRepo() *memOrderRepo {
	return &memOrderRepo{
		orders: make(map[string]*domain.Order),
		byRes:  make(map[string]string),
	}
}

func (r *memOrderRepo) CreateOrderWithOutbox(_ context.Context, order domain.Order, outbox ports.OutboxMessage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.byRes[order.ReservationID]; exists {
		return domain.ErrOrderAlreadyExists
	}
	cp := order
	r.orders[order.ID] = &cp
	r.byRes[order.ReservationID] = order.ID
	r.outbox = append(r.outbox, outbox)
	return nil
}

func (r *memOrderRepo) GetOrder(_ context.Context, orderID string) (domain.Order, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ord, ok := r.orders[orderID]
	if !ok {
		return domain.Order{}, domain.ErrOrderNotFound
	}
	return *ord, nil
}

func (r *memOrderRepo) UpdatePaymentIntent(_ context.Context, orderID, paymentIntentID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	ord, ok := r.orders[orderID]
	if !ok {
		return domain.ErrOrderNotFound
	}
	ord.PaymentIntentID = paymentIntentID
	return nil
}

func (r *memOrderRepo) ProcessSucceededWebhook(context.Context, ports.SucceededWebhookParams) (ports.SucceededWebhookResult, error) {
	return ports.SucceededWebhookResult{}, nil
}

func (r *memOrderRepo) BeginFailedWebhookCompensation(context.Context, ports.FailedWebhookParams) (ports.CompensationJob, bool, error) {
	return ports.CompensationJob{}, false, nil
}

func (r *memOrderRepo) FinalizeCompensation(context.Context, ports.FinalizeCompensationParams) error {
	return nil
}

func (r *memOrderRepo) ListTimedOutPaymentPendingOrders(context.Context, time.Time, int) ([]domain.Order, error) {
	return nil, nil
}

func (r *memOrderRepo) FailTimedOutOrder(context.Context, ports.TimeoutFailParams) (bool, error) {
	return false, nil
}

type stubInventoryClient struct {
	mu           sync.Mutex
	reservations map[string]domain.ReservationSnapshot
	err          error
	sawDeadline  bool
	sawCorrID    string
}

func (c *stubInventoryClient) GetReservation(ctx context.Context, reservationID string) (domain.ReservationSnapshot, error) {
	c.mu.Lock()
	_, c.sawDeadline = ctx.Deadline()
	c.sawCorrID, _ = correlation.FromContext(ctx)
	err := c.err
	snap, ok := c.reservations[reservationID]
	c.mu.Unlock()

	if err != nil {
		return domain.ReservationSnapshot{}, err
	}
	if !ok {
		return domain.ReservationSnapshot{}, domain.ErrReservationNotFound
	}
	return snap, nil
}

func (c *stubInventoryClient) ConfirmReservation(context.Context, string, string) error {
	return nil
}

func (c *stubInventoryClient) ReleaseReservation(context.Context, string, string) error {
	return nil
}

type stubPaymentProvider struct {
	calls atomic.Int32
	reqs  chan ports.PaymentInitiationRequest
	err   error
}

func (p *stubPaymentProvider) InitiatePayment(_ context.Context, req ports.PaymentInitiationRequest) (ports.PaymentInitiationResult, error) {
	p.calls.Add(1)
	if p.reqs != nil {
		p.reqs <- req
	}
	if p.err != nil {
		return ports.PaymentInitiationResult{}, p.err
	}
	return ports.PaymentInitiationResult{PaymentIntentID: "pi_" + req.OrderID}, nil
}

func (p *stubPaymentProvider) InitiateRefund(context.Context, ports.RefundRequest) error {
	return nil
}

func TestSagaService_StartCheckoutAndGetOrder(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	repo := newMemOrderRepo()
	inv := &stubInventoryClient{
		reservations: map[string]domain.ReservationSnapshot{
			"res-1": {
				ReservationID: "res-1",
				UserID:        "user-1",
				StoreID:       "store-1",
				ProductID:     "prod-1",
				Qty:           2,
				PriceCents:    50000,
				Status:        "HELD",
				ExpiresAt:     now.Add(5 * time.Minute),
			},
			"res-other-user": {
				ReservationID: "res-other-user",
				UserID:        "user-2",
				StoreID:       "store-1",
				ProductID:     "prod-1",
				Qty:           1,
				Status:        "HELD",
				ExpiresAt:     now.Add(5 * time.Minute),
			},
			"res-confirmed": {
				ReservationID: "res-confirmed",
				UserID:        "user-1",
				StoreID:       "store-1",
				ProductID:     "prod-1",
				Qty:           1,
				Status:        "CONFIRMED",
				ExpiresAt:     now.Add(5 * time.Minute),
			},
		},
	}
	pay := &stubPaymentProvider{reqs: make(chan ports.PaymentInitiationRequest, 4)}

	saga, err := application.NewSagaService(repo, inv, pay, &seqIDGen{}, fixedClock{now: now}, application.SagaConfig{
		InventoryTimeout: 500 * time.Millisecond,
		PaymentTimeout:   500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSagaService() error: %v", err)
	}
	t.Cleanup(func() {
		_ = saga.Drain(context.Background())
	})

	ctx := correlation.WithContext(context.Background(), "corr-saga-1")

	// 1. Happy path
	res, err := saga.StartCheckout(ctx, "user-1", "res-1", "idem-1")
	if err != nil {
		t.Fatalf("StartCheckout() error: %v", err)
	}
	if res.ID == "" || res.ReservationID != "res-1" || res.Status != domain.StatusPaymentPending {
		t.Fatalf("unexpected CheckoutResult: %+v", res)
	}
	if !inv.sawDeadline || inv.sawCorrID != "corr-saga-1" {
		t.Fatalf("expected deadline and correlation ID on inventory call, got deadline=%v corr=%q", inv.sawDeadline, inv.sawCorrID)
	}

	// Verify async payment initiation was dispatched
	select {
	case req := <-pay.reqs:
		if req.OrderID != res.ID || req.AmountCents != 100000 || req.IdempotencyKey != "idem-1" {
			t.Fatalf("unexpected payment initiation request: %+v", req)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for async payment initiation")
	}

	if err := saga.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() error: %v", err)
	}

	// Verify outbox event
	if len(repo.outbox) != 1 {
		t.Fatalf("expected 1 outbox event, got %d", len(repo.outbox))
	}
	outEvt := repo.outbox[0]
	if outEvt.Topic != events.TopicCheckoutEvents || outEvt.PartitionKey != "prod-1" || outEvt.EventType != events.EventTypeOrderCreated {
		t.Fatalf("unexpected outbox metadata: %+v", outEvt)
	}
	var env events.Envelope
	if err := json.Unmarshal(outEvt.Payload, &env); err != nil {
		t.Fatalf("unmarshal outbox envelope: %v", err)
	}
	if env.CorrelationID != "corr-saga-1" || env.AggregateID != res.ID {
		t.Fatalf("unexpected envelope: %+v", env)
	}

	// Verify GetOrder projection
	view, err := saga.GetOrder(ctx, res.ID)
	if err != nil {
		t.Fatalf("GetOrder() error: %v", err)
	}
	if view.ID != res.ID || view.StoreID != "store-1" || view.ProductID != "prod-1" || view.Qty != 2 || view.Status != domain.StatusPaymentPending {
		t.Fatalf("unexpected OrderView: %+v", view)
	}

	// 2. Error cases
	cases := []struct {
		name          string
		reservationID string
		wantErr       error
	}{
		{"missing reservation", "res-missing", domain.ErrReservationNotFound},
		{"wrong owner", "res-other-user", domain.ErrReservationForbidden},
		{"not held", "res-confirmed", domain.ErrReservationNotHeld},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := saga.StartCheckout(ctx, "user-1", tc.reservationID, "idem-"+tc.name)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err=%v, want %v", err, tc.wantErr)
			}
		})
	}
}
