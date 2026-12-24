package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

const (
	defaultInventoryTimeout    = 2 * time.Second
	defaultPaymentTimeout      = 5 * time.Second
	defaultUnitPriceCents int64 = 99900
)

// SagaConfig configures timeouts, pricing fallback, and logging for SagaService.
type SagaConfig struct {
	InventoryTimeout      time.Duration
	PaymentTimeout        time.Duration
	DefaultUnitPriceCents int64
	Logger                *slog.Logger
}

// SagaService orchestrates the Checkout Saga: validating inventory reservations,
// atomically persisting orders and OrderCreated outbox events, dispatching async payment
// initiation, and serving order status queries. Safe for concurrent use across goroutines.
type SagaService struct {
	repo      ports.OrderRepository
	inventory ports.InventoryClient
	payment   ports.PaymentProvider
	ids       ports.IDGenerator
	clock     ports.Clock
	cfg       SagaConfig
	wg        sync.WaitGroup
}

// NewSagaService constructs a SagaService with all required outbound ports.
// Returns an error if any required dependency is nil.
func NewSagaService(
	repo ports.OrderRepository,
	inventory ports.InventoryClient,
	payment ports.PaymentProvider,
	ids ports.IDGenerator,
	clock ports.Clock,
	cfg SagaConfig,
) (*SagaService, error) {
	if repo == nil {
		return nil, errors.New("checkout: order repository must not be nil")
	}
	if inventory == nil {
		return nil, errors.New("checkout: inventory client must not be nil")
	}
	if payment == nil {
		return nil, errors.New("checkout: payment provider must not be nil")
	}
	if ids == nil {
		return nil, errors.New("checkout: id generator must not be nil")
	}
	if clock == nil {
		return nil, errors.New("checkout: clock must not be nil")
	}
	if cfg.InventoryTimeout <= 0 {
		cfg.InventoryTimeout = defaultInventoryTimeout
	}
	if cfg.PaymentTimeout <= 0 {
		cfg.PaymentTimeout = defaultPaymentTimeout
	}
	if cfg.DefaultUnitPriceCents <= 0 {
		cfg.DefaultUnitPriceCents = defaultUnitPriceCents
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &SagaService{
		repo:      repo,
		inventory: inventory,
		payment:   payment,
		ids:       ids,
		clock:     clock,
		cfg:       cfg,
	}, nil
}

// StartCheckout executes the initial synchronous phase of the checkout saga:
//  1. Calls Inventory GET /internal/reservations/:id with X-Correlation-ID and strict timeout,
//     verifying the reservation exists, belongs to userID, and is HELD.
//  2. In one Postgres TX, inserts the order (status = PAYMENT_PENDING) and an OrderCreated
//     outbox_events row (topic = checkout.events, partition_key = product_id).
//  3. Dispatches asynchronous payment initiation to the PaymentProvider port.
//  4. Returns CheckoutResult with status PAYMENT_PENDING.
func (s *SagaService) StartCheckout(
	ctx context.Context,
	userID string,
	reservationID string,
	idempotencyKey string,
) (domain.CheckoutResult, error) {
	if err := domain.ValidateCheckoutInput(userID, reservationID, idempotencyKey); err != nil {
		return domain.CheckoutResult{}, err
	}

	ctx, corrID := correlation.EnsureContext(ctx)
	now := s.clock.Now().UTC()

	invCtx, cancelInv := context.WithTimeout(ctx, s.cfg.InventoryTimeout)
	snap, err := s.inventory.GetReservation(invCtx, reservationID)
	cancelInv()
	if err != nil {
		return domain.CheckoutResult{}, err
	}
	if err := snap.ValidateForCheckout(userID, now); err != nil {
		return domain.CheckoutResult{}, err
	}

	unitPrice := snap.PriceCents
	if unitPrice <= 0 {
		unitPrice = s.cfg.DefaultUnitPriceCents
	}
	amountCents := unitPrice * int64(snap.Qty)

	orderID := s.ids.NewID()
	eventID := s.ids.NewID()

	order := domain.Order{
		ID:            orderID,
		ReservationID: reservationID,
		UserID:        userID,
		StoreID:       snap.StoreID,
		ProductID:     snap.ProductID,
		Qty:           snap.Qty,
		AmountCents:   amountCents,
		Status:        domain.StatusPaymentPending,
		CreatedAt:     now,
		UpdatedAt:     now,
	}

	outboxMsg, err := buildOrderOutbox(
		eventID,
		events.EventTypeOrderCreated,
		orderID,
		snap.ProductID,
		snap.StoreID,
		corrID,
		now,
		events.OrderCreated{
			OrderID:       orderID,
			ReservationID: reservationID,
			UserID:        userID,
			StoreID:       snap.StoreID,
			ProductID:     snap.ProductID,
			Quantity:      snap.Qty,
			AmountPaise:   amountCents,
		},
	)
	if err != nil {
		return domain.CheckoutResult{}, err
	}

	if err := s.repo.CreateOrderWithOutbox(ctx, order, outboxMsg); err != nil {
		return domain.CheckoutResult{}, err
	}

	s.dispatchPaymentAsync(ctx, order, idempotencyKey)

	return domain.CheckoutResult{
		ID:            order.ID,
		ReservationID: order.ReservationID,
		Status:        order.Status,
	}, nil
}

// GetOrder fetches an order by ID and returns its canonical OrderView projection.
// Returns domain.ErrInvalidInput for a blank orderID or domain.ErrOrderNotFound when absent.
func (s *SagaService) GetOrder(ctx context.Context, orderID string) (domain.OrderView, error) {
	if err := domain.ValidateOrderID(orderID); err != nil {
		return domain.OrderView{}, err
	}
	ord, err := s.repo.GetOrder(ctx, orderID)
	if err != nil {
		return domain.OrderView{}, err
	}
	return ord.ToView(), nil
}

// GetOrderStats returns checkout order counts grouped by status for (storeID, productID)
// when the underlying repository implements ports.OrderStatsReader.
func (s *SagaService) GetOrderStats(ctx context.Context, storeID, productID string) (ports.OrderStats, error) {
	if storeID == "" || productID == "" {
		return ports.OrderStats{}, fmt.Errorf("%w: store_id and product_id are required", domain.ErrInvalidInput)
	}
	reader, ok := s.repo.(ports.OrderStatsReader)
	if !ok {
		return ports.OrderStats{}, errors.New("checkout: order stats reader not supported")
	}
	return reader.GetOrderStats(ctx, storeID, productID)
}

// GetOrderForUser fetches an order by ID and verifies ownership against userID,
// returning domain.ErrOrderForbidden if the order belongs to a different user.
func (s *SagaService) GetOrderForUser(ctx context.Context, userID, orderID string) (domain.OrderView, error) {
	if err := domain.ValidateOrderID(orderID); err != nil {
		return domain.OrderView{}, err
	}
	ord, err := s.repo.GetOrder(ctx, orderID)
	if err != nil {
		return domain.OrderView{}, err
	}
	if ord.UserID != userID {
		return domain.OrderView{}, domain.ErrOrderForbidden
	}
	return ord.ToView(), nil
}

// Drain waits for all in-flight asynchronous payment initiation goroutines to finish
// or until ctx expires. Used during graceful shutdown and test teardown to prevent leaks.
func (s *SagaService) Drain(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// dispatchPaymentAsync launches a tracked background goroutine to initiate payment with
// PaymentProvider using a detached bounded timeout and preserved correlation ID.
func (s *SagaService) dispatchPaymentAsync(ctx context.Context, order domain.Order, idempotencyKey string) {
	payCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.PaymentTimeout)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()

		res, err := s.payment.InitiatePayment(payCtx, ports.PaymentInitiationRequest{
			OrderID:        order.ID,
			ReservationID:  order.ReservationID,
			UserID:         order.UserID,
			AmountCents:    order.AmountCents,
			IdempotencyKey: idempotencyKey,
			ForceFail:      ports.ForcePaymentFailFromContext(ctx),
		})
		if err != nil {
			s.cfg.Logger.WarnContext(payCtx, "async payment initiation failed",
				slog.String("order_id", order.ID),
				slog.String("error", err.Error()),
			)
			return
		}
		if res.PaymentIntentID != "" {
			if err := s.repo.UpdatePaymentIntent(payCtx, order.ID, res.PaymentIntentID); err != nil {
				s.cfg.Logger.WarnContext(payCtx, "failed to record payment_intent_id",
					slog.String("order_id", order.ID),
					slog.String("error", err.Error()),
				)
			}
		}
	}()
}

// buildOrderOutbox marshals an events.Envelope and correlation headers into a ports.OutboxMessage
// targeting TopicCheckoutEvents partitioned strictly by productID.
func buildOrderOutbox(
	eventID, eventType, aggregateID, productID, storeID, corrID string,
	occurredAt time.Time,
	payload any,
) (ports.OutboxMessage, error) {
	env, err := events.NewEnvelope(eventID, eventType, aggregateID, productID, storeID, corrID, occurredAt, payload)
	if err != nil {
		return ports.OutboxMessage{}, err
	}
	rawPayload, err := json.Marshal(env)
	if err != nil {
		return ports.OutboxMessage{}, fmt.Errorf("checkout: marshal outbox envelope: %w", err)
	}
	rawHeaders, err := json.Marshal(map[string]string{
		correlation.HeaderXCorrelationID: corrID,
	})
	if err != nil {
		return ports.OutboxMessage{}, fmt.Errorf("checkout: marshal outbox headers: %w", err)
	}
	return ports.OutboxMessage{
		ID:           eventID,
		Topic:        events.TopicCheckoutEvents,
		PartitionKey: env.PartitionKey(),
		EventType:    eventType,
		Payload:      rawPayload,
		Headers:      rawHeaders,
	}, nil
}
