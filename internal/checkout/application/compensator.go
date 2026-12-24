package application

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

const (
	defaultCompPollInterval = 10 * time.Second
	defaultPaymentTTL       = 5 * time.Minute
	defaultCompBatchSize    = 100
	paymentTimeoutReason    = "payment_timeout"
)

// CompensatorConfig configures the stuck-saga timeout compensator.
type CompensatorConfig struct {
	PollInterval     time.Duration
	PaymentTTL       time.Duration
	BatchSize        int
	InventoryTimeout time.Duration
	Registerer       prometheus.Registerer
	Logger           *slog.Logger
}

// TimeoutCompensator periodically scans checkout_db.orders for stale PAYMENT_PENDING
// orders past PaymentTTL, releases their Inventory reservations, transitions them to
// FAILED (failure_reason = "payment_timeout"), and writes OrderCancelled to outbox_events.
type TimeoutCompensator struct {
	repo      ports.OrderRepository
	inventory ports.InventoryClient
	ids       ports.IDGenerator
	clock     ports.Clock
	cfg       CompensatorConfig
	outcomes  *prometheus.CounterVec
}

// NewTimeoutCompensator constructs a TimeoutCompensator. Returns an error if any required
// dependency is nil.
func NewTimeoutCompensator(
	repo ports.OrderRepository,
	inventory ports.InventoryClient,
	ids ports.IDGenerator,
	clock ports.Clock,
	cfg CompensatorConfig,
) (*TimeoutCompensator, error) {
	if repo == nil {
		return nil, errors.New("checkout: order repository must not be nil")
	}
	if inventory == nil {
		return nil, errors.New("checkout: inventory client must not be nil")
	}
	if ids == nil {
		return nil, errors.New("checkout: id generator must not be nil")
	}
	if clock == nil {
		return nil, errors.New("checkout: clock must not be nil")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultCompPollInterval
	}
	if cfg.PaymentTTL <= 0 {
		cfg.PaymentTTL = defaultPaymentTTL
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultCompBatchSize
	}
	if cfg.InventoryTimeout <= 0 {
		cfg.InventoryTimeout = defaultInventoryTimeout
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &TimeoutCompensator{
		repo:      repo,
		inventory: inventory,
		ids:       ids,
		clock:     clock,
		cfg:       cfg,
		outcomes:  registerSagaOutcomesMetric(cfg.Registerer),
	}, nil
}

// Run ticks every PollInterval, executing RunOnce until ctx is canceled.
// Always exits cleanly with nil on context cancellation.
func (c *TimeoutCompensator) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := c.RunOnce(ctx); err != nil && ctx.Err() == nil {
				c.cfg.Logger.WarnContext(ctx, "timeout compensator cycle failed", slog.String("error", err.Error()))
			}
		}
	}
}

// RunOnce scans up to BatchSize PAYMENT_PENDING orders older than PaymentTTL,
// releases each reservation in Inventory, and transitions the order to FAILED + OrderCancelled.
func (c *TimeoutCompensator) RunOnce(ctx context.Context) error {
	now := c.clock.Now().UTC()
	cutoff := now.Add(-c.cfg.PaymentTTL)

	staleOrders, err := c.repo.ListTimedOutPaymentPendingOrders(ctx, cutoff, c.cfg.BatchSize)
	if err != nil {
		return err
	}

	for _, ord := range staleOrders {
		if ctx.Err() != nil {
			return nil
		}
		jobCtx, corrID := correlation.EnsureContext(context.WithoutCancel(ctx))

		invCtx, cancelInv := context.WithTimeout(jobCtx, c.cfg.InventoryTimeout)
		relErr := c.inventory.ReleaseReservation(invCtx, ord.ReservationID, paymentTimeoutReason)
		cancelInv()
		if relErr != nil && !errors.Is(relErr, domain.ErrReservationNotFound) {
			c.cfg.Logger.WarnContext(jobCtx, "timeout compensator failed to release reservation",
				slog.String("order_id", ord.ID),
				slog.String("reservation_id", ord.ReservationID),
				slog.String("error", relErr.Error()),
			)
			continue
		}

		txCtx, cancelTx := context.WithTimeout(jobCtx, 5*time.Second)
		_, err := c.repo.FailTimedOutOrder(txCtx, ports.TimeoutFailParams{
			OrderID: ord.ID,
			Reason:  paymentTimeoutReason,
			Now:     now,
			BuildOutbox: func(locked domain.Order) (ports.OutboxMessage, error) {
				return buildOrderOutbox(
					c.ids.NewID(),
					events.EventTypeOrderCancelled,
					locked.ID,
					locked.ProductID,
					locked.StoreID,
					corrID,
					now,
					events.OrderCancelled{
						OrderID:       locked.ID,
						ReservationID: locked.ReservationID,
						UserID:        locked.UserID,
						StoreID:       locked.StoreID,
						ProductID:     locked.ProductID,
						Reason:        paymentTimeoutReason,
					},
				)
			},
		})
		cancelTx()
		if err != nil {
			c.cfg.Logger.WarnContext(jobCtx, "timeout compensator failed to update order",
				slog.String("order_id", ord.ID),
				slog.String("error", err.Error()),
			)
		} else if c.outcomes != nil {
			c.outcomes.WithLabelValues("failed").Inc()
		}
	}

	return nil
}
