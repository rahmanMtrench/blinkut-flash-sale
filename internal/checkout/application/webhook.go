package application

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

const (
	defaultCompWorkers     = 8
	defaultCompQueueSize   = 512
	defaultCompMaxAttempts = 5
	defaultCompBaseBackoff = 50 * time.Millisecond
	defaultCompMaxBackoff  = 2 * time.Second
)

// WebhookConfig configures WebhookProcessor timeouts, compensation worker pool sizing,
// and retry backoff.
type WebhookConfig struct {
	InventoryTimeout time.Duration
	CompWorkers      int
	CompQueueSize    int
	CompMaxAttempts  int
	CompBaseBackoff  time.Duration
	CompMaxBackoff   time.Duration
	Registerer       prometheus.Registerer
	Logger           *slog.Logger
}

// WebhookProcessor handles verified, deduplicated payment webhooks and runs a bounded
// worker pool over compCh (capacity 512) to asynchronously release Inventory holds and
// emit OrderCancelled on failed payments.
type WebhookProcessor struct {
	repo      ports.OrderRepository
	inventory ports.InventoryClient
	payment   ports.PaymentProvider
	ids       ports.IDGenerator
	clock     ports.Clock
	cfg       WebhookConfig

	outcomes  *prometheus.CounterVec
	compCh    chan ports.CompensationJob
	wg        sync.WaitGroup
	startOnce sync.Once
	closeOnce sync.Once
}

// NewWebhookProcessor constructs a WebhookProcessor backed by repo, inventory, payment,
// ids, and clock. Returns an error if any required dependency is nil.
func NewWebhookProcessor(
	repo ports.OrderRepository,
	inventory ports.InventoryClient,
	payment ports.PaymentProvider,
	ids ports.IDGenerator,
	clock ports.Clock,
	cfg WebhookConfig,
) (*WebhookProcessor, error) {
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
	if cfg.CompWorkers <= 0 {
		cfg.CompWorkers = defaultCompWorkers
	}
	if cfg.CompQueueSize <= 0 {
		cfg.CompQueueSize = defaultCompQueueSize
	}
	if cfg.CompMaxAttempts <= 0 {
		cfg.CompMaxAttempts = defaultCompMaxAttempts
	}
	if cfg.CompBaseBackoff <= 0 {
		cfg.CompBaseBackoff = defaultCompBaseBackoff
	}
	if cfg.CompMaxBackoff < cfg.CompBaseBackoff {
		cfg.CompMaxBackoff = defaultCompMaxBackoff
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	outcomes := registerSagaOutcomesMetric(cfg.Registerer)

	return &WebhookProcessor{
		repo:      repo,
		inventory: inventory,
		payment:   payment,
		ids:       ids,
		clock:     clock,
		cfg:       cfg,
		outcomes:  outcomes,
		compCh:    make(chan ports.CompensationJob, cfg.CompQueueSize),
	}, nil
}

// Start launches the compensation worker pool. Calling Start multiple times is a no-op.
// Workers drain compCh until ctx is canceled and Close/Drain is called.
func (p *WebhookProcessor) Start(ctx context.Context) {
	p.startOnce.Do(func() {
		for i := 0; i < p.cfg.CompWorkers; i++ {
			p.wg.Add(1)
			go p.runCompWorker(ctx)
		}
	})
}

// Drain closes the compensation channel once and waits for all in-flight compensation
// workers to exit or until ctx expires.
func (p *WebhookProcessor) Drain(ctx context.Context) error {
	p.closeOnce.Do(func() {
		close(p.compCh)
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

// HandleWebhook processes a verified PaymentWebhook idempotently:
//   - SUCCEEDED: confirms Inventory reservation; if already CONFIRMED or duplicate webhook_id,
//     returns nil idempotently; if Inventory returns ErrReservationExpired, cancels order
//     (COMPENSATING -> CANCELLED), enqueues mock refund, and writes OrderCancelled outbox.
//   - FAILED: transitions order to COMPENSATING and enqueues a CompensationJob onto compCh
//     for asynchronous Inventory release with exponential retry.
func (p *WebhookProcessor) HandleWebhook(ctx context.Context, wh domain.PaymentWebhook) error {
	ctx, corrID := correlation.EnsureContext(ctx)
	now := p.clock.Now().UTC()

	switch wh.Outcome {
	case domain.WebhookSucceeded:
		res, err := p.repo.ProcessSucceededWebhook(ctx, ports.SucceededWebhookParams{
			WebhookID: wh.WebhookID,
			OrderID:   wh.OrderID,
			PaymentID: wh.PaymentID,
			Now:       now,
			ConfirmInventory: func(txCtx context.Context, ord domain.Order) error {
				invCtx, cancel := context.WithTimeout(txCtx, p.cfg.InventoryTimeout)
				defer cancel()
				return p.inventory.ConfirmReservation(invCtx, ord.ReservationID, ord.ID)
			},
			BuildConfirmedMsg: func(ord domain.Order) (ports.OutboxMessage, error) {
				return buildOrderOutbox(
					p.ids.NewID(),
					events.EventTypeOrderConfirmed,
					ord.ID,
					ord.ProductID,
					ord.StoreID,
					corrID,
					now,
					events.OrderConfirmed{
						OrderID:   ord.ID,
						UserID:    ord.UserID,
						StoreID:   ord.StoreID,
						ProductID: ord.ProductID,
						Quantity:  ord.Qty,
					},
				)
			},
			BuildCancelledMsg: func(ord domain.Order, reason string) (ports.OutboxMessage, error) {
				return buildOrderOutbox(
					p.ids.NewID(),
					events.EventTypeOrderCancelled,
					ord.ID,
					ord.ProductID,
					ord.StoreID,
					corrID,
					now,
					events.OrderCancelled{
						OrderID:       ord.ID,
						ReservationID: ord.ReservationID,
						UserID:        ord.UserID,
						StoreID:       ord.StoreID,
						ProductID:     ord.ProductID,
						Reason:        reason,
					},
				)
			},
		})
		if err != nil {
			return err
		}
		if res.ExpiredAndRefund {
			if p.outcomes != nil {
				p.outcomes.WithLabelValues("compensated").Inc()
			}
			payID := res.Order.PaymentIntentID
			if payID == "" {
				payID = wh.PaymentID
			}
			if err := p.payment.InitiateRefund(ctx, ports.RefundRequest{
				OrderID:         res.Order.ID,
				PaymentIntentID: payID,
				AmountCents:     res.Order.AmountCents,
				Reason:          "reservation_expired_refunded",
			}); err != nil {
				p.cfg.Logger.WarnContext(ctx, "failed to enqueue refund for expired reservation",
					slog.String("order_id", res.Order.ID),
					slog.String("error", err.Error()),
				)
			}
		} else if p.outcomes != nil {
			p.outcomes.WithLabelValues("confirmed").Inc()
		}
		return nil

	case domain.WebhookFailed:
		job, shouldCompensate, err := p.repo.BeginFailedWebhookCompensation(ctx, ports.FailedWebhookParams{
			WebhookID: wh.WebhookID,
			OrderID:   wh.OrderID,
			Reason:    wh.Reason,
			Now:       now,
		})
		if err != nil {
			return err
		}
		if !shouldCompensate {
			return nil
		}
		job.CorrelationID = corrID

		select {
		case p.compCh <- job:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		default:
			// Backpressure fallback: execute compensation inline if compCh (512) is saturated.
			p.processCompensationJob(context.WithoutCancel(ctx), job)
			return nil
		}

	default:
		return domain.ErrInvalidInput
	}
}

func (p *WebhookProcessor) runCompWorker(ctx context.Context) {
	defer p.wg.Done()
	for job := range p.compCh {
		p.processCompensationJob(ctx, job)
	}
}

func (p *WebhookProcessor) processCompensationJob(ctx context.Context, job ports.CompensationJob) {
	jobCtx := context.WithoutCancel(ctx)
	if job.CorrelationID != "" {
		jobCtx = correlation.WithContext(jobCtx, job.CorrelationID)
	}
	_, corrID := correlation.EnsureContext(jobCtx)

	var releaseErr error
	for attempt := 0; attempt < p.cfg.CompMaxAttempts; attempt++ {
		invCtx, cancel := context.WithTimeout(jobCtx, p.cfg.InventoryTimeout)
		releaseErr = p.inventory.ReleaseReservation(invCtx, job.ReservationID, job.Reason)
		cancel()
		if releaseErr == nil || errors.Is(releaseErr, domain.ErrReservationNotFound) {
			releaseErr = nil
			break
		}
		if errors.Is(releaseErr, domain.ErrAlreadyConfirmed) {
			p.cfg.Logger.WarnContext(jobCtx, "compensation skipped: reservation already confirmed",
				slog.String("order_id", job.OrderID),
				slog.String("reservation_id", job.ReservationID),
			)
			return
		}
		if attempt < p.cfg.CompMaxAttempts-1 {
			backoff := p.cfg.CompBaseBackoff << attempt
			if backoff > p.cfg.CompMaxBackoff || backoff <= 0 {
				backoff = p.cfg.CompMaxBackoff
			}
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}

	if releaseErr != nil {
		p.cfg.Logger.ErrorContext(jobCtx, "compensation release exhausted retries",
			slog.String("order_id", job.OrderID),
			slog.String("error", releaseErr.Error()),
		)
		return
	}

	now := p.clock.Now().UTC()
	finCtx, cancelFin := context.WithTimeout(jobCtx, 5*time.Second)
	defer cancelFin()

	if err := p.repo.FinalizeCompensation(finCtx, ports.FinalizeCompensationParams{
		OrderID:      job.OrderID,
		TargetStatus: domain.StatusFailed,
		Reason:       job.Reason,
		Now:          now,
		BuildOutbox: func(ord domain.Order) (ports.OutboxMessage, error) {
			return buildOrderOutbox(
				p.ids.NewID(),
				events.EventTypeOrderCancelled,
				ord.ID,
				ord.ProductID,
				ord.StoreID,
				corrID,
				now,
				events.OrderCancelled{
					OrderID:       ord.ID,
					ReservationID: ord.ReservationID,
					UserID:        ord.UserID,
					StoreID:       ord.StoreID,
					ProductID:     ord.ProductID,
					Reason:        job.Reason,
				},
			)
		},
	}); err != nil {
		p.cfg.Logger.ErrorContext(jobCtx, "failed to finalize compensation",
			slog.String("order_id", job.OrderID),
			slog.String("error", err.Error()),
		)
	} else if p.outcomes != nil {
		p.outcomes.WithLabelValues("compensated").Inc()
	}
}

func registerSagaOutcomesMetric(reg prometheus.Registerer) *prometheus.CounterVec {
	if reg == nil {
		return nil
	}
	col := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "checkout_saga_outcomes_total",
		Help: "Total number of checkout saga terminal outcomes by type.",
	}, []string{"outcome"})
	if err := reg.Register(col); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			if existing, ok := already.ExistingCollector.(*prometheus.CounterVec); ok {
				col = existing
			}
		}
	}
	for _, o := range []string{"confirmed", "failed", "compensated"} {
		col.WithLabelValues(o).Add(0)
	}
	return col
}
