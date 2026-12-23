package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

const (
	defaultReaperPollInterval = 500 * time.Millisecond
	defaultReaperBatchSize    = 100
	defaultReaperChannelSize  = 256
	defaultReaperNumWorkers   = 4
	defaultReaperJobTimeout   = 5 * time.Second
)

// ReaperConfig configures the concurrent TTL reservation reaper worker pool.
// Zero-valued fields fall back to safe production defaults.
type ReaperConfig struct {
	PollInterval time.Duration
	BatchSize    int
	ChannelSize  int
	NumWorkers   int
	JobTimeout   time.Duration
	Registerer   prometheus.Registerer
	Logger       *slog.Logger
}

// TTLReaper periodically scans for expired HELD reservations and dispatches their UUIDs
// through a bounded channel to a fixed worker pool that transitions HELD -> EXPIRED,
// restores available_stock, and emits InventoryExpired outbox events.
// Only a single Run call should be active per TTLReaper instance.
type TTLReaper struct {
	repo         ports.ReaperRepository
	ids          ports.IDGenerator
	clock        ports.Clock
	cfg          ReaperConfig
	expiredTotal prometheus.Counter
}

// NewTTLReaper validates dependencies, applies ReaperConfig defaults, registers the
// inventory_reservations_expired_total Prometheus counter, and returns a ready TTLReaper.
func NewTTLReaper(
	repo ports.ReaperRepository,
	ids ports.IDGenerator,
	clock ports.Clock,
	cfg ReaperConfig,
) (*TTLReaper, error) {
	if repo == nil {
		return nil, errors.New("inventory: reaper repository must not be nil")
	}
	if ids == nil {
		return nil, errors.New("inventory: id generator must not be nil")
	}
	if clock == nil {
		return nil, errors.New("inventory: clock must not be nil")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultReaperPollInterval
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultReaperBatchSize
	}
	if cfg.ChannelSize <= 0 {
		cfg.ChannelSize = defaultReaperChannelSize
	}
	if cfg.NumWorkers <= 0 {
		cfg.NumWorkers = defaultReaperNumWorkers
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = defaultReaperJobTimeout
	}
	if cfg.Registerer == nil {
		cfg.Registerer = prometheus.DefaultRegisterer
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	expiredTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "inventory_reservations_expired_total",
		Help: "Total number of HELD reservations expired and restored to available_stock by the TTL reaper.",
	})
	if err := registerOrReuseCounter(cfg.Registerer, expiredTotal); err != nil {
		return nil, fmt.Errorf("inventory: register reaper metrics: %w", err)
	}

	return &TTLReaper{
		repo:         repo,
		ids:          ids,
		clock:        clock,
		cfg:          cfg,
		expiredTotal: expiredTotal,
	}, nil
}

// registerOrReuseCounter registers c on reg, ignoring AlreadyRegisteredError when
// multiple reaper instances share a process-wide registry.
func registerOrReuseCounter(reg prometheus.Registerer, c prometheus.Counter) error {
	if err := reg.Register(c); err != nil {
		var already prometheus.AlreadyRegisteredError
		if !errors.As(err, &already) {
			return err
		}
	}
	return nil
}

// Run starts the producer ticker and NumWorkers consumer goroutines, blocking until
// ctx is canceled. On cancellation, the producer stops, closes jobs from the sender
// side, and waits via sync.WaitGroup for all queued jobs to drain cleanly.
func (r *TTLReaper) Run(ctx context.Context) error {
	jobs := make(chan uuid.UUID, r.cfg.ChannelSize)
	var workersWG sync.WaitGroup

	for range r.cfg.NumWorkers {
		workersWG.Add(1)
		go r.runWorker(ctx, jobs, &workersWG)
	}

	defer func() {
		// Close jobs strictly after the producer loop exits so sends never panic.
		close(jobs)
		workersWG.Wait()
	}()

	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()

	for {
		r.produceBatch(ctx, jobs)

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// produceBatch queries up to BatchSize expired reservation IDs and enqueues them onto jobs,
// aborting immediately if ctx is canceled while the channel is full.
func (r *TTLReaper) produceBatch(ctx context.Context, jobs chan<- uuid.UUID) {
	if ctx.Err() != nil {
		return
	}

	queryCtx, cancel := context.WithTimeout(ctx, r.cfg.JobTimeout)
	defer cancel()

	ids, err := r.repo.ListExpiredReservationIDs(queryCtx, r.clock.Now().UTC(), r.cfg.BatchSize)
	if err != nil {
		if ctx.Err() == nil {
			r.cfg.Logger.WarnContext(ctx, "ttl reaper failed to list expired reservations",
				slog.String("error", err.Error()),
			)
		}
		return
	}

	for _, rawID := range ids {
		parsed, err := uuid.Parse(rawID)
		if err != nil {
			r.cfg.Logger.WarnContext(ctx, "ttl reaper skipped invalid reservation uuid",
				slog.String("reservation_id", rawID),
				slog.String("error", err.Error()),
			)
			continue
		}
		select {
		case jobs <- parsed:
		case <-ctx.Done():
			return
		}
	}
}

// runWorker consumes reservation UUIDs from jobs until closed and expires each hold
// inside a bounded-timeout transaction so in-flight jobs finish draining during shutdown.
func (r *TTLReaper) runWorker(ctx context.Context, jobs <-chan uuid.UUID, wg *sync.WaitGroup) {
	defer wg.Done()

	for id := range jobs {
		// Detach cancellation so already-dequeued jobs complete their DB transaction cleanly on shutdown.
		jobCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.JobTimeout)
		jobCtx, corrID := correlation.EnsureContext(jobCtx)
		now := r.clock.Now().UTC()
		eventID := r.ids.NewID()

		expired, err := r.repo.ExpireReservation(jobCtx, ports.ExpireParams{
			ReservationID: id.String(),
			Now:           now,
			BuildOutboxWithStock: func(res domain.Reservation, snap ports.StockSnapshot) (ports.OutboxMessage, error) {
				avail := snap.AvailableStock
				return buildOutboxMessage(
					eventID,
					events.EventTypeInventoryExpired,
					res.ID,
					res.ProductID,
					res.StoreID,
					corrID,
					now,
					events.InventoryExpired{
						ReservationID:  res.ID,
						StoreID:        res.StoreID,
						ProductID:      res.ProductID,
						Quantity:       res.Qty,
						ExpiredAt:      now,
						AvailableStock: &avail,
						Version:        snap.Version,
					},
				)
			},
		})
		cancel()

		if err != nil {
			r.cfg.Logger.WarnContext(jobCtx, "ttl reaper failed to expire reservation",
				slog.String("reservation_id", id.String()),
				slog.String("error", err.Error()),
			)
			continue
		}
		if expired {
			r.expiredTotal.Inc()
		}
	}
}
