// Package outbox implements a reusable, sharded Transactional Outbox Relay that polls
// unpublished rows from PostgreSQL, preserves strict per-partition_key ordering via
// FNV-32 worker sharding, publishes to Redpanda with X-Correlation-ID headers, and
// marks rows published only after broker acknowledgment.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultPollInterval   = 50 * time.Millisecond
	defaultBatchSize      = 200
	defaultNumWorkers     = 8
	defaultBaseBackoff    = 50 * time.Millisecond
	defaultMaxBackoff     = 5 * time.Second
	defaultPublishTimeout = 5 * time.Second
)

// Event represents a single unpublished row fetched from an outbox_events table.
type Event struct {
	ID            string
	Topic         string
	AggregateID   string
	PartitionKey  string
	EventType     string
	Payload       []byte
	CorrelationID string
	CreatedAt     time.Time
}

// BatchProcessor processes a locked batch of unpublished outbox events and returns
// the slice of event IDs that were durably acknowledged by the broker.
type BatchProcessor = func(ctx context.Context, batch []Event) (ackedIDs []string, err error)

// Store abstracts transactional access to an outbox_events table.
// Implementations must lock selected rows (e.g., FOR UPDATE SKIP LOCKED) for the
// duration of fn and set published_at = NOW() only for the returned ackedIDs.
type Store interface {
	WithPendingBatch(ctx context.Context, limit int, fn BatchProcessor) error
	OldestUnpublishedAge(ctx context.Context) (time.Duration, error)
}

// Broker abstracts synchronous message publishing to Redpanda/Kafka.
type Broker interface {
	Publish(ctx context.Context, topic string, key []byte, value []byte, headers []kgo.RecordHeader) error
}

// Config configures a Relay instance. Zero values use safe production defaults.
type Config struct {
	Service        string
	Topic          string
	PollInterval   time.Duration
	BatchSize      int
	NumWorkers     int
	BaseBackoff    time.Duration
	MaxBackoff     time.Duration
	PublishTimeout time.Duration
	Registerer     prometheus.Registerer
	Logger         *slog.Logger
}

// workerJob pairs an outbox Event with a batch-scoped acknowledgment slot so the
// dispatcher can collect acked IDs across sharded workers without shared-map locking.
type workerJob struct {
	event      Event
	batchDone  *sync.WaitGroup
	resultIdx  int
	ackedFlags []bool
	errs       []error
}

// Relay continuously polls a Store for unpublished outbox_events and publishes them
// through sharded worker channels to a Broker while preserving strict per-partition_key ordering.
// Only a single Run call should be active per Relay instance.
type Relay struct {
	store          Store
	broker         Broker
	cfg            Config
	lagGauge       prometheus.Gauge
	publishedTotal prometheus.Counter
}

// NewRelay validates store, broker, and cfg, registers outbox Prometheus metrics,
// and returns a configured Relay ready to Run.
func NewRelay(store Store, broker Broker, cfg Config) (*Relay, error) {
	if store == nil {
		return nil, errors.New("outbox: store must not be nil")
	}
	if broker == nil {
		return nil, errors.New("outbox: broker must not be nil")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultBatchSize
	}
	if cfg.NumWorkers <= 0 {
		cfg.NumWorkers = defaultNumWorkers
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = defaultBaseBackoff
	}
	if cfg.MaxBackoff < cfg.BaseBackoff {
		cfg.MaxBackoff = defaultMaxBackoff
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = defaultPublishTimeout
	}
	if cfg.Registerer == nil {
		cfg.Registerer = prometheus.DefaultRegisterer
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	lagGauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "outbox_lag_seconds",
		Help: "Age in seconds of the oldest unpublished event in the outbox.",
	})
	publishedTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "outbox_published_total",
		Help: "Total number of outbox events acknowledged by the broker.",
	})
	if err := registerOrReuse(cfg.Registerer, lagGauge, publishedTotal); err != nil {
		return nil, fmt.Errorf("outbox: register metrics: %w", err)
	}

	return &Relay{
		store:          store,
		broker:         broker,
		cfg:            cfg,
		lagGauge:       lagGauge,
		publishedTotal: publishedTotal,
	}, nil
}

// registerOrReuse registers Prometheus collectors on reg and ignores AlreadyRegisteredError
// when multiple outbox relays share a process-wide registry.
func registerOrReuse(reg prometheus.Registerer, cols ...prometheus.Collector) error {
	for _, c := range cols {
		if err := reg.Register(c); err != nil {
			var already prometheus.AlreadyRegisteredError
			if !errors.As(err, &already) {
				return err
			}
		}
	}
	return nil
}

// ShardIndex deterministically maps partitionKey to a worker index in [0, numWorkers)
// using FNV-1 32-bit hashing so identical partition keys always serialize onto one worker.
func ShardIndex(partitionKey string, numWorkers int) int {
	if numWorkers <= 1 {
		return 0
	}
	h := fnv.New32()
	_, _ = h.Write([]byte(partitionKey))
	return int(h.Sum32() % uint32(numWorkers))
}

// Run starts the sharded worker pool and polls the outbox store at PollInterval until
// ctx is canceled. It drains all in-flight worker jobs before returning nil so zero
// goroutines are leaked on shutdown.
func (r *Relay) Run(ctx context.Context) error {
	workerChans := make([]chan workerJob, r.cfg.NumWorkers)
	var workersWG sync.WaitGroup

	for i := range r.cfg.NumWorkers {
		ch := make(chan workerJob, r.cfg.BatchSize)
		workerChans[i] = ch
		workersWG.Add(1)
		go r.runWorker(ctx, ch, &workersWG)
	}

	defer func() {
		// Close channels only after the poll loop stops sending so sends never panic.
		for _, ch := range workerChans {
			close(ch)
		}
		workersWG.Wait()
	}()

	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()

	var consecutiveFailures int
	for {
		if err := r.pollOnce(ctx, workerChans); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			consecutiveFailures++
			r.cfg.Logger.WarnContext(ctx, "outbox poll batch failed",
				slog.Int("attempt", consecutiveFailures),
				slog.String("error", err.Error()),
			)
			wait := backoffWithJitter(consecutiveFailures, r.cfg.BaseBackoff, r.cfg.MaxBackoff)
			if !sleepCtx(ctx, wait) {
				return nil
			}
			continue
		}
		consecutiveFailures = 0

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// pollOnce refreshes outbox_lag_seconds and processes up to BatchSize pending events.
func (r *Relay) pollOnce(ctx context.Context, workerChans []chan workerJob) error {
	if age, err := r.store.OldestUnpublishedAge(ctx); err == nil {
		r.lagGauge.Set(age.Seconds())
	}

	return r.store.WithPendingBatch(ctx, r.cfg.BatchSize, func(txCtx context.Context, batch []Event) ([]string, error) {
		if len(batch) == 0 {
			return nil, nil
		}

		ackedFlags := make([]bool, len(batch))
		errs := make([]error, len(batch))
		var batchWG sync.WaitGroup

		for i, evt := range batch {
			shard := ShardIndex(evt.PartitionKey, len(workerChans))
			batchWG.Add(1)
			select {
			case workerChans[shard] <- workerJob{
				event:      evt,
				batchDone:  &batchWG,
				resultIdx:  i,
				ackedFlags: ackedFlags,
				errs:       errs,
			}:
			case <-txCtx.Done():
				batchWG.Done()
				return nil, txCtx.Err()
			}
		}

		batchWG.Wait()

		ackedIDs := make([]string, 0, len(batch))
		var batchErrs []error
		for i, ok := range ackedFlags {
			if ok {
				ackedIDs = append(ackedIDs, batch[i].ID)
			} else if errs[i] != nil {
				batchErrs = append(batchErrs, errs[i])
			}
		}
		if len(ackedIDs) > 0 {
			r.publishedTotal.Add(float64(len(ackedIDs)))
		}
		if age, err := r.store.OldestUnpublishedAge(txCtx); err == nil && len(batchErrs) == 0 && len(ackedIDs) == len(batch) {
			// Reset lag promptly when the polled batch clears the queue.
			r.lagGauge.Set(age.Seconds())
		}
		return ackedIDs, errors.Join(batchErrs...)
	})
}

// runWorker sequentially processes events hashed to its shard.
// Because a single batch's events arrive in created_at ASC order, tracking failed
// partition keys per batch guarantees an earlier failure blocks later events for
// the same partition_key while allowing independent keys on the same shard to proceed.
func (r *Relay) runWorker(ctx context.Context, ch <-chan workerJob, wg *sync.WaitGroup) {
	defer wg.Done()

	var currentBatch *sync.WaitGroup
	var failedKeys map[string]struct{}

	for job := range ch {
		if job.batchDone != currentBatch {
			currentBatch = job.batchDone
			failedKeys = make(map[string]struct{})
		}

		if _, blocked := failedKeys[job.event.PartitionKey]; blocked {
			job.errs[job.resultIdx] = errors.New("outbox: blocked by earlier partition_key failure")
			job.batchDone.Done()
			continue
		}

		if err := r.publishEvent(ctx, job.event); err != nil {
			// Halt subsequent events for this partition_key in the current batch to uphold FIFO order.
			failedKeys[job.event.PartitionKey] = struct{}{}
			job.errs[job.resultIdx] = err
			job.batchDone.Done()
			continue
		}

		job.ackedFlags[job.resultIdx] = true
		job.batchDone.Done()
	}
}

// publishEvent sends a single Event to the Broker with X-Correlation-ID and event metadata headers.
func (r *Relay) publishEvent(ctx context.Context, evt Event) error {
	topic := evt.Topic
	if topic == "" {
		topic = r.cfg.Topic
	}
	if topic == "" {
		return fmt.Errorf("outbox: empty topic for event %s", evt.ID)
	}

	pubCtx, cancel := context.WithTimeout(ctx, r.cfg.PublishTimeout)
	defer cancel()
	if evt.CorrelationID != "" {
		pubCtx = correlation.WithContext(pubCtx, evt.CorrelationID)
	}

	headers := []kgo.RecordHeader{
		{Key: "event_id", Value: []byte(evt.ID)},
		{Key: "event_type", Value: []byte(evt.EventType)},
	}
	headers = correlation.InjectKafkaHeaders(pubCtx, headers)

	return r.broker.Publish(pubCtx, topic, []byte(evt.PartitionKey), evt.Payload, headers)
}

// backoffWithJitter computes capped exponential backoff with full jitter in [0, cap].
func backoffWithJitter(attempt int, base, maxDur time.Duration) time.Duration {
	if attempt <= 1 {
		return base
	}
	shift := min(attempt-1, 16)
	ceiling := base << shift
	if ceiling <= 0 || ceiling > maxDur {
		ceiling = maxDur
	}
	// Full jitter prevents thundering-herd retries when multiple pods reconnect together.
	jittered := time.Duration(rand.Int64N(int64(ceiling) + 1))
	if jittered < base/2 {
		return base / 2
	}
	return jittered
}

// sleepCtx blocks for d or returns false immediately if ctx is canceled.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
