// Package application implements the Blinkut Notification Worker pool, orchestrating
// bounded 16-worker concurrency, Redis idempotent deduplication, 3x exponential backoff
// retries, and terminal dead-letter queue routing to blinkut.dlq.
package application

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

const (
	defaultWorkers   = 16
	defaultQueueSize = 256
	defaultDedupTTL  = 24 * time.Hour
	defaultIOTimeout = 2 * time.Second
)

var defaultBackoffs = []time.Duration{
	100 * time.Millisecond,
	300 * time.Millisecond,
	900 * time.Millisecond,
}

// Config configures the Notification WorkerPool size, retry schedule, dedup TTL,
// Prometheus metrics registry, and logger.
type Config struct {
	Workers    int
	QueueSize  int
	DedupTTL   time.Duration
	Backoffs   []time.Duration
	SleepFn    func(context.Context, time.Duration) bool
	Registerer prometheus.Registerer
	Logger     *slog.Logger
}

type poolTask struct {
	ctx  context.Context
	rec  ports.IncomingRecord
	wg   *sync.WaitGroup
	errs []error
	idx  int
}

// WorkerPool processes checkout.events notification records across a fixed pool of
// goroutines reading from a bounded buffered channel, enforcing dedup, 3x backoff
// retries, and blinkut.dlq routing.
type WorkerPool struct {
	dedup    ports.Deduplicator
	sender   ports.Sender
	dlq      ports.DLQProducer
	cfg      Config
	dlqTotal prometheus.Counter

	tasks     chan poolTask
	wg        sync.WaitGroup
	startOnce sync.Once
	closeOnce sync.Once
}

// NewWorkerPool constructs a WorkerPool backed by dedup, sender, and dlq.
// Returns an error if sender or dlq is nil or Prometheus metric registration fails.
func NewWorkerPool(dedup ports.Deduplicator, sender ports.Sender, dlq ports.DLQProducer, cfg Config) (*WorkerPool, error) {
	if sender == nil {
		return nil, errors.New("notifier: sender must not be nil")
	}
	if dlq == nil {
		return nil, errors.New("notifier: dlq producer must not be nil")
	}
	if cfg.Workers <= 0 {
		cfg.Workers = defaultWorkers
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = defaultQueueSize
	}
	if cfg.DedupTTL <= 0 {
		cfg.DedupTTL = defaultDedupTTL
	}
	if len(cfg.Backoffs) == 0 {
		cfg.Backoffs = append([]time.Duration(nil), defaultBackoffs...)
	}
	if cfg.SleepFn == nil {
		cfg.SleepFn = sleepCtx
	}
	if cfg.Registerer == nil {
		cfg.Registerer = prometheus.DefaultRegisterer
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	dlqTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dlq_messages_total",
		Help: "Total number of notification messages routed to blinkut.dlq after exhausting retries.",
	})
	if err := cfg.Registerer.Register(dlqTotal); err != nil {
		var already prometheus.AlreadyRegisteredError
		if !errors.As(err, &already) {
			return nil, fmt.Errorf("notifier: register dlq metric: %w", err)
		}
		if existing, ok := already.ExistingCollector.(prometheus.Counter); ok {
			dlqTotal = existing
		}
	}

	return &WorkerPool{
		dedup:    dedup,
		sender:   sender,
		dlq:      dlq,
		cfg:      cfg,
		dlqTotal: dlqTotal,
		tasks:    make(chan poolTask, cfg.QueueSize),
	}, nil
}

// Start launches cfg.Workers worker goroutines. Calling Start multiple times is a no-op.
func (p *WorkerPool) Start(ctx context.Context) {
	p.startOnce.Do(func() {
		for range p.cfg.Workers {
			p.wg.Add(1)
			go p.runWorker(ctx)
		}
	})
}

// Drain closes the internal task channel once and waits for all workers to exit
// or until ctx expires.
func (p *WorkerPool) Drain(ctx context.Context) error {
	p.closeOnce.Do(func() {
		close(p.tasks)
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

// ProcessBatch fans out records across the bounded worker pool and waits for all
// records in the batch to complete (deliver, deduplicate, skip, or route to blinkut.dlq)
// before returning so the Kafka consumer can safely commit offsets.
func (p *WorkerPool) ProcessBatch(ctx context.Context, records []ports.IncomingRecord) error {
	if len(records) == 0 {
		return nil
	}
	var batchWG sync.WaitGroup
	errs := make([]error, len(records))

	for i, rec := range records {
		batchWG.Add(1)
		task := poolTask{
			ctx:  ctx,
			rec:  rec,
			wg:   &batchWG,
			errs: errs,
			idx:  i,
		}
		select {
		case p.tasks <- task:
		case <-ctx.Done():
			batchWG.Done()
			errs[i] = ctx.Err()
		}
	}
	batchWG.Wait()
	return errors.Join(errs...)
}

func (p *WorkerPool) runWorker(poolCtx context.Context) {
	defer p.wg.Done()
	for task := range p.tasks {
		msgCtx := context.WithoutCancel(poolCtx)
		if task.ctx != nil && task.ctx.Err() != nil {
			task.errs[task.idx] = task.ctx.Err()
			task.wg.Done()
			continue
		}
		task.errs[task.idx] = p.handleRecord(msgCtx, task.rec)
		task.wg.Done()
	}
}

func (p *WorkerPool) handleRecord(ctx context.Context, rec ports.IncomingRecord) error {
	var simulateFail bool
	var replayed bool
	for _, h := range rec.Headers {
		if strings.EqualFold(h.Key, correlation.HeaderXCorrelationID) {
			if v := strings.TrimSpace(string(h.Value)); v != "" {
				ctx = correlation.WithContext(ctx, v)
			}
		} else if strings.EqualFold(h.Key, events.HeaderSimulateFail) && strings.EqualFold(strings.TrimSpace(string(h.Value)), "true") {
			simulateFail = true
		} else if strings.EqualFold(h.Key, events.HeaderReplayed) && strings.EqualFold(strings.TrimSpace(string(h.Value)), "true") {
			replayed = true
		}
	}

	job, shouldNotify, parseErr := domain.ParseCheckoutEvent(rec.Value)
	if parseErr == nil && !shouldNotify && !simulateFail {
		// Non-notification checkout events (OrderCreated, PaymentSucceeded, PaymentFailed) advance cleanly.
		return nil
	}
	if parseErr == nil {
		if _, ok := correlation.FromContext(ctx); !ok && job.CorrelationID != "" {
			ctx = correlation.WithContext(ctx, job.CorrelationID)
		}
		job.Replayed = replayed
	}

	var lastErr error
	maxAttempts := len(p.cfg.Backoffs) + 1
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if parseErr != nil {
			lastErr = parseErr
		} else if simulateFail {
			lastErr = domain.ErrSimulatedPoisonPill
		} else {
			lastErr = p.deliverOnce(ctx, job)
		}

		if lastErr == nil {
			return nil
		}

		if attempt < len(p.cfg.Backoffs) {
			p.cfg.Logger.WarnContext(ctx, "notification delivery failed, scheduling retry",
				slog.Int("attempt", attempt+1),
				slog.Duration("backoff", p.cfg.Backoffs[attempt]),
				slog.String("event_id", job.EventID),
				slog.String("error", lastErr.Error()),
			)
			if !p.cfg.SleepFn(ctx, p.cfg.Backoffs[attempt]) {
				return ctx.Err()
			}
		}
	}

	// Exhausted all 3 retries: route to blinkut.dlq and increment dlq_messages_total.
	if err := p.sendToDLQ(ctx, rec, job, lastErr); err != nil {
		p.cfg.Logger.ErrorContext(ctx, "failed to publish poison pill to blinkut.dlq",
			slog.String("event_id", job.EventID),
			slog.String("error", err.Error()),
		)
		return err
	}

	p.dlqTotal.Inc()
	p.cfg.Logger.ErrorContext(ctx, "routed poison message to blinkut.dlq after retries",
		slog.String("event_id", job.EventID),
		slog.String("event_type", job.EventType),
		slog.String("original_topic", rec.Topic),
		slog.Int("original_partition", int(rec.Partition)),
		slog.Int64("original_offset", rec.Offset),
		slog.String("error_reason", lastErr.Error()),
	)
	return nil
}

func (p *WorkerPool) deliverOnce(ctx context.Context, job domain.NotificationJob) error {
	dedupKey := "notif:dedup:" + job.EventID
	acquired := true
	if p.dedup != nil {
		dedupCtx, cancel := context.WithTimeout(ctx, defaultIOTimeout)
		var err error
		acquired, err = p.dedup.Acquire(dedupCtx, dedupKey, p.cfg.DedupTTL)
		cancel()
		if err != nil {
			return fmt.Errorf("notifier: acquire dedup %s: %w", dedupKey, err)
		}
		if !acquired {
			p.cfg.Logger.InfoContext(ctx, "skipped duplicate notification event",
				slog.String("event_id", job.EventID),
				slog.String("order_id", job.OrderID),
			)
			return nil
		}
	}

	sendCtx, cancelSend := context.WithTimeout(ctx, defaultIOTimeout)
	err := p.sender.Send(sendCtx, job)
	cancelSend()
	if err != nil {
		// Release dedup key on failure so subsequent retries or DLQ replays can still deliver.
		if p.dedup != nil && acquired {
			relCtx, cancelRel := context.WithTimeout(context.WithoutCancel(ctx), defaultIOTimeout)
			_ = p.dedup.Release(relCtx, dedupKey)
			cancelRel()
		}
		return err
	}
	return nil
}

func (p *WorkerPool) sendToDLQ(ctx context.Context, rec ports.IncomingRecord, job domain.NotificationJob, cause error) error {
	failedAt := time.Now().UTC()
	dlqMsg := events.DLQMessage{
		OriginalTopic:     rec.Topic,
		OriginalPartition: rec.Partition,
		OriginalOffset:    rec.Offset,
		PartitionKey:      string(rec.Key),
		EventType:         job.EventType,
		EventID:           job.EventID,
		ErrorReason:       cause.Error(),
		FailedAt:          failedAt,
	}
	if json.Valid(rec.Value) {
		dlqMsg.OriginalMessage = json.RawMessage(rec.Value)
	} else {
		dlqMsg.OriginalRawBase64 = base64.StdEncoding.EncodeToString(rec.Value)
	}

	payload, err := json.Marshal(dlqMsg)
	if err != nil {
		return fmt.Errorf("marshal dlq message: %w", err)
	}

	headers := make([]ports.RecordHeader, 0, len(rec.Headers)+5)
	headers = append(headers, rec.Headers...)
	headers = append(headers,
		ports.RecordHeader{Key: events.HeaderOriginalTopic, Value: []byte(rec.Topic)},
		ports.RecordHeader{Key: events.HeaderOriginalPartition, Value: []byte(strconv.FormatInt(int64(rec.Partition), 10))},
		ports.RecordHeader{Key: events.HeaderOriginalOffset, Value: []byte(strconv.FormatInt(rec.Offset, 10))},
		ports.RecordHeader{Key: events.HeaderFailureReason, Value: []byte(cause.Error())},
		ports.RecordHeader{Key: events.HeaderFailedAt, Value: []byte(failedAt.Format(time.RFC3339Nano))},
	)

	dlqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	return p.dlq.PublishDLQ(dlqCtx, ports.DLQRecord{
		Topic:   events.TopicDLQ,
		Key:     rec.Key,
		Value:   payload,
		Headers: headers,
	})
}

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
