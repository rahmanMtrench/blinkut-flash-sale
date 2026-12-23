package application_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"go.uber.org/goleak"
)

type memDedup struct {
	mu   sync.Mutex
	keys map[string]struct{}
}

func newMemDedup() *memDedup {
	return &memDedup{keys: make(map[string]struct{})}
}

func (m *memDedup) Acquire(_ context.Context, key string, _ time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.keys[key]; exists {
		return false, nil
	}
	m.keys[key] = struct{}{}
	return true, nil
}

func (m *memDedup) Release(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.keys, key)
	return nil
}

type mockSender struct {
	mu           sync.Mutex
	sent         []domain.NotificationJob
	failFirstN   int
	calls        atomic.Int64
	active       atomic.Int64
	maxActive    atomic.Int64
	perSendDelay time.Duration
}

func (s *mockSender) Send(ctx context.Context, job domain.NotificationJob) error {
	cur := s.active.Add(1)
	for {
		prev := s.maxActive.Load()
		if cur <= prev || s.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer s.active.Add(-1)

	if s.perSendDelay > 0 {
		select {
		case <-time.After(s.perSendDelay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	n := s.calls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if int(n) <= s.failFirstN {
		return errors.New("smtp 503 temporary unavailable")
	}
	s.sent = append(s.sent, job)
	return nil
}

type mockDLQ struct {
	mu      sync.Mutex
	records []ports.DLQRecord
}

func (d *mockDLQ) PublishDLQ(_ context.Context, rec ports.DLQRecord) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.records = append(d.records, rec)
	return nil
}

func makeOrderConfirmedRecord(t *testing.T, eventID, orderID, productID, corrID string, extraHeaders ...ports.RecordHeader) ports.IncomingRecord {
	t.Helper()
	env, err := events.NewEnvelope(
		eventID,
		events.EventTypeOrderConfirmed,
		orderID,
		productID,
		"store-1",
		corrID,
		time.Now().UTC(),
		events.OrderConfirmed{
			OrderID:   orderID,
			UserID:    "user-1",
			StoreID:   "store-1",
			ProductID: productID,
			Quantity:  1,
		},
	)
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	hdrs := append([]ports.RecordHeader{
		{Key: correlation.HeaderXCorrelationID, Value: []byte(corrID)},
	}, extraHeaders...)
	return ports.IncomingRecord{
		Topic:     events.TopicCheckoutEvents,
		Partition: 3,
		Offset:    42,
		Key:       []byte(productID),
		Value:     raw,
		Headers:   hdrs,
	}
}

func TestWorkerPool_Bounded16WorkersAndDeduplication(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	dedup := newMemDedup()
	sender := &mockSender{perSendDelay: 15 * time.Millisecond}
	dlq := &mockDLQ{}
	var logBuf bytes.Buffer
	log := logger.New("notifier", slog.LevelInfo, &logBuf)

	pool, err := application.NewWorkerPool(dedup, sender, dlq, application.Config{
		Workers:    16,
		QueueSize:  64,
		Backoffs:   []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond},
		Registerer: prometheus.NewRegistry(),
		Logger:     log,
	})
	if err != nil {
		t.Fatalf("NewWorkerPool: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	pool.Start(ctx)
	t.Cleanup(func() {
		cancel()
		_ = pool.Drain(context.Background())
	})

	// Submit 32 concurrent jobs + 1 duplicate event_id.
	var batch []ports.IncomingRecord
	for i := range 32 {
		id := "evt-" + string(rune('a'+i%26)) + "-" + string(rune('0'+i/26))
		batch = append(batch, makeOrderConfirmedRecord(t, id, "ord-"+id, "prod-1", "corr-"+id))
	}
	// Duplicate of batch[0].
	batch = append(batch, batch[0])

	if err := pool.ProcessBatch(ctx, batch); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}

	if got := len(sender.sent); got != 32 {
		t.Fatalf("expected 32 unique notifications sent, got %d", got)
	}
	if maxAct := sender.maxActive.Load(); maxAct > 16 || maxAct < 2 {
		t.Fatalf("expected bounded concurrency in [2, 16], got %d", maxAct)
	}
	if len(dlq.records) != 0 {
		t.Fatalf("expected 0 DLQ records, got %d", len(dlq.records))
	}
	if !strings.Contains(logBuf.String(), `"correlation_id":"corr-`) {
		t.Fatalf("expected correlation_id in structured logs")
	}
}

func TestWorkerPool_PoisonPillRetries3TimesAndRoutesToDLQ(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	dedup := newMemDedup()
	sender := &mockSender{}
	dlq := &mockDLQ{}
	reg := prometheus.NewRegistry()

	var sleeps []time.Duration
	var sleepMu sync.Mutex

	pool, err := application.NewWorkerPool(dedup, sender, dlq, application.Config{
		Workers:   4,
		QueueSize: 16,
		Backoffs:  []time.Duration{100 * time.Millisecond, 300 * time.Millisecond, 900 * time.Millisecond},
		SleepFn: func(_ context.Context, d time.Duration) bool {
			sleepMu.Lock()
			sleeps = append(sleeps, d)
			sleepMu.Unlock()
			return true
		},
		Registerer: reg,
		Logger:     logger.New("notifier", slog.LevelInfo, &bytes.Buffer{}),
	})
	if err != nil {
		t.Fatalf("NewWorkerPool: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	pool.Start(ctx)
	t.Cleanup(func() {
		cancel()
		_ = pool.Drain(context.Background())
	})

	poison := makeOrderConfirmedRecord(
		t,
		"evt-poison-1",
		"ord-poison-1",
		"prod-9",
		"corr-poison-1",
		ports.RecordHeader{Key: events.HeaderSimulateFail, Value: []byte("true")},
	)

	if err := pool.ProcessBatch(ctx, []ports.IncomingRecord{poison}); err != nil {
		t.Fatalf("ProcessBatch should not error when poison pill is routed to DLQ: %v", err)
	}

	// Verify exact 3 backoff sleeps: 100ms, 300ms, 900ms.
	if len(sleeps) != 3 || sleeps[0] != 100*time.Millisecond || sleeps[1] != 300*time.Millisecond || sleeps[2] != 900*time.Millisecond {
		t.Fatalf("expected 3 exponential backoff sleeps [100ms, 300ms, 900ms], got %v", sleeps)
	}

	if len(dlq.records) != 1 {
		t.Fatalf("expected 1 DLQ record, got %d", len(dlq.records))
	}
	dlqRec := dlq.records[0]
	if dlqRec.Topic != events.TopicDLQ || string(dlqRec.Key) != "prod-9" {
		t.Fatalf("unexpected DLQ topic/key: topic=%q key=%q", dlqRec.Topic, string(dlqRec.Key))
	}

	var dlqBody events.DLQMessage
	if err := json.Unmarshal(dlqRec.Value, &dlqBody); err != nil {
		t.Fatalf("decode DLQMessage: %v", err)
	}
	if dlqBody.OriginalTopic != events.TopicCheckoutEvents ||
		dlqBody.OriginalPartition != 3 ||
		dlqBody.OriginalOffset != 42 ||
		dlqBody.FailedAt.IsZero() ||
		dlqBody.ErrorReason == "" ||
		len(dlqBody.OriginalMessage) == 0 {
		t.Fatalf("incomplete DLQMessage metadata: %+v", dlqBody)
	}

	// Verify dlq_messages_total counter incremented.
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	var dlqCount float64
	for _, mf := range mfs {
		if mf.GetName() == "dlq_messages_total" && mf.GetType() == dto.MetricType_COUNTER {
			dlqCount = mf.GetMetric()[0].GetCounter().GetValue()
		}
	}
	if dlqCount != 1 {
		t.Fatalf("dlq_messages_total = %v, want 1", dlqCount)
	}

	// Verify dedup key was released on failure so replay succeeds!
	replayed := makeOrderConfirmedRecord(
		t,
		"evt-poison-1",
		"ord-poison-1",
		"prod-9",
		"corr-poison-1",
		ports.RecordHeader{Key: events.HeaderReplayed, Value: []byte("true")},
	)
	if err := pool.ProcessBatch(ctx, []ports.IncomingRecord{replayed}); err != nil {
		t.Fatalf("ProcessBatch(replayed): %v", err)
	}
	if len(sender.sent) != 1 || sender.sent[0].OrderID != "ord-poison-1" {
		t.Fatalf("expected replayed message to deliver notification, sent=%+v", sender.sent)
	}
}
