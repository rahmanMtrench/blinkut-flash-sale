package replay_test

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	notifapp "github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/application"
	notifdomain "github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/domain"
	notifports "github.com/rahmanMtrench/blinkut-flash-sale/internal/notifier/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/replay"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"go.uber.org/goleak"
)

type fakeCatalogStore struct {
	truncated bool
	rows      int64
	stock     int64
}

func (f *fakeCatalogStore) TruncateCatalog(_ context.Context) error {
	f.truncated = true
	return nil
}

func (f *fakeCatalogStore) CatalogSummary(_ context.Context) (int64, int64, error) {
	return f.rows, f.stock, nil
}

type fakeOffsetAdmin struct {
	resetCalled bool
	lags        []int64
	idx         int
}

func (f *fakeOffsetAdmin) ResetGroupToEarliest(_ context.Context, _, _ string) error {
	f.resetCalled = true
	return nil
}

func (f *fakeOffsetAdmin) GroupLag(_ context.Context, _, _ string) (int64, error) {
	if f.idx >= len(f.lags) {
		return 0, nil
	}
	v := f.lags[f.idx]
	f.idx++
	return v, nil
}

func TestRebuildCatalog_TruncatesResetsWaitsForZeroLagAndVerifies(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	store := &fakeCatalogStore{rows: 20, stock: 500}
	admin := &fakeOffsetAdmin{lags: []int64{12, 4, 0}}

	summary, err := replay.RebuildCatalog(context.Background(), store, admin, replay.RebuildOptions{
		Group:        "catalog-projector",
		Topic:        events.TopicInventoryEvents,
		PollInterval: 5 * time.Millisecond,
		Timeout:      2 * time.Second,
	})
	if err != nil {
		t.Fatalf("RebuildCatalog: %v", err)
	}
	if !store.truncated || !admin.resetCalled || !summary.Verified || summary.FinalLag != 0 || summary.TotalStock != 500 {
		t.Fatalf("unexpected rebuild summary: %+v", summary)
	}
}

type memDLQBridge struct {
	mu        sync.Mutex
	dlq       []replay.DLQRecord
	replayed  []publishedRecord
}

type publishedRecord struct {
	topic   string
	key     []byte
	value   []byte
	headers []replay.RecordHeader
}

func (b *memDLQBridge) PublishDLQ(_ context.Context, rec notifports.DLQRecord) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	hdrs := make([]replay.RecordHeader, len(rec.Headers))
	for i, h := range rec.Headers {
		hdrs[i] = replay.RecordHeader{Key: h.Key, Value: h.Value}
	}
	b.dlq = append(b.dlq, replay.DLQRecord{
		Partition: 0,
		Offset:    int64(len(b.dlq)),
		Key:       rec.Key,
		Value:     rec.Value,
		Headers:   hdrs,
	})
	return nil
}

func (b *memDLQBridge) ReadDLQ(_ context.Context) ([]replay.DLQRecord, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := make([]replay.DLQRecord, len(b.dlq))
	copy(cp, b.dlq)
	return cp, nil
}

func (b *memDLQBridge) Publish(_ context.Context, topic string, key, value []byte, headers []replay.RecordHeader) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.replayed = append(b.replayed, publishedRecord{topic: topic, key: key, value: value, headers: headers})
	return nil
}

type recordingSender struct {
	mu   sync.Mutex
	jobs []notifdomain.NotificationJob
}

func (s *recordingSender) Send(_ context.Context, job notifdomain.NotificationJob) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs = append(s.jobs, job)
	return nil
}

func TestPoisonPill_LandsInDLQAndSucceedsAfterReplayDLQ(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	bridge := &memDLQBridge{}
	sender := &recordingSender{}

	pool, err := notifapp.NewWorkerPool(nil, sender, bridge, notifapp.Config{
		Workers:    4,
		QueueSize:  16,
		Backoffs:   []time.Duration{2 * time.Millisecond, 4 * time.Millisecond, 8 * time.Millisecond},
		Registerer: prometheus.NewRegistry(),
		Logger:     logger.New("notifier", 0, &bytes.Buffer{}),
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

	env, err := events.NewEnvelope(
		"evt-e2e-poison",
		events.EventTypeOrderConfirmed,
		"ord-e2e-1",
		"prod-7",
		"store-1",
		"corr-e2e-dlq",
		time.Now().UTC(),
		events.OrderConfirmed{
			OrderID:   "ord-e2e-1",
			UserID:    "user-9",
			StoreID:   "store-1",
			ProductID: "prod-7",
			Quantity:  2,
		},
	)
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	raw, _ := json.Marshal(env)

	poisonRec := notifports.IncomingRecord{
		Topic:     events.TopicCheckoutEvents,
		Partition: 5,
		Offset:    99,
		Key:       []byte("prod-7"),
		Value:     raw,
		Headers: []notifports.RecordHeader{
			{Key: correlation.HeaderXCorrelationID, Value: []byte("corr-e2e-dlq")},
			{Key: events.HeaderSimulateFail, Value: []byte("true")},
		},
	}

	// 1. Poison pill fails 3 retries and lands in blinkut.dlq.
	if err := pool.ProcessBatch(ctx, []notifports.IncomingRecord{poisonRec}); err != nil {
		t.Fatalf("ProcessBatch(poison): %v", err)
	}
	if len(bridge.dlq) != 1 || len(sender.jobs) != 0 {
		t.Fatalf("expected 1 DLQ record and 0 sent, got dlq=%d sent=%d", len(bridge.dlq), len(sender.jobs))
	}

	// 2. Dry-run does not publish.
	drySummary, err := replay.ReplayDLQ(ctx, bridge, bridge, replay.ReplayDLQOptions{
		EventType: events.EventTypeOrderConfirmed,
		DryRun:    true,
	})
	if err != nil {
		t.Fatalf("ReplayDLQ(dry-run): %v", err)
	}
	if drySummary.Matched != 1 || drySummary.Replayed != 0 || len(bridge.replayed) != 0 {
		t.Fatalf("unexpected dry-run summary: %+v", drySummary)
	}

	// 3. --mode=replay-dlq strips X-Simulate-Fail, attaches X-Replayed: true, preserves partition_key & original_topic.
	summary, err := replay.ReplayDLQ(ctx, bridge, bridge, replay.ReplayDLQOptions{
		EventType: events.EventTypeOrderConfirmed,
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("ReplayDLQ: %v", err)
	}
	if summary.Replayed != 1 || summary.ReplayedByTopic[events.TopicCheckoutEvents] != 1 || len(bridge.replayed) != 1 {
		t.Fatalf("unexpected replay summary: %+v", summary)
	}

	rep := bridge.replayed[0]
	if rep.topic != events.TopicCheckoutEvents || string(rep.key) != "prod-7" {
		t.Fatalf("unexpected replayed topic/key: topic=%q key=%q", rep.topic, string(rep.key))
	}

	var hasReplayed bool
	var notifHdrs []notifports.RecordHeader
	for _, h := range rep.headers {
		if h.Key == events.HeaderSimulateFail || h.Key == events.HeaderFailureReason {
			t.Fatalf("failure header %q was not stripped", h.Key)
		}
		if h.Key == events.HeaderReplayed && string(h.Value) == "true" {
			hasReplayed = true
		}
		notifHdrs = append(notifHdrs, notifports.RecordHeader{Key: h.Key, Value: h.Value})
	}
	if !hasReplayed {
		t.Fatal("expected X-Replayed: true header on replayed record")
	}

	// 4. Notifier processes replayed record and succeeds!
	if err := pool.ProcessBatch(ctx, []notifports.IncomingRecord{{
		Topic:     rep.topic,
		Partition: 5,
		Offset:    100,
		Key:       rep.key,
		Value:     rep.value,
		Headers:   notifHdrs,
	}}); err != nil {
		t.Fatalf("ProcessBatch(replayed): %v", err)
	}
	if len(sender.jobs) != 1 || !sender.jobs[0].Replayed || sender.jobs[0].OrderID != "ord-e2e-1" {
		t.Fatalf("expected replayed notification delivery, got %+v", sender.jobs)
	}
}
