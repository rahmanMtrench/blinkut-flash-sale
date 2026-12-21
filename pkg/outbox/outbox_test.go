package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/outbox"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/goleak"
)

// mockOutboxStore simulates PostgreSQL outbox_events with FOR UPDATE SKIP LOCKED semantics.
type mockOutboxStore struct {
	mu     sync.Mutex
	events []*mockRow
}

// mockRow tracks a single simulated outbox row and its publish timestamp.
type mockRow struct {
	event       outbox.Event
	publishedAt *time.Time
}

// Add appends unpublished events to the mock outbox table.
func (s *mockOutboxStore) Add(evts ...outbox.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range evts {
		s.events = append(s.events, &mockRow{event: e})
	}
}

// WithPendingBatch selects unpublished rows in CreatedAt order, runs fn, and marks only ackedIDs published.
func (s *mockOutboxStore) WithPendingBatch(ctx context.Context, limit int, fn func(ctx context.Context, batch []outbox.Event) ([]string, error)) error {
	s.mu.Lock()
	var batch []outbox.Event
	for _, row := range s.events {
		if row.publishedAt == nil {
			batch = append(batch, row.event)
			if len(batch) >= limit {
				break
			}
		}
	}
	s.mu.Unlock()

	if len(batch) == 0 {
		return nil
	}

	ackedIDs, fnErr := fn(ctx, batch)
	if len(ackedIDs) > 0 {
		now := time.Now().UTC()
		ackSet := make(map[string]struct{}, len(ackedIDs))
		for _, id := range ackedIDs {
			ackSet[id] = struct{}{}
		}
		s.mu.Lock()
		for _, row := range s.events {
			if _, ok := ackSet[row.event.ID]; ok {
				row.publishedAt = &now
			}
		}
		s.mu.Unlock()
	}
	return fnErr
}

// OldestUnpublishedAge returns the age of the oldest unpublished event in the mock store.
func (s *mockOutboxStore) OldestUnpublishedAge(ctx context.Context) (time.Duration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var oldest time.Time
	for _, row := range s.events {
		if row.publishedAt == nil {
			if oldest.IsZero() || row.event.CreatedAt.Before(oldest) {
				oldest = row.event.CreatedAt
			}
		}
	}
	if oldest.IsZero() {
		return 0, nil
	}
	return time.Since(oldest), nil
}

// PublishedCount returns how many rows have publishedAt != nil.
func (s *mockOutboxStore) PublishedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.events {
		if r.publishedAt != nil {
			n++
		}
	}
	return n
}

// publishedRecord captures a message sent to the mock Kafka broker.
type publishedRecord struct {
	topic   string
	key     string
	value   string
	headers []kgo.RecordHeader
}

// mockBroker simulates Redpanda with programmable transient failures.
type mockBroker struct {
	mu           sync.Mutex
	records      []publishedRecord
	perKeySeq    map[string][]string
	failFirstN   atomic.Int32
	failPredicate func(key, value string) bool
}

// Publish records the published message or returns an error when configured to fail.
func (b *mockBroker) Publish(ctx context.Context, topic string, key, value []byte, headers []kgo.RecordHeader) error {
	if b.failFirstN.Load() > 0 {
		if b.failFirstN.Add(-1) >= 0 {
			return errors.New("broker transient timeout")
		}
	}

	k := string(key)
	v := string(value)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failPredicate != nil && b.failPredicate(k, v) {
		return errors.New("injected per-key failure")
	}
	if b.perKeySeq == nil {
		b.perKeySeq = make(map[string][]string)
	}
	b.records = append(b.records, publishedRecord{
		topic:   topic,
		key:     k,
		value:   v,
		headers: append([]kgo.RecordHeader(nil), headers...),
	})
	b.perKeySeq[k] = append(b.perKeySeq[k], v)
	return nil
}

// RecordsByKey returns a copy of published values for a given partition key.
func (b *mockBroker) RecordsByKey(key string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, len(b.perKeySeq[key]))
	copy(out, b.perKeySeq[key])
	return out
}

// AllRecords returns a copy of all published records.
func (b *mockBroker) AllRecords() []publishedRecord {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]publishedRecord, len(b.records))
	copy(out, b.records)
	return out
}

// TestRelay_StrictPerProductOrderingAndHeaders verifies that concurrent sharded workers
// preserve strict FIFO ordering per partition_key (product_id), propagate X-Correlation-ID
// headers, update metrics, and shut down without goroutine leaks.
func TestRelay_StrictPerProductOrderingAndHeaders(t *testing.T) {
	defer goleak.VerifyNone(t)

	store := &mockOutboxStore{}
	broker := &mockBroker{}
	reg := prometheus.NewRegistry()

	const numProducts = 10
	const eventsPerProduct = 20
	baseTime := time.Now().Add(-2 * time.Second).UTC()

	for seq := range eventsPerProduct {
		for p := range numProducts {
			prodID := fmt.Sprintf("prod-%02d", p)
			store.Add(outbox.Event{
				ID:            fmt.Sprintf("evt-%02d-%03d", p, seq),
				Topic:         "inventory.events",
				AggregateID:   prodID,
				PartitionKey:  prodID,
				EventType:     "stock.updated",
				Payload:       []byte(fmt.Sprintf("%d", seq)),
				CorrelationID: fmt.Sprintf("corr-%02d-%03d", p, seq),
				CreatedAt:     baseTime.Add(time.Duration(seq*numProducts+p) * time.Millisecond),
			})
		}
	}

	relay, err := outbox.NewRelay(store, broker, outbox.Config{
		Service:        "inventory",
		Topic:          "inventory.events",
		PollInterval:   10 * time.Millisecond,
		BatchSize:      50,
		NumWorkers:     6,
		BaseBackoff:    5 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
		PublishTimeout: time.Second,
		Registerer:     reg,
		Logger:         logger.New("inventory", slog.LevelError, io.Discard),
	})
	if err != nil {
		t.Fatalf("NewRelay() error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- relay.Run(ctx)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if store.PublishedCount() == numProducts*eventsPerProduct {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Relay.Run() returned unexpected error: %v", err)
	}

	if got := store.PublishedCount(); got != numProducts*eventsPerProduct {
		t.Fatalf("expected %d published events, got %d", numProducts*eventsPerProduct, got)
	}

	// Verify strict per-product ordering
	for p := range numProducts {
		prodID := fmt.Sprintf("prod-%02d", p)
		vals := broker.RecordsByKey(prodID)
		if len(vals) != eventsPerProduct {
			t.Fatalf("product %s expected %d events, got %d", prodID, eventsPerProduct, len(vals))
		}
		for seq := range eventsPerProduct {
			want := fmt.Sprintf("%d", seq)
			if vals[seq] != want {
				t.Fatalf("product %s out-of-order at index %d: got %s, want %s", prodID, seq, vals[seq], want)
			}
		}
	}

	// Verify X-Correlation-ID propagated in Kafka headers
	for _, rec := range broker.AllRecords() {
		corrID, ok := correlation.ExtractKafkaHeaders(rec.headers)
		if !ok || !strings.HasPrefix(corrID, "corr-") {
			t.Fatalf("missing or invalid X-Correlation-ID Kafka header on record %+v", rec)
		}
	}

	// Verify outbox Prometheus metrics exposed
	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(mRec, mReq)
	metricsBody := mRec.Body.String()
	if !strings.Contains(metricsBody, "outbox_published_total 200") {
		t.Fatalf("expected outbox_published_total 200 in metrics:\n%s", metricsBody)
	}
	if !strings.Contains(metricsBody, "outbox_lag_seconds") {
		t.Fatalf("expected outbox_lag_seconds in metrics:\n%s", metricsBody)
	}
}

// TestRelay_RetryWithoutDataLossOrReordering proves that when a broker fails on an earlier
// event for a partition_key, subsequent events for that same key are not published ahead of it,
// and all events are delivered in strict order once the broker recovers.
func TestRelay_RetryWithoutDataLossOrReordering(t *testing.T) {
	defer goleak.VerifyNone(t)

	store := &mockOutboxStore{}
	var attempts atomic.Int32
	broker := &mockBroker{
		failPredicate: func(key, value string) bool {
			// Fail the first 2 attempts to publish prod-A seq 0 so seq 1 must wait.
			if key == "prod-A" && value == "0" {
				return attempts.Add(1) <= 2
			}
			return false
		},
	}

	now := time.Now().UTC()
	store.Add(
		outbox.Event{ID: "a0", Topic: "checkout.events", PartitionKey: "prod-A", Payload: []byte("0"), CorrelationID: "c0", CreatedAt: now},
		outbox.Event{ID: "a1", Topic: "checkout.events", PartitionKey: "prod-A", Payload: []byte("1"), CorrelationID: "c1", CreatedAt: now.Add(time.Millisecond)},
		outbox.Event{ID: "b0", Topic: "checkout.events", PartitionKey: "prod-B", Payload: []byte("0"), CorrelationID: "c2", CreatedAt: now.Add(2 * time.Millisecond)},
	)

	relay, err := outbox.NewRelay(store, broker, outbox.Config{
		Service:      "checkout",
		PollInterval: 10 * time.Millisecond,
		BatchSize:    200,
		NumWorkers:   4,
		BaseBackoff:  10 * time.Millisecond,
		MaxBackoff:   40 * time.Millisecond,
		Registerer:   prometheus.NewRegistry(),
		Logger:       logger.New("checkout", slog.LevelError, io.Discard),
	})
	if err != nil {
		t.Fatalf("NewRelay() error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- relay.Run(ctx) }()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if store.PublishedCount() == 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Relay.Run() error: %v", err)
	}

	if store.PublishedCount() != 3 {
		t.Fatalf("expected all 3 events published after retry, got %d", store.PublishedCount())
	}

	gotA := broker.RecordsByKey("prod-A")
	if len(gotA) != 2 || gotA[0] != "0" || gotA[1] != "1" {
		t.Fatalf("prod-A out of order or missing after retry: got %v, want [0 1]", gotA)
	}
	gotB := broker.RecordsByKey("prod-B")
	if len(gotB) != 1 || gotB[0] != "0" {
		t.Fatalf("prod-B mismatch: got %v, want [0]", gotB)
	}
}
