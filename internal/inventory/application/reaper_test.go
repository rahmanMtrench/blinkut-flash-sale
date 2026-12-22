package application_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"go.uber.org/goleak"
)

type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }

// TestTTLReaper_ExpiresTTLAndRestoresStock verifies that a reservation with TTL=150ms
// is automatically expired by the worker pool within 1s, restores available_stock, emits
// InventoryExpired to outbox_events, increments inventory_reservations_expired_total,
// and shuts down with zero leaked goroutines.
func TestTTLReaper_ExpiresTTLAndRestoresStock(t *testing.T) {
	defer goleak.VerifyNone(t)

	repo := newMemRepo()
	ids := &seqIDGen{}
	svc, err := application.NewService(repo, ids, realClock{})
	if err != nil {
		t.Fatalf("NewService() error: %v", err)
	}

	ctx := context.Background()
	if err := svc.Seed(ctx, "store-1", "prod-1", 10); err != nil {
		t.Fatalf("Seed() error: %v", err)
	}

	res, err := svc.Reserve(ctx, "store-1", "prod-1", "user-1", 4, 150*time.Millisecond)
	if err != nil {
		t.Fatalf("Reserve() error: %v", err)
	}

	reg := prometheus.NewRegistry()
	reaper, err := application.NewTTLReaper(repo, ids, realClock{}, application.ReaperConfig{
		PollInterval: 25 * time.Millisecond,
		BatchSize:    100,
		ChannelSize:  256,
		NumWorkers:   4,
		JobTimeout:   time.Second,
		Registerer:   reg,
		Logger:       logger.New("inventory", slog.LevelError, io.Discard),
	})
	if err != nil {
		t.Fatalf("NewTTLReaper() error: %v", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- reaper.Run(runCtx)
	}()

	deadline := time.Now().Add(1 * time.Second)
	var expired bool
	for time.Now().Before(deadline) {
		got, err := svc.GetReservation(ctx, res.ID)
		if err == nil && got.Status == domain.StatusExpired {
			expired = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("TTLReaper.Run() error: %v", err)
	}

	if !expired {
		t.Fatal("reservation did not expire within 1s")
	}

	repo.mu.Lock()
	item := repo.items[pairKey("store-1", "prod-1")]
	avail := item.AvailableStock
	reserved := item.ReservedStock
	var expiredEvents int
	for _, msg := range repo.outbox {
		if msg.EventType == events.EventTypeInventoryExpired {
			expiredEvents++
		}
	}
	repo.mu.Unlock()

	if avail != 10 || reserved != 0 {
		t.Fatalf("got stock (avail=%d, reserved=%d), want (10, 0)", avail, reserved)
	}
	if expiredEvents != 1 {
		t.Fatalf("got %d InventoryExpired events, want 1", expiredEvents)
	}

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "inventory_reservations_expired_total 1") {
		t.Fatalf("expected inventory_reservations_expired_total 1 in metrics:\n%s", rec.Body.String())
	}
}
