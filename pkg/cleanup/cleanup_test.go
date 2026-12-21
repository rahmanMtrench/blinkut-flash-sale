package cleanup_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/cleanup"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/logger"
	"go.uber.org/goleak"
)

// TestCleaner_RunOnceAndCutoff verifies default 7-day retention cutoff math and error aggregation.
func TestCleaner_RunOnceAndCutoff(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	var gotCutoff time.Time
	errDB := errors.New("prune timeout")

	cleaner := cleanup.New(
		cleanup.Config{
			Interval: time.Minute,
			Clock:    func() time.Time { return now },
			Logger:   logger.New("inventory", slog.LevelError, io.Discard),
		},
		cleanup.PruneTask{
			Name: "outbox_events",
			Fn: func(ctx context.Context, cutoff time.Time) (int64, error) {
				gotCutoff = cutoff
				return 42, nil
			},
		},
		cleanup.PruneTask{
			Name:      "idempotency_keys",
			Retention: 48 * time.Hour,
			Fn: func(ctx context.Context, cutoff time.Time) (int64, error) {
				want := now.Add(-48 * time.Hour)
				if !cutoff.Equal(want) {
					t.Fatalf("expected 48h cutoff %v, got %v", want, cutoff)
				}
				return 0, errDB
			},
		},
	)

	err := cleaner.RunOnce(context.Background())
	if !errors.Is(err, errDB) {
		t.Fatalf("expected joined errDB, got %v", err)
	}
	wantDefault := now.Add(-7 * 24 * time.Hour)
	if !gotCutoff.Equal(wantDefault) {
		t.Fatalf("expected default 7-day cutoff %v, got %v", wantDefault, gotCutoff)
	}
}

// TestCleaner_TickerAndGracefulShutdown verifies periodic pruning and zero goroutine leaks.
func TestCleaner_TickerAndGracefulShutdown(t *testing.T) {
	defer goleak.VerifyNone(t)

	var runs atomic.Int32
	cleaner := cleanup.New(
		cleanup.Config{
			Interval: 15 * time.Millisecond,
			Logger:   logger.New("checkout", slog.LevelError, io.Discard),
		},
		cleanup.PruneTask{
			Name: "outbox_events",
			Fn: func(ctx context.Context, cutoff time.Time) (int64, error) {
				runs.Add(1)
				return 1, nil
			},
		},
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- cleaner.Run(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if runs.Load() >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Cleaner.Run() unexpected error: %v", err)
	}
	if runs.Load() < 2 {
		t.Fatalf("expected at least 2 periodic prune runs, got %d", runs.Load())
	}
}
