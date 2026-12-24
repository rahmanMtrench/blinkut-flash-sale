package application_test

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/catalog/application"
	"go.uber.org/goleak"
)

func TestVelocityTracker_BurnRateStockoutAndUrgency(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	now := time.Date(2026, 12, 24, 10, 30, 0, 0, time.UTC)
	tracker := application.NewVelocityTracker(application.VelocityConfig{
		Window:               5 * time.Minute,
		HorizonMinutes:       30.0,
		RestockTargetMinutes: 60.0,
		ChannelSize:          256,
		Now:                  func() time.Time { return now },
	})
	tracker.Start(context.Background())

	// 1. store-1 / prod-critical: 50 units sold in 5 min = 10.0 units/min, stock=40 -> ETA=4.0m (CRITICAL), rec=600.
	for i := 0; i < 10; i++ {
		tracker.Record(application.VelocityEvent{
			StoreID:        "store-1",
			ProductID:      "prod-critical",
			Quantity:       5,
			AvailableStock: 40,
			OccurredAt:     now.Add(-time.Duration(i*20) * time.Second),
		})
	}

	// 2. store-1 / prod-high: 25 units sold in 5 min = 5.0 units/min, stock=75 -> ETA=15.0m (HIGH), rec=300.
	tracker.Record(application.VelocityEvent{
		StoreID:        "store-1",
		ProductID:      "prod-high",
		Quantity:       25,
		AvailableStock: 75,
		OccurredAt:     now.Add(-2 * time.Minute),
	})

	// 3. store-1 / prod-watch: 10 units sold in 5 min = 2.0 units/min, stock=50 -> ETA=25.0m (WATCH), rec=120.
	tracker.Record(application.VelocityEvent{
		StoreID:        "store-1",
		ProductID:      "prod-watch",
		Quantity:       10,
		AvailableStock: 50,
		OccurredAt:     now.Add(-1 * time.Minute),
	})

	// 4. store-1 / prod-safe: 5 units sold in 5 min = 1.0 units/min, stock=100 -> ETA=100m (> 30m, excluded).
	tracker.Record(application.VelocityEvent{
		StoreID:        "store-1",
		ProductID:      "prod-safe",
		Quantity:       5,
		AvailableStock: 100,
		OccurredAt:     now.Add(-30 * time.Second),
	})

	// 5. store-1 / prod-expired-window: sold 6 minutes ago -> pruned outside 5-min window, excluded.
	tracker.Record(application.VelocityEvent{
		StoreID:        "store-1",
		ProductID:      "prod-expired-window",
		Quantity:       100,
		AvailableStock: 10,
		OccurredAt:     now.Add(-6 * time.Minute),
	})

	if err := tracker.Drain(context.Background()); err != nil {
		t.Fatalf("Drain error: %v", err)
	}

	suggestions := tracker.Suggestions(now)
	if len(suggestions) != 3 {
		t.Fatalf("len(suggestions) = %d, want 3; got=%+v", len(suggestions), suggestions)
	}

	// Sorted ascending by minutes_until_stockout: prod-critical (4m), prod-high (15m), prod-watch (25m).
	if suggestions[0].ProductID != "prod-critical" || suggestions[0].Urgency != "CRITICAL" ||
		math.Abs(suggestions[0].UnitsPerMinute-10.0) > 0.01 ||
		math.Abs(suggestions[0].MinutesUntilStockout-4.0) > 0.01 ||
		suggestions[0].RecommendedRestockQty != 600 {
		t.Fatalf("suggestions[0] mismatch: %+v", suggestions[0])
	}
	if suggestions[1].ProductID != "prod-high" || suggestions[1].Urgency != "HIGH" ||
		math.Abs(suggestions[1].UnitsPerMinute-5.0) > 0.01 ||
		math.Abs(suggestions[1].MinutesUntilStockout-15.0) > 0.01 ||
		suggestions[1].RecommendedRestockQty != 300 {
		t.Fatalf("suggestions[1] mismatch: %+v", suggestions[1])
	}
	if suggestions[2].ProductID != "prod-watch" || suggestions[2].Urgency != "WATCH" ||
		math.Abs(suggestions[2].UnitsPerMinute-2.0) > 0.01 ||
		math.Abs(suggestions[2].MinutesUntilStockout-25.0) > 0.01 ||
		suggestions[2].RecommendedRestockQty != 120 {
		t.Fatalf("suggestions[2] mismatch: %+v", suggestions[2])
	}
}

func TestVelocityTracker_ConcurrentNonBlockingAndDrain(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	now := time.Date(2026, 12, 24, 10, 30, 0, 0, time.UTC)
	tracker := application.NewVelocityTracker(application.VelocityConfig{
		Now: func() time.Time { return now },
	})
	ctx, cancel := context.WithCancel(context.Background())
	tracker.Start(ctx)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				tracker.Record(application.VelocityEvent{
					StoreID:        fmt.Sprintf("store-%d", id%3),
					ProductID:      "prod-1",
					Quantity:       1,
					AvailableStock: 10,
					OccurredAt:     now.Add(-time.Second),
				})
				_ = tracker.Suggestions(now)
			}
		}(g)
	}
	wg.Wait()
	cancel()
	if err := tracker.Drain(context.Background()); err != nil {
		t.Fatalf("Drain error: %v", err)
	}
	// Recording after Drain must be a safe no-op.
	tracker.Record(application.VelocityEvent{StoreID: "s", ProductID: "p", Quantity: 1, OccurredAt: now})
}
