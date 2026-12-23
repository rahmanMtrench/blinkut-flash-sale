package application_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	"go.uber.org/goleak"
)

func TestWaitingRoom_FIFOAckQueueShedAndTimeout(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	reg := prometheus.NewRegistry()
	wr, err := application.NewWaitingRoomManager(application.WaitingRoomConfig{
		MaxActivePerProduct: 2,
		MaxQueueDepth:       2,
		WaitTimeout:         250 * time.Millisecond,
		Registerer:          reg,
	})
	if err != nil {
		t.Fatalf("NewWaitingRoomManager: %v", err)
	}
	t.Cleanup(func() {
		_ = wr.Close(context.Background())
	})

	ctx := context.Background()

	// Fill both active slots (2).
	rel1, err := wr.Acquire(ctx, "prod-1")
	if err != nil {
		t.Fatalf("slot 1: %v", err)
	}
	rel2, err := wr.Acquire(ctx, "prod-1")
	if err != nil {
		t.Fatalf("slot 2: %v", err)
	}

	// Enqueue 3 waiting requests (1 popped by dispatcher + 2 filling waitQueue depth=2).
	var queuedAdmitted atomic.Int32
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rel, err := wr.Acquire(ctx, "prod-1")
			if err != nil {
				return
			}
			queuedAdmitted.Add(1)
			rel()
		}()
	}

	// Give goroutines a moment to enter waitQueue.
	time.Sleep(20 * time.Millisecond)

	// Next concurrent caller exceeds queue depth 2 -> immediate ErrWaitingRoomShed.
	shedStart := time.Now()
	if _, err := wr.Acquire(ctx, "prod-1"); !errors.Is(err, domain.ErrWaitingRoomShed) {
		t.Fatalf("expected ErrWaitingRoomShed on full queue, got %v", err)
	}
	if time.Since(shedStart) > 50*time.Millisecond {
		t.Fatalf("expected immediate shed on full queue, took %v", time.Since(shedStart))
	}

	// Release active slots so all 3 queued callers are admitted.
	rel1()
	rel2()
	wg.Wait()

	if got := queuedAdmitted.Load(); got != 3 {
		t.Fatalf("expected 3 queued callers admitted after slots freed, got %d", got)
	}

	// Verify timeout shedding: hold 2 slots, 3rd times out after 80ms.
	rA, _ := wr.Acquire(ctx, "prod-2")
	rB, _ := wr.Acquire(ctx, "prod-2")
	defer rA()
	defer rB()

	if _, err := wr.Acquire(ctx, "prod-2"); !errors.Is(err, domain.ErrWaitingRoomShed) {
		t.Fatalf("expected ErrWaitingRoomShed on wait timeout, got %v", err)
	}

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	var shedCount float64
	for _, mf := range mfs {
		if mf.GetName() == "waiting_room_load_shed_total" && mf.GetType() == dto.MetricType_COUNTER {
			shedCount = mf.GetMetric()[0].GetCounter().GetValue()
		}
	}
	if shedCount != 2 {
		t.Fatalf("waiting_room_load_shed_total = %v, want 2", shedCount)
	}
}
