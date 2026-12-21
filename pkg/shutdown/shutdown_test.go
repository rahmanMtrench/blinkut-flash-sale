package shutdown_test

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/shutdown"
	"go.uber.org/goleak"
)

// TestCoordinator_LIFODrain verifies shutdown hooks run in reverse registration order
// and complete cleanly when parent context is canceled.
func TestCoordinator_LIFODrain(t *testing.T) {
	defer goleak.VerifyNone(t)

	parent, cancel := context.WithCancel(context.Background())
	coord := shutdown.New(parent, 2*time.Second)
	defer coord.Stop()

	var mu sync.Mutex
	var order []string
	coord.Register("db", func(ctx context.Context) error {
		mu.Lock()
		order = append(order, "db")
		mu.Unlock()
		return nil
	})
	coord.Register("http", func(ctx context.Context) error {
		mu.Lock()
		order = append(order, "http")
		mu.Unlock()
		return nil
	})

	cancel()
	if err := coord.Wait(); err != nil {
		t.Fatalf("Wait() unexpected error: %v", err)
	}

	want := []string{"http", "db"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("expected LIFO order %v, got %v", want, order)
	}
}

// TestCoordinator_ErrorsAndTimeout verifies hook error aggregation and bounded drain timeout.
func TestCoordinator_ErrorsAndTimeout(t *testing.T) {
	defer goleak.VerifyNone(t)

	parent, cancel := context.WithCancel(context.Background())
	coord := shutdown.New(parent, 50*time.Millisecond)
	defer coord.Stop()

	errBoom := errors.New("flush failed")
	coord.Register("failing", func(ctx context.Context) error {
		return errBoom
	})
	coord.Register("hanging", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	cancel()
	err := coord.Wait()
	if !errors.Is(err, errBoom) {
		t.Fatalf("expected joined errBoom, got %v", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded from hanging hook, got %v", err)
	}
}
