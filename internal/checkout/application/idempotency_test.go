package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"go.uber.org/goleak"
)

// memIdempotencyStore is a thread-safe in-memory IdempotencyStore mirroring Postgres
// INSERT ... ON CONFLICT DO NOTHING, UPDATE COMPLETED, and DELETE IN_PROGRESS semantics.
type memIdempotencyStore struct {
	mu      sync.Mutex
	records map[string]domain.IdempotencyRecord
}

func newMemIdempotencyStore() *memIdempotencyStore {
	return &memIdempotencyStore{
		records: make(map[string]domain.IdempotencyRecord),
	}
}

func (s *memIdempotencyStore) Acquire(_ context.Context, key, requestHash string, ttl time.Duration) (bool, domain.IdempotencyRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.records[key]; ok {
		return false, existing, nil
	}
	now := time.Now().UTC()
	rec := domain.IdempotencyRecord{
		Key:         key,
		RequestHash: requestHash,
		Status:      domain.IdempotencyInProgress,
		CreatedAt:   now,
		ExpiresAt:   now.Add(ttl),
	}
	s.records[key] = rec
	return true, rec, nil
}

func (s *memIdempotencyStore) Complete(_ context.Context, key string, statusCode int, responseBody []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.records[key]
	if !ok {
		return errors.New("idempotency key not found")
	}
	rec.Status = domain.IdempotencyCompleted
	rec.ResponseStatus = statusCode
	rec.ResponseBody = append([]byte(nil), responseBody...)
	s.records[key] = rec
	return nil
}

func (s *memIdempotencyStore) Release(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if rec, ok := s.records[key]; ok && rec.Status == domain.IdempotencyInProgress {
		delete(s.records, key)
	}
	return nil
}

func TestIdempotencyGuard_Rules(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	store := newMemIdempotencyStore()
	guard, err := application.NewIdempotencyGuard(store, 24*time.Hour)
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error: %v", err)
	}

	ctx := context.Background()
	bodyA := []byte(`{"reservation_id":"res-1"}`)
	bodyB := []byte(`{"reservation_id":"res-2"}`)

	// 1. Missing Idempotency-Key -> ErrMissingIdempotencyKey (400)
	_, err = guard.Execute(ctx, "user-1", "  ", bodyA, func(context.Context) (application.IdempotencyResponse, error) {
		t.Fatal("callback must not execute when key is missing")
		return application.IdempotencyResponse{}, nil
	})
	if !errors.Is(err, domain.ErrMissingIdempotencyKey) {
		t.Fatalf("expected ErrMissingIdempotencyKey, got %v", err)
	}

	// 2. First execution runs callback once and stores COMPLETED response
	var calls atomic.Int32
	expectedBody, _ := json.Marshal(domain.CheckoutResult{
		ID:            "ord-1",
		ReservationID: "res-1",
		Status:        domain.StatusPaymentPending,
	})
	resp, err := guard.Execute(ctx, "user-1", "idem-1", bodyA, func(context.Context) (application.IdempotencyResponse, error) {
		calls.Add(1)
		return application.IdempotencyResponse{
			StatusCode: http.StatusOK,
			Body:       expectedBody,
		}, nil
	})
	if err != nil {
		t.Fatalf("first Execute() error: %v", err)
	}
	if resp.StatusCode != http.StatusOK || string(resp.Body) != string(expectedBody) || resp.Replayed {
		t.Fatalf("unexpected first response: %+v", resp)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 callback invocation, got %d", calls.Load())
	}

	// 3. Replay with identical key and canonicalized equivalent body -> returns cached response without re-running
	equivalentBody := []byte(`{  "reservation_id" : "res-1" }`)
	replayResp, err := guard.Execute(ctx, "user-1", "idem-1", equivalentBody, func(context.Context) (application.IdempotencyResponse, error) {
		calls.Add(1)
		return application.IdempotencyResponse{}, errors.New("must not run on replay")
	})
	if err != nil {
		t.Fatalf("replay Execute() error: %v", err)
	}
	if !replayResp.Replayed || replayResp.StatusCode != http.StatusOK || string(replayResp.Body) != string(expectedBody) {
		t.Fatalf("unexpected replay response: %+v", replayResp)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected still 1 callback invocation on replay, got %d", calls.Load())
	}

	// 4. Replay with same key but different body -> ErrIdempotencyPayloadMismatch (422)
	_, err = guard.Execute(ctx, "user-1", "idem-1", bodyB, func(context.Context) (application.IdempotencyResponse, error) {
		t.Fatal("callback must not execute on payload mismatch")
		return application.IdempotencyResponse{}, nil
	})
	if !errors.Is(err, domain.ErrIdempotencyPayloadMismatch) {
		t.Fatalf("expected ErrIdempotencyPayloadMismatch, got %v", err)
	}

	// 5. Same key by different user -> request_hash includes user_id so ErrIdempotencyPayloadMismatch
	_, err = guard.Execute(ctx, "user-2", "idem-1", bodyA, func(context.Context) (application.IdempotencyResponse, error) {
		t.Fatal("callback must not execute for different user")
		return application.IdempotencyResponse{}, nil
	})
	if !errors.Is(err, domain.ErrIdempotencyPayloadMismatch) {
		t.Fatalf("expected ErrIdempotencyPayloadMismatch for different user, got %v", err)
	}
}

func TestIdempotencyGuard_TransientFailureAndPanicReleaseLock(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	store := newMemIdempotencyStore()
	guard, err := application.NewIdempotencyGuard(store, 24*time.Hour)
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error: %v", err)
	}

	ctx := context.Background()
	body := []byte(`{"reservation_id":"res-crash"}`)

	// Transient error releases IN_PROGRESS lock
	transientErr := errors.New("inventory timeout")
	_, err = guard.Execute(ctx, "user-1", "idem-crash", body, func(context.Context) (application.IdempotencyResponse, error) {
		return application.IdempotencyResponse{}, transientErr
	})
	if !errors.Is(err, transientErr) {
		t.Fatalf("expected transientErr, got %v", err)
	}

	// Panic also releases IN_PROGRESS lock before propagating
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic to propagate")
			}
		}()
		_, _ = guard.Execute(ctx, "user-1", "idem-crash", body, func(context.Context) (application.IdempotencyResponse, error) {
			panic("simulated crash")
		})
	}()

	// Safe retry after transient error & panic succeeds
	resp, err := guard.Execute(ctx, "user-1", "idem-crash", body, func(context.Context) (application.IdempotencyResponse, error) {
		return application.IdempotencyResponse{
			StatusCode: http.StatusOK,
			Body:       []byte(`{"id":"ord-recovered","status":"PAYMENT_PENDING"}`),
		}, nil
	})
	if err != nil {
		t.Fatalf("retry after crash failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on retry, got %d", resp.StatusCode)
	}
}

// TestIdempotencyGuard_50ConcurrentGoroutines launches 50 simultaneous goroutines with
// the exact same Idempotency-Key and asserts ONLY ONE order and ONE payment initiation happen.
func TestIdempotencyGuard_50ConcurrentGoroutines(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	store := newMemIdempotencyStore()
	guard, err := application.NewIdempotencyGuard(store, 24*time.Hour)
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error: %v", err)
	}

	const workers = 50
	body := []byte(`{"reservation_id":"res-concurrent-50"}`)
	expectedResp := []byte(`{"id":"ord-50","reservation_id":"res-concurrent-50","status":"PAYMENT_PENDING"}`)

	var orderCreates atomic.Int32
	var paymentInits atomic.Int32
	var inProgressConflicts atomic.Int32
	var successes atomic.Int32

	startCh := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh

			resp, err := guard.Execute(context.Background(), "user-50", "idem-key-50", body, func(context.Context) (application.IdempotencyResponse, error) {
				orderCreates.Add(1)
				// Hold lock briefly so concurrent goroutines collide on IN_PROGRESS.
				time.Sleep(30 * time.Millisecond)
				paymentInits.Add(1)
				return application.IdempotencyResponse{
					StatusCode: http.StatusOK,
					Body:       expectedResp,
				}, nil
			})
			if err != nil {
				if errors.Is(err, domain.ErrIdempotencyInProgress) {
					inProgressConflicts.Add(1)
					return
				}
				errs <- err
				return
			}
			if resp.StatusCode != http.StatusOK || string(resp.Body) != string(expectedResp) {
				errs <- errors.New("unexpected response payload")
				return
			}
			successes.Add(1)
		}()
	}

	close(startCh)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("unexpected goroutine error: %v", err)
	}

	if orderCreates.Load() != 1 {
		t.Fatalf("expected exactly 1 order creation, got %d", orderCreates.Load())
	}
	if paymentInits.Load() != 1 {
		t.Fatalf("expected exactly 1 payment initiation, got %d", paymentInits.Load())
	}
	if successes.Load()+inProgressConflicts.Load() != workers {
		t.Fatalf("expected total outcomes %d, got successes=%d conflicts=%d",
			workers, successes.Load(), inProgressConflicts.Load())
	}
	if inProgressConflicts.Load() == 0 {
		t.Fatalf("expected at least one IN_PROGRESS 409 conflict among 50 simultaneous callers")
	}
}
