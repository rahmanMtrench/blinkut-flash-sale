package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
	"go.uber.org/goleak"
)

// seqIDGen produces deterministic, unique IDs for unit and concurrency tests.
type seqIDGen struct {
	seq atomic.Uint64
}

func (g *seqIDGen) NewID() string {
	n := g.seq.Add(1)
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", n)
}

// fixedClock returns a deterministic UTC timestamp.
type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time { return c.now }

// memRepo is a mutex-serialized in-memory InventoryRepository implementing exact
// transactional semantics for fast application-layer unit and concurrency tests.
type memRepo struct {
	mu           sync.Mutex
	items        map[string]*domain.InventoryItem
	reservations map[string]*domain.Reservation
	outbox       []ports.OutboxMessage
}

func newMemRepo() *memRepo {
	return &memRepo{
		items:        make(map[string]*domain.InventoryItem),
		reservations: make(map[string]*domain.Reservation),
	}
}

func pairKey(storeID, productID string) string {
	return storeID + ":" + productID
}

func (r *memRepo) Seed(_ context.Context, p ports.SeedParams) (ports.SeedResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	k := pairKey(p.StoreID, p.ProductID)
	item, ok := r.items[k]
	if !ok {
		item = &domain.InventoryItem{
			StoreID:     p.StoreID,
			ProductID:   p.ProductID,
			Name:        "Flash Product",
			PriceCents:  99900,
			IsFlashSale: true,
			Version:     1,
		}
		r.items[k] = item
	} else {
		item.Version++
	}
	item.TotalStock = p.Stock
	item.AvailableStock = p.Stock
	item.ReservedStock = 0

	for _, res := range r.reservations {
		if res.StoreID == p.StoreID && res.ProductID == p.ProductID && res.Status == domain.StatusHeld {
			res.Status = domain.StatusExpired
		}
	}
	outboxMsg := p.Outbox
	if p.BuildOutbox != nil {
		var err error
		outboxMsg, err = p.BuildOutbox(ports.StockSnapshot{
			Name:           item.Name,
			PriceCents:     item.PriceCents,
			IsFlashSale:    item.IsFlashSale,
			AvailableStock: item.AvailableStock,
			Version:        item.Version,
		})
		if err != nil {
			return ports.SeedResult{}, err
		}
	}
	r.outbox = append(r.outbox, outboxMsg)

	return ports.SeedResult{
		StoreID:        item.StoreID,
		ProductID:      item.ProductID,
		TotalStock:     item.TotalStock,
		AvailableStock: item.AvailableStock,
		Version:        item.Version,
	}, nil
}

func (r *memRepo) Reserve(_ context.Context, p ports.ReserveParams) (domain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	item, ok := r.items[pairKey(p.StoreID, p.ProductID)]
	if !ok || item.AvailableStock < p.Qty {
		return domain.Reservation{}, domain.ErrOutOfStock
	}
	item.AvailableStock -= p.Qty
	item.ReservedStock += p.Qty
	item.Version++
	item.UpdatedAt = p.Now

	res := domain.Reservation{
		ID:        p.ReservationID,
		StoreID:   p.StoreID,
		ProductID: p.ProductID,
		UserID:    p.UserID,
		Qty:       p.Qty,
		Status:    domain.StatusHeld,
		ExpiresAt: p.ExpiresAt,
		CreatedAt: p.Now,
		UpdatedAt: p.Now,
	}
	r.reservations[res.ID] = &res
	outboxMsg := p.Outbox
	if p.BuildOutbox != nil {
		var err error
		outboxMsg, err = p.BuildOutbox(ports.StockSnapshot{
			AvailableStock: item.AvailableStock,
			Version:        item.Version,
		})
		if err != nil {
			return domain.Reservation{}, err
		}
	}
	r.outbox = append(r.outbox, outboxMsg)
	return res, nil
}

func (r *memRepo) Confirm(_ context.Context, p ports.ConfirmParams) (domain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	res, ok := r.reservations[p.ReservationID]
	if !ok {
		return domain.Reservation{}, domain.ErrReservationNotFound
	}
	noop, err := res.CanConfirm(p.Now)
	if err != nil {
		return domain.Reservation{}, err
	}
	if noop {
		return *res, nil
	}

	res.Status = domain.StatusConfirmed
	res.UpdatedAt = p.Now
	item := r.items[pairKey(res.StoreID, res.ProductID)]
	item.ReservedStock -= res.Qty
	item.Version++
	item.UpdatedAt = p.Now

	var msg ports.OutboxMessage
	if p.BuildOutboxWithStock != nil {
		msg, err = p.BuildOutboxWithStock(*res, ports.StockSnapshot{
			AvailableStock: item.AvailableStock,
			Version:        item.Version,
		})
	} else {
		msg, err = p.BuildOutbox(*res)
	}
	if err != nil {
		return domain.Reservation{}, err
	}
	r.outbox = append(r.outbox, msg)
	return *res, nil
}

func (r *memRepo) Release(_ context.Context, p ports.ReleaseParams) (domain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	res, ok := r.reservations[p.ReservationID]
	if !ok {
		return domain.Reservation{}, domain.ErrReservationNotFound
	}
	noop, err := res.CanRelease()
	if err != nil {
		return domain.Reservation{}, err
	}
	if noop {
		return *res, nil
	}

	res.Status = domain.StatusReleased
	res.UpdatedAt = p.Now
	item := r.items[pairKey(res.StoreID, res.ProductID)]
	item.AvailableStock += res.Qty
	item.ReservedStock -= res.Qty
	item.Version++
	item.UpdatedAt = p.Now

	var msg ports.OutboxMessage
	if p.BuildOutboxWithStock != nil {
		msg, err = p.BuildOutboxWithStock(*res, ports.StockSnapshot{
			AvailableStock: item.AvailableStock,
			Version:        item.Version,
		})
	} else {
		msg, err = p.BuildOutbox(*res)
	}
	if err != nil {
		return domain.Reservation{}, err
	}
	r.outbox = append(r.outbox, msg)
	return *res, nil
}

func (r *memRepo) GetReservation(_ context.Context, reservationID string) (domain.Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	res, ok := r.reservations[reservationID]
	if !ok {
		return domain.Reservation{}, domain.ErrReservationNotFound
	}
	return *res, nil
}

func (r *memRepo) ListExpiredReservationIDs(_ context.Context, now time.Time, limit int) ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var ids []string
	for _, res := range r.reservations {
		if res.Status == domain.StatusHeld && !res.ExpiresAt.After(now) {
			ids = append(ids, res.ID)
			if len(ids) >= limit {
				break
			}
		}
	}
	return ids, nil
}

func (r *memRepo) ExpireReservation(_ context.Context, p ports.ExpireParams) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	res, ok := r.reservations[p.ReservationID]
	if !ok {
		return false, nil
	}
	noop, err := res.CanExpire(p.Now)
	if err != nil || noop {
		return false, err
	}

	res.Status = domain.StatusExpired
	res.UpdatedAt = p.Now
	item := r.items[pairKey(res.StoreID, res.ProductID)]
	item.AvailableStock += res.Qty
	item.ReservedStock -= res.Qty
	item.Version++
	item.UpdatedAt = p.Now

	var msg ports.OutboxMessage
	if p.BuildOutboxWithStock != nil {
		msg, err = p.BuildOutboxWithStock(*res, ports.StockSnapshot{
			AvailableStock: item.AvailableStock,
			Version:        item.Version,
		})
	} else {
		msg, err = p.BuildOutbox(*res)
	}
	if err != nil {
		return false, err
	}
	r.outbox = append(r.outbox, msg)
	return true, nil
}

// TestService_LifecycleAndOutboxEnvelope verifies Seed, Reserve, Confirm, Release,
// idempotency, and outbox envelope/header construction.
func TestService_LifecycleAndOutboxEnvelope(t *testing.T) {
	defer goleak.VerifyNone(t)

	repo := newMemRepo()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	svc, err := application.NewService(repo, &seqIDGen{}, fixedClock{now: now})
	if err != nil {
		t.Fatalf("NewService() error: %v", err)
	}

	ctx := correlation.WithContext(context.Background(), "corr-inv-1")

	if err := svc.Seed(ctx, "store-1", "prod-1", 10); err != nil {
		t.Fatalf("Seed() error: %v", err)
	}

	res, err := svc.Reserve(ctx, "store-1", "prod-1", "user-1", 3, 5*time.Minute)
	if err != nil {
		t.Fatalf("Reserve() error: %v", err)
	}
	if res.Status != domain.StatusHeld || res.Qty != 3 {
		t.Fatalf("unexpected reservation: %+v", res)
	}

	// Confirm is idempotent
	confirmed, err := svc.Confirm(ctx, res.ID)
	if err != nil {
		t.Fatalf("Confirm() error: %v", err)
	}
	if confirmed.Status != domain.StatusConfirmed {
		t.Fatalf("got status %s, want CONFIRMED", confirmed.Status)
	}
	confirmedAgain, err := svc.Confirm(ctx, res.ID)
	if err != nil {
		t.Fatalf("second Confirm() error: %v", err)
	}
	if confirmedAgain.Status != domain.StatusConfirmed {
		t.Fatalf("got status %s, want CONFIRMED", confirmedAgain.Status)
	}

	// Release after Confirm returns ErrAlreadyConfirmed
	if _, err := svc.Release(ctx, res.ID, "late_cancel"); !errors.Is(err, domain.ErrAlreadyConfirmed) {
		t.Fatalf("Release after Confirm got err=%v, want ErrAlreadyConfirmed", err)
	}

	// Verify 3 outbox events (Seed, Reserve, single Confirm) with topic & correlation header
	if len(repo.outbox) != 3 {
		t.Fatalf("expected 3 outbox events, got %d", len(repo.outbox))
	}
	for _, msg := range repo.outbox {
		if msg.Topic != events.TopicInventoryEvents {
			t.Fatalf("got topic %q, want %q", msg.Topic, events.TopicInventoryEvents)
		}
		if msg.PartitionKey != "prod-1" {
			t.Fatalf("got partition_key %q, want prod-1", msg.PartitionKey)
		}
		var hdrs map[string]string
		if err := json.Unmarshal(msg.Headers, &hdrs); err != nil {
			t.Fatalf("unmarshal headers: %v", err)
		}
		if hdrs[correlation.HeaderXCorrelationID] != "corr-inv-1" {
			t.Fatalf("missing correlation header: %+v", hdrs)
		}
	}
}

// TestService_ConcurrentReserveZeroOversell verifies application-layer concurrency safety.
func TestService_ConcurrentReserveZeroOversell(t *testing.T) {
	defer goleak.VerifyNone(t)

	repo := newMemRepo()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	svc, err := application.NewService(repo, &seqIDGen{}, fixedClock{now: now})
	if err != nil {
		t.Fatalf("NewService() error: %v", err)
	}
	ctx := context.Background()
	if err := svc.Seed(ctx, "store-1", "prod-1", 50); err != nil {
		t.Fatalf("Seed() error: %v", err)
	}

	const workers = 200
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	var succeeded atomic.Int32
	var outOfStock atomic.Int32

	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			_, err := svc.Reserve(ctx, "store-1", "prod-1", fmt.Sprintf("u-%d", idx), 1, time.Minute)
			switch {
			case err == nil:
				succeeded.Add(1)
			case errors.Is(err, domain.ErrOutOfStock):
				outOfStock.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}(i)
	}

	close(startCh)
	wg.Wait()

	if succeeded.Load() != 50 {
		t.Fatalf("got %d successes, want 50", succeeded.Load())
	}
	if outOfStock.Load() != 150 {
		t.Fatalf("got %d ErrOutOfStock, want 150", outOfStock.Load())
	}
}
