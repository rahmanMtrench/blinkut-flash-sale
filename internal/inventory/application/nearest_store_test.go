package application_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/ports"
	"go.uber.org/goleak"
)

type smartMemRepo struct {
	mu     sync.Mutex
	stores map[string]domain.Store
	stock  map[string]int
	resv   map[string]domain.Reservation
}

func newSmartMemRepo() *smartMemRepo {
	return &smartMemRepo{
		stores: make(map[string]domain.Store),
		stock:  make(map[string]int),
		resv:   make(map[string]domain.Reservation),
	}
}

func (m *smartMemRepo) putStore(id string, lat, lng float64, productID string, qty int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stores[id] = domain.Store{StoreID: id, Lat: lat, Lng: lng}
	m.stock[id+":"+productID] = qty
}

func (m *smartMemRepo) Seed(_ context.Context, _ ports.SeedParams) (ports.SeedResult, error) {
	return ports.SeedResult{}, nil
}

func (m *smartMemRepo) Reserve(_ context.Context, p ports.ReserveParams) (domain.Reservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := p.StoreID + ":" + p.ProductID
	avail := m.stock[key]
	if avail < p.Qty {
		return domain.Reservation{}, domain.ErrOutOfStock
	}
	avail -= p.Qty
	m.stock[key] = avail
	res := domain.Reservation{
		ID:        p.ReservationID,
		StoreID:   p.StoreID,
		ProductID: p.ProductID,
		UserID:    p.UserID,
		Qty:       p.Qty,
		Status:    domain.StatusHeld,
		ExpiresAt: p.ExpiresAt,
	}
	m.resv[res.ID] = res
	return res, nil
}

func (m *smartMemRepo) Confirm(_ context.Context, _ ports.ConfirmParams) (domain.Reservation, error) {
	return domain.Reservation{}, nil
}
func (m *smartMemRepo) Release(_ context.Context, _ ports.ReleaseParams) (domain.Reservation, error) {
	return domain.Reservation{}, nil
}
func (m *smartMemRepo) GetReservation(_ context.Context, id string) (domain.Reservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.resv[id]
	if !ok {
		return domain.Reservation{}, domain.ErrReservationNotFound
	}
	return r, nil
}

func (m *smartMemRepo) GetStoreCoordinates(_ context.Context, storeID string) (float64, float64, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.stores[storeID]
	if !ok {
		return 0, 0, false, nil
	}
	return s.Lat, s.Lng, true, nil
}

func (m *smartMemRepo) ListCandidateStoresWithStock(_ context.Context, productID string, minQty int) ([]domain.StoreCandidate, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []domain.StoreCandidate
	for id, st := range m.stores {
		avail := m.stock[id+":"+productID]
		if avail >= minQty {
			out = append(out, domain.StoreCandidate{
				StoreID:        id,
				Lat:            st.Lat,
				Lng:            st.Lng,
				AvailableStock: avail,
			})
		}
	}
	return out, nil
}

type smartIDGen struct{ n atomic.Int64 }

func (g *smartIDGen) NewID() string { return fmt.Sprintf("res-%d", g.n.Add(1)) }

type smartClock struct{}

func (smartClock) Now() time.Time { return time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC) }

func TestReserveSmart_HaversineFallbackAndPrimaryHit(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	repo := newSmartMemRepo()
	// Primary store-1 (Delhi Connaught Place) has 0 stock.
	repo.putStore("store-1", 28.6315, 77.2167, "prod-1", 0)
	// Far store-3 (~15 km away) has 10 stock.
	repo.putStore("store-3", 28.5000, 77.2000, "prod-1", 10)
	// Near store-2 (~2.2 km away) has 5 stock.
	repo.putStore("store-2", 28.6500, 77.2200, "prod-1", 5)

	svc, err := application.NewService(repo, &smartIDGen{}, smartClock{})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Out of stock at store-1 -> falls back to nearest store-2.
	res, err := svc.ReserveSmart(context.Background(), application.SmartReserveParams{
		StoreID:   "store-1",
		ProductID: "prod-1",
		UserID:    "u-1",
		Qty:       1,
		TTL:       5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("ReserveSmart fallback error: %v", err)
	}
	if !res.FallbackUsed || res.FulfilledStoreID != "store-2" {
		t.Fatalf("got FulfilledStoreID=%q FallbackUsed=%v, want store-2 / true", res.FulfilledStoreID, res.FallbackUsed)
	}
	if res.DistanceKm <= 1.0 || res.DistanceKm >= 4.0 {
		t.Fatalf("unexpected Haversine DistanceKm=%v", res.DistanceKm)
	}

	// 2. Direct hit when store-2 requested -> FallbackUsed == false.
	res2, err := svc.ReserveSmart(context.Background(), application.SmartReserveParams{
		StoreID:   "store-2",
		ProductID: "prod-1",
		UserID:    "u-2",
		Qty:       1,
		TTL:       5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("ReserveSmart primary hit error: %v", err)
	}
	if res2.FallbackUsed || res2.FulfilledStoreID != "store-2" || math.Abs(res2.DistanceKm) > 0.001 {
		t.Fatalf("unexpected primary hit result: %+v", res2)
	}
}

func TestReserveSmart_ConcurrentZeroOversell(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })

	repo := newSmartMemRepo()
	repo.putStore("store-1", 28.6315, 77.2167, "prod-1", 0)
	repo.putStore("store-2", 28.6500, 77.2200, "prod-1", 4)
	repo.putStore("store-3", 28.6700, 77.2300, "prod-1", 6)

	svc, err := application.NewService(repo, &smartIDGen{}, smartClock{})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 50
	var wg sync.WaitGroup
	var okCount, oosCount, otherErr atomic.Int32

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, rErr := svc.ReserveSmart(context.Background(), application.SmartReserveParams{
				StoreID:   "store-1",
				ProductID: "prod-1",
				UserID:    fmt.Sprintf("u-%d", idx),
				Qty:       1,
				TTL:       5 * time.Minute,
				Lat:       28.6315,
				Lng:       77.2167,
				HasCoords: true,
			})
			switch {
			case rErr == nil:
				okCount.Add(1)
			case errors.Is(rErr, domain.ErrOutOfStock):
				oosCount.Add(1)
			default:
				otherErr.Add(1)
			}
		}(i)
	}
	wg.Wait()

	if otherErr.Load() != 0 {
		t.Fatalf("unexpected non-OOS errors: %d", otherErr.Load())
	}
	if okCount.Load() != 10 || oosCount.Load() != 40 {
		t.Fatalf("ok=%d oos=%d, want ok=10 oos=40 (zero oversell)", okCount.Load(), oosCount.Load())
	}
}
