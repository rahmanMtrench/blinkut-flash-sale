package clients_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/adapters/clients"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/checkout/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/auth"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
)

func TestInventoryClient_GetReservation(t *testing.T) {
	t.Parallel()

	intAuth := auth.NewInternalAuth([]byte("test-secret"), 5*time.Minute)
	expires := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Second)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := intAuth.Verify(r.Header.Get(auth.HeaderXInternalAuth), time.Now()); err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Header.Get(correlation.HeaderXCorrelationID) == "" {
			http.Error(w, "missing correlation id", http.StatusBadRequest)
			return
		}
		switch r.URL.Path {
		case "/internal/reservations/res-1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"reservation_id": "res-1",
				"user_id":        "user-1",
				"store_id":       "store-1",
				"product_id":     "prod-1",
				"qty":            2,
				"status":         "HELD",
				"expires_at":     expires,
			})
		case "/internal/reservations/res-missing":
			http.Error(w, "not found", http.StatusNotFound)
		case "/internal/reservations/res-1/confirm":
			w.WriteHeader(http.StatusOK)
		case "/internal/reservations/res-expired/confirm":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":"inventory: reservation expired"}`))
		case "/internal/reservations/res-1/release":
			w.WriteHeader(http.StatusOK)
		case "/internal/reservations/res-confirmed/release":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":"inventory: reservation already confirmed"}`))
		default:
			http.Error(w, "boom", http.StatusInternalServerError)
		}
	}))
	t.Cleanup(srv.Close)

	client := clients.NewInventoryClient(srv.URL, intAuth, 2*time.Second)
	ctx := correlation.WithContext(context.Background(), "corr-inv-client-1")

	snap, err := client.GetReservation(ctx, "res-1")
	if err != nil {
		t.Fatalf("GetReservation(res-1) error: %v", err)
	}
	if snap.UserID != "user-1" || snap.StoreID != "store-1" || snap.ProductID != "prod-1" || snap.Qty != 2 || snap.Status != "HELD" {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}

	_, err = client.GetReservation(ctx, "res-missing")
	if !errors.Is(err, domain.ErrReservationNotFound) {
		t.Fatalf("expected ErrReservationNotFound, got %v", err)
	}

	_, err = client.GetReservation(ctx, "res-500")
	if !errors.Is(err, domain.ErrInventoryUnavailable) {
		t.Fatalf("expected ErrInventoryUnavailable, got %v", err)
	}

	if err := client.ConfirmReservation(ctx, "res-1", "ord-1"); err != nil {
		t.Fatalf("ConfirmReservation(res-1) error: %v", err)
	}
	if err := client.ConfirmReservation(ctx, "res-expired", "ord-2"); !errors.Is(err, domain.ErrReservationExpired) {
		t.Fatalf("expected ErrReservationExpired, got %v", err)
	}
	if err := client.ReleaseReservation(ctx, "res-1", "failed"); err != nil {
		t.Fatalf("ReleaseReservation(res-1) error: %v", err)
	}
	if err := client.ReleaseReservation(ctx, "res-confirmed", "timeout"); !errors.Is(err, domain.ErrAlreadyConfirmed) {
		t.Fatalf("expected ErrAlreadyConfirmed, got %v", err)
	}
}
