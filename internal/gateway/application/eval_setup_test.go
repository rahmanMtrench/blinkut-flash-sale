package application_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/application"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	"go.uber.org/goleak"
)

// mockSeeder simulates Inventory's internal seed endpoint.
type mockSeeder struct {
	err       error
	lastStore string
	lastProd  string
	lastStock int
	calls     atomic.Int32
}

// SeedStock records the seed parameters or returns a configured error.
func (m *mockSeeder) SeedStock(ctx context.Context, storeID, productID string, stock int) error {
	m.calls.Add(1)
	m.lastStore = storeID
	m.lastProd = productID
	m.lastStock = stock
	return m.err
}

// mockCatalog simulates Catalog's eventual consistency across polls.
type mockCatalog struct {
	syncAfterPolls int32
	stock          int
	err            error
	polls          atomic.Int32
}

// GetProductStock returns stale/not-found until syncAfterPolls is reached.
func (m *mockCatalog) GetProductStock(ctx context.Context, storeID, productID string) (int, bool, error) {
	if m.err != nil {
		return 0, false, m.err
	}
	n := m.polls.Add(1)
	if n < m.syncAfterPolls {
		return 999, true, nil
	}
	return m.stock, true, nil
}

// mockSigner simulates stateless JWT generation.
type mockSigner struct {
	err error
}

// Sign returns a deterministic token string for testing.
func (m *mockSigner) Sign(userID string, ttl time.Duration) (string, error) {
	if m.err != nil {
		return "", m.err
	}
	return "jwt-" + userID, nil
}

// TestEvalSetupUseCase_Execute verifies eval hook gating, Inventory seeding,
// Catalog eventual-consistency polling, timeout handling, and JWT generation.
func TestEvalSetupUseCase_Execute(t *testing.T) {
	defer goleak.VerifyNone(t)

	errInv := errors.New("inventory unavailable")
	errSign := errors.New("jwt key failure")

	tests := []struct {
		name      string
		enabled   bool
		seeder    *mockSeeder
		catalog   *mockCatalog
		signer    *mockSigner
		req       domain.EvalSetupRequest
		wantErr   error
		wantUsers int
	}{
		{
			name:    "disabled returns ErrEvalHooksDisabled without calling downstream",
			enabled: false,
			seeder:  &mockSeeder{},
			catalog: &mockCatalog{syncAfterPolls: 1, stock: 10},
			signer:  &mockSigner{},
			req: domain.EvalSetupRequest{
				StoreID:   "store-1",
				ProductID: "prod-1",
				Stock:     10,
				Users:     domain.UsersSpec{IDs: []string{"u1"}},
			},
			wantErr: domain.ErrEvalHooksDisabled,
		},
		{
			name:    "succeeds after catalog catches up on 3rd poll",
			enabled: true,
			seeder:  &mockSeeder{},
			catalog: &mockCatalog{syncAfterPolls: 3, stock: 25},
			signer:  &mockSigner{},
			req: domain.EvalSetupRequest{
				StoreID:   "store-1",
				ProductID: "prod-1",
				Stock:     25,
				Users:     domain.UsersSpec{IDs: []string{"u1", "u2"}},
			},
			wantUsers: 2,
		},
		{
			name:    "catalog sync timeout returns ErrCatalogSyncTimeout",
			enabled: true,
			seeder:  &mockSeeder{},
			catalog: &mockCatalog{syncAfterPolls: 1000, stock: 25},
			signer:  &mockSigner{},
			req: domain.EvalSetupRequest{
				StoreID:   "store-1",
				ProductID: "prod-1",
				Stock:     25,
				Users:     domain.UsersSpec{IDs: []string{"u1"}},
			},
			wantErr: domain.ErrCatalogSyncTimeout,
		},
		{
			name:    "inventory error short-circuits",
			enabled: true,
			seeder:  &mockSeeder{err: errInv},
			catalog: &mockCatalog{syncAfterPolls: 1, stock: 10},
			signer:  &mockSigner{},
			req: domain.EvalSetupRequest{
				StoreID:   "store-1",
				ProductID: "prod-1",
				Stock:     10,
				Users:     domain.UsersSpec{IDs: []string{"u1"}},
			},
			wantErr: errInv,
		},
		{
			name:    "signer error propagates",
			enabled: true,
			seeder:  &mockSeeder{},
			catalog: &mockCatalog{syncAfterPolls: 1, stock: 10},
			signer:  &mockSigner{err: errSign},
			req: domain.EvalSetupRequest{
				StoreID:   "store-1",
				ProductID: "prod-1",
				Stock:     10,
				Users:     domain.UsersSpec{IDs: []string{"u1"}},
			},
			wantErr: errSign,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			uc := application.NewEvalSetupUseCase(tc.seeder, tc.catalog, tc.signer, application.EvalSetupConfig{
				Enabled:      tc.enabled,
				PollInterval: 5 * time.Millisecond,
				SyncTimeout:  40 * time.Millisecond,
				TokenTTL:     time.Hour,
			})

			resp, err := uc.Execute(context.Background(), tc.req)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected error %v, got %v", tc.wantErr, err)
				}
				if !tc.enabled && tc.seeder.calls.Load() != 0 {
					t.Fatalf("disabled eval hooks must not invoke inventory seeder")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(resp.Users) != tc.wantUsers {
				t.Fatalf("expected %d users, got %d", tc.wantUsers, len(resp.Users))
			}
			for i, u := range resp.Users {
				if u.ID != tc.req.Users.IDs[i] || u.Token != "jwt-"+u.ID {
					t.Fatalf("unexpected user token entry at %d: %+v", i, u)
				}
			}
		})
	}
}
