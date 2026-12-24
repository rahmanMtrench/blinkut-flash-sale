// Package application implements Blinkut API Gateway use-cases orchestrating
// domain invariants and outbound service ports.
package application

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/ports"
	"golang.org/x/sync/errgroup"
)

const (
	defaultPollInterval = 50 * time.Millisecond
	defaultSyncTimeout  = 1 * time.Second
	defaultTokenTTL     = 1 * time.Hour
)

// EvalSetupConfig configures evaluation setup gating, catalog sync polling, and JWT lifetime.
type EvalSetupConfig struct {
	Enabled      bool
	PollInterval time.Duration
	SyncTimeout  time.Duration
	TokenTTL     time.Duration
}

// EvalSetupUseCase coordinates deterministic stock resets in Inventory, read-view
// convergence polling in Catalog, and Bearer JWT generation for test users.
// Safe for concurrent use across HTTP request goroutines.
type EvalSetupUseCase struct {
	seeder        ports.InventorySeeder
	catalog       ports.CatalogReader
	signer        ports.TokenSigner
	checkoutStats ports.CheckoutStatsReader
	cfg           EvalSetupConfig
}

// NewEvalSetupUseCase constructs an EvalSetupUseCase with safe defaults for polling and JWT TTL.
func NewEvalSetupUseCase(
	seeder ports.InventorySeeder,
	catalog ports.CatalogReader,
	signer ports.TokenSigner,
	cfg EvalSetupConfig,
) *EvalSetupUseCase {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.SyncTimeout <= 0 {
		cfg.SyncTimeout = defaultSyncTimeout
	}
	if cfg.TokenTTL <= 0 {
		cfg.TokenTTL = defaultTokenTTL
	}
	return &EvalSetupUseCase{
		seeder:  seeder,
		catalog: catalog,
		signer:  signer,
		cfg:     cfg,
	}
}

// WithCheckoutStats attaches an optional CheckoutStatsReader for GET /api/eval/stats.
func (uc *EvalSetupUseCase) WithCheckoutStats(cs ports.CheckoutStatsReader) *EvalSetupUseCase {
	uc.checkoutStats = cs
	return uc
}

// GetStats aggregates authoritative Inventory stock, Checkout order counts, and Catalog
// read-view stock for (storeID, productID) when ENABLE_EVAL_HOOKS=true.
func (uc *EvalSetupUseCase) GetStats(ctx context.Context, storeID, productID string) (domain.EvalStatsResponse, error) {
	if !uc.cfg.Enabled {
		return domain.EvalStatsResponse{}, domain.ErrEvalHooksDisabled
	}
	storeID = strings.TrimSpace(storeID)
	productID = strings.TrimSpace(productID)
	if storeID == "" || productID == "" {
		return domain.EvalStatsResponse{}, fmt.Errorf("%w: store_id and product_id are required", domain.ErrInvalidEvalSetup)
	}

	out := domain.EvalStatsResponse{
		StoreID:   storeID,
		ProductID: productID,
	}

	g, gCtx := errgroup.WithContext(ctx)
	if invReader, ok := uc.seeder.(ports.InventoryStatsReader); ok {
		g.Go(func() error {
			st, err := invReader.GetStockStats(gCtx, storeID, productID)
			if err != nil {
				return err
			}
			out.AvailableStock = st.AvailableStock
			out.ReservedStock = st.ReservedStock
			out.TotalStock = st.TotalStock
			return nil
		})
	}
	if uc.checkoutStats != nil {
		g.Go(func() error {
			cs, err := uc.checkoutStats.GetOrderStats(gCtx, storeID, productID)
			if err != nil {
				return err
			}
			out.ConfirmedOrders = cs.ConfirmedOrders
			out.FailedOrders = cs.FailedOrders
			out.CancelledOrders = cs.CancelledOrders
			out.PaymentPendingOrders = cs.PaymentPendingOrders
			return nil
		})
	}
	if uc.catalog != nil {
		g.Go(func() error {
			qty, found, err := uc.catalog.GetProductStock(gCtx, storeID, productID)
			if err == nil && found {
				out.CatalogAvailableQty = qty
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return domain.EvalStatsResponse{}, err
	}
	return out, nil
}

// Execute runs the evaluation setup workflow:
//  1. Rejects with domain.ErrEvalHooksDisabled unless ENABLE_EVAL_HOOKS=true.
//  2. Validates req and resets Inventory stock for (store_id, product_id).
//  3. Polls Catalog every PollInterval up to SyncTimeout until Catalog reflects req.Stock.
//  4. Signs a Bearer JWT for every user ID in req.Users.IDs.
func (uc *EvalSetupUseCase) Execute(ctx context.Context, req domain.EvalSetupRequest) (domain.EvalSetupResponse, error) {
	if !uc.cfg.Enabled {
		return domain.EvalSetupResponse{}, domain.ErrEvalHooksDisabled
	}
	if err := req.Validate(); err != nil {
		return domain.EvalSetupResponse{}, err
	}
	if uc.seeder == nil || uc.catalog == nil || uc.signer == nil {
		return domain.EvalSetupResponse{}, errors.New("gateway: eval setup dependencies not configured")
	}

	if err := uc.seeder.SeedStock(ctx, req.StoreID, req.ProductID, req.Stock); err != nil {
		return domain.EvalSetupResponse{}, fmt.Errorf("gateway: seed inventory: %w", err)
	}

	if err := uc.waitForCatalogSync(ctx, req.StoreID, req.ProductID, req.Stock); err != nil {
		return domain.EvalSetupResponse{}, err
	}

	users := make([]domain.EvalUserToken, 0, len(req.Users.IDs))
	for _, uid := range req.Users.IDs {
		tok, err := uc.signer.Sign(uid, uc.cfg.TokenTTL)
		if err != nil {
			return domain.EvalSetupResponse{}, fmt.Errorf("gateway: sign eval jwt for %q: %w", uid, err)
		}
		users = append(users, domain.EvalUserToken{
			ID:    uid,
			Token: tok,
		})
	}
	return domain.EvalSetupResponse{Users: users}, nil
}

// waitForCatalogSync polls Catalog until the read projection matches expectedStock or SyncTimeout elapses.
func (uc *EvalSetupUseCase) waitForCatalogSync(ctx context.Context, storeID, productID string, expectedStock int) error {
	syncCtx, cancel := context.WithTimeout(ctx, uc.cfg.SyncTimeout)
	defer cancel()

	// Check immediately before waiting on the first ticker interval to minimize fast-path latency.
	if synced, err := uc.checkCatalogStock(syncCtx, storeID, productID, expectedStock); err == nil && synced {
		return nil
	}

	ticker := time.NewTicker(uc.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-syncCtx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return domain.ErrCatalogSyncTimeout
		case <-ticker.C:
			if synced, err := uc.checkCatalogStock(syncCtx, storeID, productID, expectedStock); err == nil && synced {
				return nil
			}
		}
	}
}

// checkCatalogStock queries Catalog once and reports whether the projected stock matches expectedStock.
func (uc *EvalSetupUseCase) checkCatalogStock(ctx context.Context, storeID, productID string, expectedStock int) (bool, error) {
	stock, found, err := uc.catalog.GetProductStock(ctx, storeID, productID)
	if err != nil {
		return false, err
	}
	return found && stock == expectedStock, nil
}
