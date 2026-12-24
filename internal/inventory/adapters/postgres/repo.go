// Package postgres implements the Blinkut Inventory Service repository port backed by
// PostgreSQL and pgxpool.Pool using strict ACID transactions, row-level locking, and
// a transactional outbox with zero dual writes.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/ports"
)

const (
	queryUpsertStore = `
		INSERT INTO stores (store_id, name, city, lat, lng)
		VALUES ($1, $2, $3, 0, 0)
		ON CONFLICT (store_id) DO NOTHING`

	queryUpsertInventoryItem = `
		INSERT INTO inventory_items (
			store_id, product_id, total_stock, available_stock, reserved_stock, version, updated_at
		)
		VALUES ($1, $2, $3, $3, 0, 1, NOW())
		ON CONFLICT (store_id, product_id) DO UPDATE
		SET total_stock     = EXCLUDED.total_stock,
		    available_stock = EXCLUDED.available_stock,
		    reserved_stock  = 0,
		    version         = inventory_items.version + 1,
		    updated_at      = NOW()
		RETURNING total_stock, available_stock, version, name, price_cents, is_flash_sale`

	queryExpirePriorHeld = `
		UPDATE reservations
		SET status = 'EXPIRED', updated_at = NOW()
		WHERE store_id = $1 AND product_id = $2 AND status = 'HELD'`

	queryReserveStock = `
		UPDATE inventory_items
		SET available_stock = available_stock - $1,
		    reserved_stock  = reserved_stock + $1,
		    version         = version + 1,
		    updated_at      = NOW()
		WHERE store_id = $2 AND product_id = $3 AND available_stock >= $1
		RETURNING available_stock, version`

	queryInsertReservation = `
		INSERT INTO reservations (
			id, store_id, product_id, user_id, qty, status, expires_at, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, 'HELD', $6, $7, $7)`

	querySelectReservation = `
		SELECT id::text, store_id, product_id, user_id, qty, status, expires_at, created_at, updated_at
		FROM reservations
		WHERE id = $1`

	querySelectReservationForUpdate = `
		SELECT id::text, store_id, product_id, user_id, qty, status, expires_at, created_at, updated_at
		FROM reservations
		WHERE id = $1
		FOR UPDATE`

	queryListExpiredReservationIDs = `
		SELECT id::text
		FROM reservations
		WHERE status = 'HELD' AND expires_at <= $1
		ORDER BY expires_at
		LIMIT $2
		FOR UPDATE SKIP LOCKED`

	queryUpdateReservationStatus = `
		UPDATE reservations
		SET status = $2, updated_at = $3
		WHERE id = $1`

	queryConfirmItemStock = `
		UPDATE inventory_items
		SET reserved_stock = reserved_stock - $1,
		    version        = version + 1,
		    updated_at     = NOW()
		WHERE store_id = $2 AND product_id = $3
		RETURNING available_stock, version`

	queryReleaseItemStock = `
		UPDATE inventory_items
		SET available_stock = available_stock + $1,
		    reserved_stock  = reserved_stock - $1,
		    version         = version + 1,
		    updated_at      = NOW()
		WHERE store_id = $2 AND product_id = $3
		RETURNING available_stock, version`

	queryInsertOutbox = `
		INSERT INTO outbox_events (id, topic, partition_key, event_type, payload, headers)
		VALUES ($1, $2, $3, $4, $5, $6)`
)

// Repository implements ports.InventoryRepository over a PostgreSQL connection pool.
// All public methods are safe for concurrent use across goroutines; isolation is enforced
// via PostgreSQL row locks and ACID transactions.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository constructs a PostgreSQL Inventory Repository bound to pool.
// Returns an error if pool is nil.
func NewRepository(pool *pgxpool.Pool) (*Repository, error) {
	if pool == nil {
		return nil, errors.New("postgres: pgxpool must not be nil")
	}
	return &Repository{pool: pool}, nil
}

// Seed upserts the store and inventory_items row, resets total_stock and available_stock
// to params.Stock with reserved_stock = 0, bumps version, expires prior HELD reservations
// for that (store_id, product_id) pair, and inserts InventorySeeded into outbox_events
// within a single ACID transaction.
func (r *Repository) Seed(ctx context.Context, params ports.SeedParams) (ports.SeedResult, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return ports.SeedResult{}, fmt.Errorf("postgres: seed begin tx: %w", err)
	}
	defer func() {
		// Rollback on a background context ensures locks release even if caller ctx is canceled.
		_ = tx.Rollback(context.Background())
	}()

	if _, err := tx.Exec(ctx, queryUpsertStore, params.StoreID, params.StoreName, params.StoreCity); err != nil {
		return ports.SeedResult{}, fmt.Errorf("postgres: upsert store: %w", err)
	}

	res := ports.SeedResult{
		StoreID:   params.StoreID,
		ProductID: params.ProductID,
	}
	var snap ports.StockSnapshot
	if err := tx.QueryRow(ctx, queryUpsertInventoryItem, params.StoreID, params.ProductID, params.Stock).
		Scan(&res.TotalStock, &res.AvailableStock, &res.Version, &snap.Name, &snap.PriceCents, &snap.IsFlashSale); err != nil {
		return ports.SeedResult{}, fmt.Errorf("postgres: upsert inventory_item: %w", err)
	}
	snap.AvailableStock = res.AvailableStock
	snap.Version = res.Version

	if _, err := tx.Exec(ctx, queryExpirePriorHeld, params.StoreID, params.ProductID); err != nil {
		return ports.SeedResult{}, fmt.Errorf("postgres: expire prior held reservations: %w", err)
	}

	outboxMsg := params.Outbox
	if params.BuildOutbox != nil {
		var bErr error
		outboxMsg, bErr = params.BuildOutbox(snap)
		if bErr != nil {
			return ports.SeedResult{}, bErr
		}
	}
	if err := insertOutbox(ctx, tx, outboxMsg); err != nil {
		return ports.SeedResult{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return ports.SeedResult{}, fmt.Errorf("postgres: seed commit: %w", err)
	}
	return res, nil
}

// Reserve atomically decrements available_stock and increments reserved_stock in a single
// conditional UPDATE, inserts a HELD reservation row, and records InventoryReserved in
// outbox_events inside the same transaction. Returns domain.ErrOutOfStock if 0 rows match.
func (r *Repository) Reserve(ctx context.Context, params ports.ReserveParams) (domain.Reservation, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: reserve begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	var availAfter int
	var versionAfter int64
	err = tx.QueryRow(ctx, queryReserveStock, params.Qty, params.StoreID, params.ProductID).
		Scan(&availAfter, &versionAfter)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Reservation{}, domain.ErrOutOfStock
		}
		return domain.Reservation{}, fmt.Errorf("postgres: reserve update stock: %w", err)
	}

	if _, err := tx.Exec(ctx, queryInsertReservation,
		params.ReservationID,
		params.StoreID,
		params.ProductID,
		params.UserID,
		params.Qty,
		params.ExpiresAt,
		params.Now,
	); err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: insert reservation: %w", err)
	}

	outboxMsg := params.Outbox
	if params.BuildOutbox != nil {
		var bErr error
		outboxMsg, bErr = params.BuildOutbox(ports.StockSnapshot{
			AvailableStock: availAfter,
			Version:        versionAfter,
		})
		if bErr != nil {
			return domain.Reservation{}, bErr
		}
	}
	if err := insertOutbox(ctx, tx, outboxMsg); err != nil {
		return domain.Reservation{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: reserve commit: %w", err)
	}

	return domain.Reservation{
		ID:        params.ReservationID,
		StoreID:   params.StoreID,
		ProductID: params.ProductID,
		UserID:    params.UserID,
		Qty:       params.Qty,
		Status:    domain.StatusHeld,
		ExpiresAt: params.ExpiresAt,
		CreatedAt: params.Now,
		UpdatedAt: params.Now,
	}, nil
}

// Confirm locks the target reservation row FOR UPDATE, validates state via CanConfirm,
// marks it CONFIRMED, decrements reserved_stock, bumps version, and writes InventoryConfirmed
// into outbox_events. Returns idempotently when already CONFIRMED.
func (r *Repository) Confirm(ctx context.Context, params ports.ConfirmParams) (domain.Reservation, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: confirm begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	res, err := lockReservation(ctx, tx, params.ReservationID)
	if err != nil {
		return domain.Reservation{}, err
	}

	noop, err := res.CanConfirm(params.Now)
	if err != nil {
		return domain.Reservation{}, err
	}
	if noop {
		if err := tx.Commit(ctx); err != nil {
			return domain.Reservation{}, fmt.Errorf("postgres: confirm noop commit: %w", err)
		}
		return res, nil
	}

	if _, err := tx.Exec(ctx, queryUpdateReservationStatus, res.ID, string(domain.StatusConfirmed), params.Now); err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: update reservation confirmed: %w", err)
	}
	var snap ports.StockSnapshot
	if err := tx.QueryRow(ctx, queryConfirmItemStock, res.Qty, res.StoreID, res.ProductID).
		Scan(&snap.AvailableStock, &snap.Version); err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: confirm item stock: %w", err)
	}

	res.Status = domain.StatusConfirmed
	res.UpdatedAt = params.Now

	var msg ports.OutboxMessage
	if params.BuildOutboxWithStock != nil {
		msg, err = params.BuildOutboxWithStock(res, snap)
	} else {
		msg, err = params.BuildOutbox(res)
	}
	if err != nil {
		return domain.Reservation{}, err
	}
	if err := insertOutbox(ctx, tx, msg); err != nil {
		return domain.Reservation{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: confirm commit: %w", err)
	}
	return res, nil
}

// Release locks the target reservation row FOR UPDATE, validates state via CanRelease,
// marks it RELEASED, restores available_stock, decrements reserved_stock, bumps version,
// and writes InventoryReleased into outbox_events. Returns idempotently on RELEASED/EXPIRED
// and returns domain.ErrAlreadyConfirmed on CONFIRMED reservations.
func (r *Repository) Release(ctx context.Context, params ports.ReleaseParams) (domain.Reservation, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: release begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	res, err := lockReservation(ctx, tx, params.ReservationID)
	if err != nil {
		return domain.Reservation{}, err
	}

	noop, err := res.CanRelease()
	if err != nil {
		return domain.Reservation{}, err
	}
	if noop {
		if err := tx.Commit(ctx); err != nil {
			return domain.Reservation{}, fmt.Errorf("postgres: release noop commit: %w", err)
		}
		return res, nil
	}

	if _, err := tx.Exec(ctx, queryUpdateReservationStatus, res.ID, string(domain.StatusReleased), params.Now); err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: update reservation released: %w", err)
	}
	var snap ports.StockSnapshot
	if err := tx.QueryRow(ctx, queryReleaseItemStock, res.Qty, res.StoreID, res.ProductID).
		Scan(&snap.AvailableStock, &snap.Version); err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: release item stock: %w", err)
	}

	res.Status = domain.StatusReleased
	res.UpdatedAt = params.Now

	var msg ports.OutboxMessage
	if params.BuildOutboxWithStock != nil {
		msg, err = params.BuildOutboxWithStock(res, snap)
	} else {
		msg, err = params.BuildOutbox(res)
	}
	if err != nil {
		return domain.Reservation{}, err
	}
	if err := insertOutbox(ctx, tx, msg); err != nil {
		return domain.Reservation{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Reservation{}, fmt.Errorf("postgres: release commit: %w", err)
	}
	return res, nil
}

// GetReservation fetches a single reservation by ID without acquiring a row lock.
// Returns domain.ErrReservationNotFound when no matching row exists.
func (r *Repository) GetReservation(ctx context.Context, reservationID string) (domain.Reservation, error) {
	var res domain.Reservation
	var statusStr string
	err := r.pool.QueryRow(ctx, querySelectReservation, reservationID).Scan(
		&res.ID,
		&res.StoreID,
		&res.ProductID,
		&res.UserID,
		&res.Qty,
		&statusStr,
		&res.ExpiresAt,
		&res.CreatedAt,
		&res.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Reservation{}, domain.ErrReservationNotFound
		}
		return domain.Reservation{}, fmt.Errorf("postgres: get reservation: %w", err)
	}
	res.Status = domain.ReservationStatus(statusStr)
	return res, nil
}

// ListExpiredReservationIDs returns up to limit HELD reservation IDs whose expires_at <= now,
// using FOR UPDATE SKIP LOCKED inside a short read transaction so rows locked by concurrent
// Confirm or Release transactions are skipped.
func (r *Repository) ListExpiredReservationIDs(ctx context.Context, now time.Time, limit int) ([]string, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("postgres: list expired begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	rows, err := tx.Query(ctx, queryListExpiredReservationIDs, now, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: list expired query: %w", err)
	}

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, fmt.Errorf("postgres: scan expired id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("postgres: iterate expired ids: %w", err)
	}
	rows.Close()

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("postgres: list expired commit: %w", err)
	}
	return ids, nil
}

// ExpireReservation locks the reservation FOR UPDATE, checks CanExpire(params.Now),
// transitions HELD -> EXPIRED, restores available_stock, decrements reserved_stock,
// bumps version, and writes InventoryExpired to outbox_events in one ACID transaction.
func (r *Repository) ExpireReservation(ctx context.Context, params ports.ExpireParams) (bool, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, fmt.Errorf("postgres: expire begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	res, err := lockReservation(ctx, tx, params.ReservationID)
	if err != nil {
		if errors.Is(err, domain.ErrReservationNotFound) {
			return false, nil
		}
		return false, err
	}

	noop, err := res.CanExpire(params.Now)
	if err != nil {
		return false, err
	}
	if noop {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("postgres: expire noop commit: %w", err)
		}
		return false, nil
	}

	if _, err := tx.Exec(ctx, queryUpdateReservationStatus, res.ID, string(domain.StatusExpired), params.Now); err != nil {
		return false, fmt.Errorf("postgres: update reservation expired: %w", err)
	}
	var snap ports.StockSnapshot
	if err := tx.QueryRow(ctx, queryReleaseItemStock, res.Qty, res.StoreID, res.ProductID).
		Scan(&snap.AvailableStock, &snap.Version); err != nil {
		return false, fmt.Errorf("postgres: expire restore item stock: %w", err)
	}

	res.Status = domain.StatusExpired
	res.UpdatedAt = params.Now

	var msg ports.OutboxMessage
	if params.BuildOutboxWithStock != nil {
		msg, err = params.BuildOutboxWithStock(res, snap)
	} else {
		msg, err = params.BuildOutbox(res)
	}
	if err != nil {
		return false, err
	}
	if err := insertOutbox(ctx, tx, msg); err != nil {
		return false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("postgres: expire commit: %w", err)
	}
	return true, nil
}

// lockReservation acquires a PostgreSQL FOR UPDATE row lock on the reservation row
// identified by reservationID, returning domain.ErrReservationNotFound when absent.
func lockReservation(ctx context.Context, tx pgx.Tx, reservationID string) (domain.Reservation, error) {
	var res domain.Reservation
	var statusStr string
	err := tx.QueryRow(ctx, querySelectReservationForUpdate, reservationID).Scan(
		&res.ID,
		&res.StoreID,
		&res.ProductID,
		&res.UserID,
		&res.Qty,
		&statusStr,
		&res.ExpiresAt,
		&res.CreatedAt,
		&res.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Reservation{}, domain.ErrReservationNotFound
		}
		return domain.Reservation{}, fmt.Errorf("postgres: lock reservation: %w", err)
	}
	res.Status = domain.ReservationStatus(statusStr)
	return res, nil
}

// insertOutbox writes a single outbox_events row inside the active transaction tx.
func insertOutbox(ctx context.Context, tx pgx.Tx, msg ports.OutboxMessage) error {
	headers := msg.Headers
	if len(headers) == 0 {
		headers = []byte(`{}`)
	}
	if _, err := tx.Exec(ctx, queryInsertOutbox,
		msg.ID,
		msg.Topic,
		msg.PartitionKey,
		msg.EventType,
		msg.Payload,
		headers,
	); err != nil {
		return fmt.Errorf("postgres: insert outbox_event: %w", err)
	}
	return nil
}

// GetStockStats returns authoritative stock ledger counters and reservation counts by
// status for (storeID, productID).
func (r *Repository) GetStockStats(ctx context.Context, storeID, productID string) (ports.StockStats, error) {
	stats := ports.StockStats{
		StoreID:   storeID,
		ProductID: productID,
	}
	err := r.pool.QueryRow(ctx, `
		SELECT total_stock, available_stock, reserved_stock, version
		FROM inventory_items
		WHERE store_id = $1 AND product_id = $2
	`, storeID, productID).Scan(&stats.TotalStock, &stats.AvailableStock, &stats.ReservedStock, &stats.Version)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ports.StockStats{}, domain.ErrReservationNotFound
		}
		return ports.StockStats{}, fmt.Errorf("postgres: get stock stats item: %w", err)
	}

	err = r.pool.QueryRow(ctx, `
		SELECT
			COALESCE(SUM(CASE WHEN status = 'HELD' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'CONFIRMED' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'RELEASED' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'EXPIRED' THEN 1 ELSE 0 END), 0)
		FROM reservations
		WHERE store_id = $1 AND product_id = $2
	`, storeID, productID).Scan(
		&stats.HeldReservations,
		&stats.ConfirmedReservations,
		&stats.ReleasedReservations,
		&stats.ExpiredReservations,
	)
	if err != nil {
		return ports.StockStats{}, fmt.Errorf("postgres: get stock stats reservations: %w", err)
	}
	return stats, nil
}

// GetStoreCoordinates returns the WGS84 (lat, lng) coordinates of storeID from stores.
func (r *Repository) GetStoreCoordinates(ctx context.Context, storeID string) (float64, float64, bool, error) {
	var lat, lng float64
	err := r.pool.QueryRow(ctx, `SELECT lat, lng FROM stores WHERE store_id = $1`, storeID).Scan(&lat, &lng)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, 0, false, nil
		}
		return 0, 0, false, fmt.Errorf("postgres: get store coordinates: %w", err)
	}
	return lat, lng, true, nil
}

// ListCandidateStoresWithStock returns all stores currently holding available_stock >= minQty
// for productID along with their coordinates for Haversine ranking.
func (r *Repository) ListCandidateStoresWithStock(ctx context.Context, productID string, minQty int) ([]domain.StoreCandidate, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT s.store_id, s.lat, s.lng, i.available_stock
		FROM stores s
		JOIN inventory_items i ON s.store_id = i.store_id
		WHERE i.product_id = $1 AND i.available_stock >= $2
	`, productID, minQty)
	if err != nil {
		return nil, fmt.Errorf("postgres: list candidate stores: %w", err)
	}
	defer rows.Close()

	var out []domain.StoreCandidate
	for rows.Next() {
		var c domain.StoreCandidate
		if err := rows.Scan(&c.StoreID, &c.Lat, &c.Lng, &c.AvailableStock); err != nil {
			return nil, fmt.Errorf("postgres: scan candidate store: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate candidate stores: %w", err)
	}
	return out, nil
}
