// Package application implements Blinkut Inventory Service use-cases, orchestrating
// domain validation, transactional outbox envelope construction, and repository ports.
package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/ports"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/correlation"
	"github.com/rahmanMtrench/blinkut-flash-sale/pkg/events"
)

// ServiceConfig configures optional Prometheus instrumentation for Service.
type ServiceConfig struct {
	Registerer prometheus.Registerer
}

// Service orchestrates atomic inventory seeding, reservation, confirmation, and release
// against an InventoryRepository port. Safe for concurrent use across goroutines.
type Service struct {
	repo         ports.InventoryRepository
	ids          ports.IDGenerator
	clock        ports.Clock
	resTotal     *prometheus.CounterVec
	oversellTotal prometheus.Counter
}

// NewService constructs an Inventory Service backed by repo, ids, and clock.
// Returns an error if any dependency is nil.
func NewService(repo ports.InventoryRepository, ids ports.IDGenerator, clock ports.Clock) (*Service, error) {
	return NewServiceWithConfig(repo, ids, clock, ServiceConfig{})
}

// NewServiceWithConfig constructs an Inventory Service with optional Prometheus metrics.
// Returns an error if any required dependency is nil.
func NewServiceWithConfig(repo ports.InventoryRepository, ids ports.IDGenerator, clock ports.Clock, cfg ServiceConfig) (*Service, error) {
	if repo == nil {
		return nil, errors.New("inventory: repository must not be nil")
	}
	if ids == nil {
		return nil, errors.New("inventory: id generator must not be nil")
	}
	if clock == nil {
		return nil, errors.New("inventory: clock must not be nil")
	}

	var resTotal *prometheus.CounterVec
	var oversellTotal prometheus.Counter
	if cfg.Registerer != nil {
		resTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "inventory_reservations_total",
			Help: "Total number of inventory reservation transitions by status.",
		}, []string{"status"})
		oversellTotal = prometheus.NewCounter(prometheus.CounterOpts{
			Name: "inventory_oversell_attempts_total",
			Help: "Total number of detected oversell invariant breaches (always 0).",
		})
		if err := cfg.Registerer.Register(resTotal); err != nil {
			var already prometheus.AlreadyRegisteredError
			if !errors.As(err, &already) {
				return nil, fmt.Errorf("inventory: register reservations metric: %w", err)
			}
			if existing, ok := already.ExistingCollector.(*prometheus.CounterVec); ok {
				resTotal = existing
			}
		}
		if err := cfg.Registerer.Register(oversellTotal); err != nil {
			var already prometheus.AlreadyRegisteredError
			if !errors.As(err, &already) {
				return nil, fmt.Errorf("inventory: register oversell metric: %w", err)
			}
			if existing, ok := already.ExistingCollector.(prometheus.Counter); ok {
				oversellTotal = existing
			}
		}
		for _, st := range []string{"held", "confirmed", "released", "expired"} {
			resTotal.WithLabelValues(st).Add(0)
		}
		oversellTotal.Add(0)
	}

	return &Service{
		repo:          repo,
		ids:           ids,
		clock:         clock,
		resTotal:      resTotal,
		oversellTotal: oversellTotal,
	}, nil
}

// Seed upserts the dark store and inventory item for (storeID, productID), sets
// total_stock and available_stock to stock, resets reserved_stock to 0, bumps version,
// expires any prior HELD reservations for that pair, and writes InventorySeeded to
// outbox_events in one ACID transaction.
func (s *Service) Seed(ctx context.Context, storeID, productID string, stock int) error {
	if err := domain.ValidateSeedInput(storeID, productID, stock); err != nil {
		return err
	}
	ctx, corrID := correlation.EnsureContext(ctx)
	now := s.clock.Now().UTC()
	eventID := s.ids.NewID()
	aggID := fmt.Sprintf("%s:%s", storeID, productID)

	_, err := s.repo.Seed(ctx, ports.SeedParams{
		StoreID:   storeID,
		StoreName: fmt.Sprintf("Dark Store %s", storeID),
		StoreCity: "Unknown",
		ProductID: productID,
		Stock:     stock,
		BuildOutbox: func(snap ports.StockSnapshot) (ports.OutboxMessage, error) {
			avail := snap.AvailableStock
			flash := snap.IsFlashSale
			return buildOutboxMessage(
				eventID,
				events.EventTypeInventorySeeded,
				aggID,
				productID,
				storeID,
				corrID,
				now,
				events.InventorySeeded{
					StoreID:        storeID,
					ProductID:      productID,
					Stock:          stock,
					PricePaise:     int64(snap.PriceCents),
					Name:           snap.Name,
					IsFlashSale:    &flash,
					AvailableStock: &avail,
					Version:        snap.Version,
				},
			)
		},
	})
	return err
}

// Reserve atomically decrements available_stock by qty, increments reserved_stock by qty,
// inserts a HELD reservation expiring after ttl, and records InventoryReserved in
// outbox_events within a single ACID transaction. Returns domain.ErrOutOfStock when
// available_stock < qty or the item is missing.
func (s *Service) Reserve(
	ctx context.Context,
	storeID, productID, userID string,
	qty int,
	ttl time.Duration,
) (domain.Reservation, error) {
	if err := domain.ValidateReserveInput(storeID, productID, userID, qty, ttl); err != nil {
		return domain.Reservation{}, err
	}
	ctx, corrID := correlation.EnsureContext(ctx)
	now := s.clock.Now().UTC()
	resID := s.ids.NewID()
	eventID := s.ids.NewID()
	expiresAt := now.Add(ttl)

	res, err := s.repo.Reserve(ctx, ports.ReserveParams{
		ReservationID: resID,
		StoreID:       storeID,
		ProductID:     productID,
		UserID:        userID,
		Qty:           qty,
		ExpiresAt:     expiresAt,
		Now:           now,
		BuildOutbox: func(snap ports.StockSnapshot) (ports.OutboxMessage, error) {
			if snap.AvailableStock < 0 && s.oversellTotal != nil {
				s.oversellTotal.Inc()
			}
			avail := snap.AvailableStock
			return buildOutboxMessage(
				eventID,
				events.EventTypeInventoryReserved,
				resID,
				productID,
				storeID,
				corrID,
				now,
				events.InventoryReserved{
					ReservationID:  resID,
					UserID:         userID,
					StoreID:        storeID,
					ProductID:      productID,
					Quantity:       qty,
					ExpiresAt:      expiresAt,
					AvailableStock: &avail,
					Version:        snap.Version,
				},
			)
		},
	})
	if err == nil && s.resTotal != nil {
		s.resTotal.WithLabelValues("held").Inc()
	}
	return res, err
}

// Confirm locks the reservation FOR UPDATE, transitions HELD -> CONFIRMED, decrements
// reserved_stock, bumps version, and writes InventoryConfirmed to outbox_events.
// An optional orderID may be supplied; if omitted, reservationID is used so the
// InventoryConfirmed event contract remains valid. Repeated calls on a CONFIRMED
// reservation succeed idempotently without double-decrementing.
func (s *Service) Confirm(ctx context.Context, reservationID string, orderID ...string) (domain.Reservation, error) {
	if err := domain.ValidateReservationID(reservationID); err != nil {
		return domain.Reservation{}, err
	}
	ctx, corrID := correlation.EnsureContext(ctx)
	now := s.clock.Now().UTC()
	eventID := s.ids.NewID()

	resolvedOrderID := reservationID
	if len(orderID) > 0 && orderID[0] != "" {
		resolvedOrderID = orderID[0]
	}

	res, err := s.repo.Confirm(ctx, ports.ConfirmParams{
		ReservationID: reservationID,
		OrderID:       resolvedOrderID,
		Now:           now,
		BuildOutboxWithStock: func(res domain.Reservation, snap ports.StockSnapshot) (ports.OutboxMessage, error) {
			avail := snap.AvailableStock
			return buildOutboxMessage(
				eventID,
				events.EventTypeInventoryConfirmed,
				res.ID,
				res.ProductID,
				res.StoreID,
				corrID,
				now,
				events.InventoryConfirmed{
					ReservationID:  res.ID,
					OrderID:        resolvedOrderID,
					StoreID:        res.StoreID,
					ProductID:      res.ProductID,
					Quantity:       res.Qty,
					AvailableStock: &avail,
					Version:        snap.Version,
				},
			)
		},
	})
	if err == nil && s.resTotal != nil {
		s.resTotal.WithLabelValues("confirmed").Inc()
	}
	return res, err
}

// Release locks the reservation FOR UPDATE, transitions HELD -> RELEASED, restores
// available_stock, decrements reserved_stock, bumps version, and writes InventoryReleased
// to outbox_events. Repeated calls on RELEASED or EXPIRED reservations are idempotent
// no-ops; calling Release on a CONFIRMED reservation returns domain.ErrAlreadyConfirmed.
func (s *Service) Release(ctx context.Context, reservationID, reason string) (domain.Reservation, error) {
	if err := domain.ValidateReservationID(reservationID); err != nil {
		return domain.Reservation{}, err
	}
	ctx, corrID := correlation.EnsureContext(ctx)
	now := s.clock.Now().UTC()
	eventID := s.ids.NewID()

	res, err := s.repo.Release(ctx, ports.ReleaseParams{
		ReservationID: reservationID,
		Reason:        reason,
		Now:           now,
		BuildOutboxWithStock: func(res domain.Reservation, snap ports.StockSnapshot) (ports.OutboxMessage, error) {
			avail := snap.AvailableStock
			return buildOutboxMessage(
				eventID,
				events.EventTypeInventoryReleased,
				res.ID,
				res.ProductID,
				res.StoreID,
				corrID,
				now,
				events.InventoryReleased{
					ReservationID:  res.ID,
					StoreID:        res.StoreID,
					ProductID:      res.ProductID,
					Quantity:       res.Qty,
					Reason:         reason,
					AvailableStock: &avail,
					Version:        snap.Version,
				},
			)
		},
	})
	if err == nil && s.resTotal != nil {
		s.resTotal.WithLabelValues("released").Inc()
	}
	return res, err
}

// GetReservation fetches a reservation by ID, returning domain.ErrInvalidInput for a blank ID
// or domain.ErrReservationNotFound when no matching reservation exists.
func (s *Service) GetReservation(ctx context.Context, reservationID string) (domain.Reservation, error) {
	if err := domain.ValidateReservationID(reservationID); err != nil {
		return domain.Reservation{}, err
	}
	return s.repo.GetReservation(ctx, reservationID)
}

// GetStockStats returns authoritative stock ledger and reservation counts for (storeID, productID)
// when the underlying repository implements ports.StockStatsReader.
func (s *Service) GetStockStats(ctx context.Context, storeID, productID string) (ports.StockStats, error) {
	if storeID == "" || productID == "" {
		return ports.StockStats{}, fmt.Errorf("%w: store_id and product_id are required", domain.ErrInvalidInput)
	}
	reader, ok := s.repo.(ports.StockStatsReader)
	if !ok {
		return ports.StockStats{}, errors.New("inventory: stock stats reader not supported")
	}
	return reader.GetStockStats(ctx, storeID, productID)
}

// buildOutboxMessage marshals an events.Envelope and correlation headers into a ports.OutboxMessage
// targeting TopicInventoryEvents partitioned strictly by productID.
func buildOutboxMessage(
	eventID, eventType, aggregateID, productID, storeID, corrID string,
	occurredAt time.Time,
	payload any,
) (ports.OutboxMessage, error) {
	env, err := events.NewEnvelope(eventID, eventType, aggregateID, productID, storeID, corrID, occurredAt, payload)
	if err != nil {
		return ports.OutboxMessage{}, err
	}
	rawPayload, err := json.Marshal(env)
	if err != nil {
		return ports.OutboxMessage{}, fmt.Errorf("inventory: marshal outbox envelope: %w", err)
	}
	rawHeaders, err := json.Marshal(map[string]string{
		correlation.HeaderXCorrelationID: corrID,
	})
	if err != nil {
		return ports.OutboxMessage{}, fmt.Errorf("inventory: marshal outbox headers: %w", err)
	}
	return ports.OutboxMessage{
		ID:           eventID,
		Topic:        events.TopicInventoryEvents,
		PartitionKey: env.PartitionKey(),
		EventType:    eventType,
		Payload:      rawPayload,
		Headers:      rawHeaders,
	}, nil
}
