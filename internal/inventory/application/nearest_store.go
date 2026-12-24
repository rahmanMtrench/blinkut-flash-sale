package application

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/domain"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/inventory/ports"
)

// SmartReserveParams carries inputs for atomic reservation with nearest-store fallback.
type SmartReserveParams struct {
	StoreID       string
	ProductID     string
	UserID        string
	Qty           int
	TTL           time.Duration
	Lat           float64
	Lng           float64
	HasCoords     bool
	MaxDistanceKm float64
}

// ReserveSmart attempts an atomic reservation on params.StoreID first (when provided);
// if ErrOutOfStock (or StoreID is omitted), it queries candidate stores with
// available_stock >= Qty, sorts them ascending by Haversine distance from (Lat, Lng)
// (or the requested store's coordinates), and atomically reserves from the nearest
// store with available stock.
func (s *Service) ReserveSmart(ctx context.Context, params SmartReserveParams) (domain.SmartReserveResult, error) {
	productID := strings.TrimSpace(params.ProductID)
	userID := strings.TrimSpace(params.UserID)
	storeID := strings.TrimSpace(params.StoreID)

	if productID == "" || userID == "" || params.Qty <= 0 || params.TTL <= 0 {
		return domain.SmartReserveResult{}, fmt.Errorf("%w: product_id, user_id, qty > 0, and ttl > 0 are required", domain.ErrInvalidInput)
	}
	if storeID == "" && !params.HasCoords {
		return domain.SmartReserveResult{}, fmt.Errorf("%w: either store_id or (lat, lng) is required", domain.ErrInvalidInput)
	}

	if storeID != "" {
		res, err := s.Reserve(ctx, storeID, productID, userID, params.Qty, params.TTL)
		if err == nil {
			return domain.SmartReserveResult{
				Reservation:      res,
				FulfilledStoreID: storeID,
				FallbackUsed:     false,
				DistanceKm:       0,
			}, nil
		}
		if !errors.Is(err, domain.ErrOutOfStock) {
			return domain.SmartReserveResult{}, err
		}
	}

	lookup, ok := s.repo.(ports.StoreLookupRepository)
	if !ok {
		return domain.SmartReserveResult{}, domain.ErrOutOfStock
	}

	originLat, originLng := params.Lat, params.Lng
	if !params.HasCoords {
		lat, lng, found, err := lookup.GetStoreCoordinates(ctx, storeID)
		if err != nil {
			return domain.SmartReserveResult{}, err
		}
		if !found {
			return domain.SmartReserveResult{}, domain.ErrOutOfStock
		}
		originLat, originLng = lat, lng
	}

	candidates, err := lookup.ListCandidateStoresWithStock(ctx, productID, params.Qty)
	if err != nil {
		return domain.SmartReserveResult{}, err
	}

	type rankedCandidate struct {
		storeID string
		distKm  float64
	}
	ranked := make([]rankedCandidate, 0, len(candidates))
	for _, c := range candidates {
		if c.StoreID == storeID {
			continue
		}
		dist := domain.HaversineKm(originLat, originLng, c.Lat, c.Lng)
		if params.MaxDistanceKm > 0 && dist > params.MaxDistanceKm {
			continue
		}
		ranked = append(ranked, rankedCandidate{
			storeID: c.StoreID,
			distKm:  math.Round(dist*100) / 100,
		})
	}

	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].distKm != ranked[j].distKm {
			return ranked[i].distKm < ranked[j].distKm
		}
		return ranked[i].storeID < ranked[j].storeID
	})

	for _, cand := range ranked {
		res, err := s.Reserve(ctx, cand.storeID, productID, userID, params.Qty, params.TTL)
		if err == nil {
			return domain.SmartReserveResult{
				Reservation:      res,
				FulfilledStoreID: cand.storeID,
				FallbackUsed:     storeID != "",
				DistanceKm:       cand.distKm,
			}, nil
		}
		if !errors.Is(err, domain.ErrOutOfStock) {
			return domain.SmartReserveResult{}, err
		}
	}

	return domain.SmartReserveResult{}, domain.ErrOutOfStock
}
