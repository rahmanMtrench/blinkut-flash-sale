// Package domain defines pure-Go entities, event projection deltas, and parsing
// invariants for the Blinkut Catalog CQRS read service.
package domain

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	// EventTypeInventorySeeded mirrors InventorySeeded from inventory.events.
	EventTypeInventorySeeded = "InventorySeeded"
	// EventTypeInventoryReserved mirrors InventoryReserved from inventory.events.
	EventTypeInventoryReserved = "InventoryReserved"
	// EventTypeInventoryConfirmed mirrors InventoryConfirmed from inventory.events.
	EventTypeInventoryConfirmed = "InventoryConfirmed"
	// EventTypeInventoryReleased mirrors InventoryReleased from inventory.events.
	EventTypeInventoryReleased = "InventoryReleased"
	// EventTypeInventoryExpired mirrors InventoryExpired from inventory.events.
	EventTypeInventoryExpired = "InventoryExpired"

	defaultProductName = "Flash Product"
	defaultPriceCents  = 99900
)

// ProductView represents a single projected product row in product_catalog_view
// for a dark store.
type ProductView struct {
	StoreID          string    `json:"store_id"`
	ProductID        string    `json:"product_id"`
	Name             string    `json:"name"`
	PriceCents       int       `json:"price_paise"`
	AvailableStock   int       `json:"available_qty"`
	IsFlashSale      bool      `json:"is_flash_sale"`
	LastEventVersion int64     `json:"last_event_version"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// StoreProductsResponse is the canonical HTTP JSON response for GET /api/stores/{storeId}/products,
// matching api/openapi.yaml and Gateway's CatalogClient.
type StoreProductsResponse struct {
	StoreID  string        `json:"store_id"`
	Products []ProductView `json:"products"`
}

// InventoryEventDelta captures the normalized projection mutation extracted from
// an inventory.events JSON envelope.
type InventoryEventDelta struct {
	EventID           string
	EventType         string
	StoreID           string
	ProductID         string
	CorrelationID     string
	OccurredAt        time.Time
	Name              string
	PriceCents        int
	HasPrice          bool
	IsFlashSale       bool
	HasIsFlashSale    bool
	AuthoritativeStock *int
	Quantity           int
	Delta              int
	Version            int64
}

// ApplyResult reports the outcome of applying an InventoryEventDelta inside a
// single ACID Catalog database transaction.
type ApplyResult struct {
	Duplicate bool
	Stale     bool
	Applied   bool
	Product   *ProductView
}

// ValidateStoreID ensures storeID is non-empty after trimming whitespace.
// Returns ErrInvalidInput if storeID is blank.
func ValidateStoreID(storeID string) (string, error) {
	trimmed := strings.TrimSpace(storeID)
	if trimmed == "" {
		return "", fmt.Errorf("%w: store_id is required", ErrInvalidInput)
	}
	return trimmed, nil
}

// ParseInventoryEvent decodes a canonical inventory.events JSON envelope into a
// validated InventoryEventDelta. Returns ErrInvalidInput on malformed JSON or missing
// required fields, or an error wrapping ErrInvalidInput for unsupported event types.
func ParseInventoryEvent(raw []byte) (InventoryEventDelta, error) {
	var env struct {
		EventID       string          `json:"event_id"`
		EventType     string          `json:"event_type"`
		ProductID     string          `json:"product_id"`
		StoreID       string          `json:"store_id"`
		CorrelationID string          `json:"correlation_id"`
		OccurredAt    time.Time       `json:"occurred_at"`
		Payload       json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return InventoryEventDelta{}, fmt.Errorf("%w: decode envelope: %v", ErrInvalidInput, err)
	}

	delta := InventoryEventDelta{
		EventID:       strings.TrimSpace(env.EventID),
		EventType:     strings.TrimSpace(env.EventType),
		StoreID:       strings.TrimSpace(env.StoreID),
		ProductID:     strings.TrimSpace(env.ProductID),
		CorrelationID: strings.TrimSpace(env.CorrelationID),
		OccurredAt:    env.OccurredAt.UTC(),
	}

	switch delta.EventType {
	case EventTypeInventorySeeded:
		var p struct {
			StoreID        string `json:"store_id"`
			ProductID      string `json:"product_id"`
			Stock          int    `json:"stock"`
			PricePaise     int64  `json:"price_paise"`
			Name           string `json:"name"`
			IsFlashSale    *bool  `json:"is_flash_sale"`
			AvailableStock *int   `json:"available_stock"`
			Version        int64  `json:"version"`
		}
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return InventoryEventDelta{}, fmt.Errorf("%w: decode InventorySeeded: %v", ErrInvalidInput, err)
		}
		if delta.StoreID == "" {
			delta.StoreID = strings.TrimSpace(p.StoreID)
		}
		if delta.ProductID == "" {
			delta.ProductID = strings.TrimSpace(p.ProductID)
		}
		delta.Name = strings.TrimSpace(p.Name)
		if delta.Name == "" {
			delta.Name = defaultProductName
		}
		if p.PricePaise > 0 {
			delta.PriceCents = int(p.PricePaise)
			delta.HasPrice = true
		} else {
			delta.PriceCents = defaultPriceCents
		}
		if p.IsFlashSale != nil {
			delta.IsFlashSale = *p.IsFlashSale
			delta.HasIsFlashSale = true
		} else {
			delta.IsFlashSale = true
		}
		if p.AvailableStock != nil {
			v := *p.AvailableStock
			delta.AuthoritativeStock = &v
		} else {
			v := p.Stock
			delta.AuthoritativeStock = &v
		}
		delta.Version = p.Version

	case EventTypeInventoryReserved:
		var p struct {
			StoreID        string `json:"store_id"`
			ProductID      string `json:"product_id"`
			Quantity       int    `json:"quantity"`
			AvailableStock *int   `json:"available_stock"`
			Version        int64  `json:"version"`
		}
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return InventoryEventDelta{}, fmt.Errorf("%w: decode InventoryReserved: %v", ErrInvalidInput, err)
		}
		fillIDs(&delta, p.StoreID, p.ProductID)
		delta.AuthoritativeStock = p.AvailableStock
		delta.Quantity = p.Quantity
		delta.Delta = -p.Quantity
		delta.Version = p.Version

	case EventTypeInventoryConfirmed:
		var p struct {
			StoreID        string `json:"store_id"`
			ProductID      string `json:"product_id"`
			Quantity       int    `json:"quantity"`
			AvailableStock *int   `json:"available_stock"`
			Version        int64  `json:"version"`
		}
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return InventoryEventDelta{}, fmt.Errorf("%w: decode InventoryConfirmed: %v", ErrInvalidInput, err)
		}
		fillIDs(&delta, p.StoreID, p.ProductID)
		delta.AuthoritativeStock = p.AvailableStock
		delta.Quantity = p.Quantity
		delta.Delta = 0
		delta.Version = p.Version

	case EventTypeInventoryReleased, EventTypeInventoryExpired:
		var p struct {
			StoreID        string `json:"store_id"`
			ProductID      string `json:"product_id"`
			Quantity       int    `json:"quantity"`
			AvailableStock *int   `json:"available_stock"`
			Version        int64  `json:"version"`
		}
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return InventoryEventDelta{}, fmt.Errorf("%w: decode %s: %v", ErrInvalidInput, delta.EventType, err)
		}
		fillIDs(&delta, p.StoreID, p.ProductID)
		delta.AuthoritativeStock = p.AvailableStock
		delta.Delta = p.Quantity
		delta.Version = p.Version

	default:
		return InventoryEventDelta{}, fmt.Errorf("%w: unsupported event_type %q", ErrInvalidInput, delta.EventType)
	}

	if delta.EventID == "" || delta.StoreID == "" || delta.ProductID == "" {
		return InventoryEventDelta{}, fmt.Errorf("%w: event_id, store_id, and product_id are required", ErrInvalidInput)
	}
	return delta, nil
}

func fillIDs(delta *InventoryEventDelta, storeID, productID string) {
	if delta.StoreID == "" {
		delta.StoreID = strings.TrimSpace(storeID)
	}
	if delta.ProductID == "" {
		delta.ProductID = strings.TrimSpace(productID)
	}
}
