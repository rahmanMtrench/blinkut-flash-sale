package application

import (
	"context"
	"math"
	"sort"
	"sync"
	"time"
)

const (
	defaultVelocityWindow        = 5 * time.Minute
	defaultStockoutHorizonMin    = 30.0
	defaultRestockTargetMin      = 60.0
	defaultVelocityChannelSize   = 1024
)

// VelocityEvent records a sales/reservation event or stock update for rolling burn-rate tracking.
type VelocityEvent struct {
	StoreID        string
	ProductID      string
	Quantity       int
	AvailableStock int
	StockOnly      bool
	OccurredAt     time.Time
}

// RestockSuggestion describes a product projected to stock out within the configured horizon.
type RestockSuggestion struct {
	StoreID               string  `json:"store_id"`
	ProductID             string  `json:"product_id"`
	CurrentStock          int     `json:"current_stock"`
	VelocityPerMin        float64 `json:"velocity_per_min"`
	UnitsPerMinute        float64 `json:"units_per_minute"`
	EstimatedStockoutMin  float64 `json:"estimated_stockout_minutes"`
	MinutesUntilStockout  float64 `json:"minutes_until_stockout"`
	RecommendedRestockQty int     `json:"recommended_restock_qty"`
	Urgency               string  `json:"urgency"`
}

// RestockSuggestionsResponse is the HTTP JSON payload for GET /api/analytics/restock-suggestions.
type RestockSuggestionsResponse struct {
	GeneratedAt time.Time           `json:"generated_at"`
	Suggestions []RestockSuggestion `json:"suggestions"`
}

// VelocityConfig configures the rolling window, stockout threshold, and channel capacity.
type VelocityConfig struct {
	Window               time.Duration
	HorizonMinutes       float64
	RestockTargetMinutes float64
	ChannelSize          int
	Now                  func() time.Time
}

// VelocityRecorder is the minimal non-blocking ingestion contract used by Projector.
type VelocityRecorder interface {
	Record(evt VelocityEvent)
}

type saleSample struct {
	at  time.Time
	qty int
}

type skuKey struct {
	storeID   string
	productID string
}

type skuSeries struct {
	availableStock int
	samples        []saleSample
}

// VelocityTracker aggregates rolling 5-minute sales velocity per (store_id, product_id)
// from a non-blocking buffered channel without stalling Kafka offset commits.
// Safe for concurrent use by multiple goroutines.
type VelocityTracker struct {
	cfg       VelocityConfig
	eventsCh  chan VelocityEvent
	mu        sync.RWMutex
	closed    bool
	series    map[skuKey]*skuSeries
	wg        sync.WaitGroup
	startOnce sync.Once
	closeOnce sync.Once
}

// NewVelocityTracker constructs a VelocityTracker with safe defaults.
func NewVelocityTracker(cfg VelocityConfig) *VelocityTracker {
	if cfg.Window <= 0 {
		cfg.Window = defaultVelocityWindow
	}
	if cfg.HorizonMinutes <= 0 {
		cfg.HorizonMinutes = defaultStockoutHorizonMin
	}
	if cfg.RestockTargetMinutes <= 0 {
		cfg.RestockTargetMinutes = defaultRestockTargetMin
	}
	if cfg.ChannelSize <= 0 {
		cfg.ChannelSize = defaultVelocityChannelSize
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	return &VelocityTracker{
		cfg:      cfg,
		eventsCh: make(chan VelocityEvent, cfg.ChannelSize),
		series:   make(map[skuKey]*skuSeries),
	}
}

// Start launches the background aggregator goroutine draining eventsCh until Drain is called.
func (t *VelocityTracker) Start(ctx context.Context) {
	t.startOnce.Do(func() {
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			for {
				select {
				case evt, ok := <-t.eventsCh:
					if !ok {
						return
					}
					t.applyEvent(evt)
				case <-ctx.Done():
					// Drain any remaining buffered events before exiting cleanly.
					for {
						select {
						case evt, ok := <-t.eventsCh:
							if !ok {
								return
							}
							t.applyEvent(evt)
						default:
							return
						}
					}
				}
			}
		}()
	})
}

// Drain closes the ingestion channel once and waits for the worker goroutine to exit.
func (t *VelocityTracker) Drain(ctx context.Context) error {
	t.closeOnce.Do(func() {
		t.mu.Lock()
		t.closed = true
		close(t.eventsCh)
		t.mu.Unlock()
	})
	done := make(chan struct{})
	go func() {
		t.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Record enqueues evt onto the buffered channel without blocking the caller.
func (t *VelocityTracker) Record(evt VelocityEvent) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.closed {
		return
	}
	select {
	case t.eventsCh <- evt:
	default:
	}
}

func (t *VelocityTracker) applyEvent(evt VelocityEvent) {
	if evt.StoreID == "" || evt.ProductID == "" {
		return
	}
	ts := evt.OccurredAt.UTC()
	if ts.IsZero() {
		ts = t.cfg.Now().UTC()
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	k := skuKey{storeID: evt.StoreID, productID: evt.ProductID}
	s, ok := t.series[k]
	if !ok {
		s = &skuSeries{}
		t.series[k] = s
	}
	s.availableStock = evt.AvailableStock
	if !evt.StockOnly && evt.Quantity > 0 {
		s.samples = append(s.samples, saleSample{at: ts, qty: evt.Quantity})
	}
}

// Suggestions evaluates all tracked SKUs at time now and returns those projected to
// stock out within HorizonMinutes (default 30m), sorted by urgency and ETA ascending.
func (t *VelocityTracker) Suggestions(now time.Time) []RestockSuggestion {
	if now.IsZero() {
		now = t.cfg.Now().UTC()
	}
	cutoff := now.Add(-t.cfg.Window)
	windowMinutes := t.cfg.Window.Minutes()
	if windowMinutes <= 0 {
		windowMinutes = 5.0
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	out := make([]RestockSuggestion, 0)
	for k, s := range t.series {
		// Prune expired samples outside the rolling window.
		kept := s.samples[:0]
		totalQty := 0
		for _, sample := range s.samples {
			if !sample.at.Before(cutoff) && !sample.at.After(now) {
				kept = append(kept, sample)
				totalQty += sample.qty
			}
		}
		s.samples = kept

		if totalQty <= 0 {
			continue
		}

		unitsPerMin := float64(totalQty) / windowMinutes
		etaMin := float64(s.availableStock) / unitsPerMin
		if etaMin > t.cfg.HorizonMinutes {
			continue
		}

		recQty := int(math.Ceil(unitsPerMin * t.cfg.RestockTargetMinutes))
		if recQty < 1 {
			recQty = 1
		}

		roundedRate := math.Round(unitsPerMin*100) / 100
		roundedETA := math.Round(etaMin*100) / 100

		out = append(out, RestockSuggestion{
			StoreID:               k.storeID,
			ProductID:             k.productID,
			CurrentStock:          s.availableStock,
			VelocityPerMin:        roundedRate,
			UnitsPerMinute:        roundedRate,
			EstimatedStockoutMin:  roundedETA,
			MinutesUntilStockout:  roundedETA,
			RecommendedRestockQty: recQty,
			Urgency:               classifyUrgency(etaMin),
		})
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].MinutesUntilStockout != out[j].MinutesUntilStockout {
			return out[i].MinutesUntilStockout < out[j].MinutesUntilStockout
		}
		if out[i].StoreID != out[j].StoreID {
			return out[i].StoreID < out[j].StoreID
		}
		return out[i].ProductID < out[j].ProductID
	})
	return out
}

func classifyUrgency(etaMin float64) string {
	switch {
	case etaMin <= 10.0:
		return "CRITICAL"
	case etaMin <= 20.0:
		return "HIGH"
	default:
		return "WATCH"
	}
}
