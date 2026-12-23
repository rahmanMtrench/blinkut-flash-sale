package application

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rahmanMtrench/blinkut-flash-sale/internal/gateway/domain"
)

const (
	defaultMaxActivePerProduct = 64
	defaultMaxQueueDepth       = 256
	defaultWaitTimeout         = 1500 * time.Millisecond
)

// WaitingRoomConfig configures per-product concurrency slots, bounded FIFO queue depth,
// wait timeout, and Prometheus metric registration.
type WaitingRoomConfig struct {
	MaxActivePerProduct int
	MaxQueueDepth       int
	WaitTimeout         time.Duration
	Registerer          prometheus.Registerer
}

type ticketState int

const (
	ticketPending ticketState = iota
	ticketGranted
	ticketAborted
)

type waitTicket struct {
	mu      sync.Mutex
	state   ticketState
	granted chan struct{}
}

type productRoom struct {
	activeSlots chan struct{}
	waitQueue   chan *waitTicket
	activeGauge prometheus.Gauge
	queueGauge  prometheus.Gauge
	shedTotal   prometheus.Counter
}

// WaitingRoomManager bounds concurrent POST /api/cart/reserve requests per product using
// an active semaphore channel, a bounded FIFO waitQueue, and a dispatcher goroutine per room.
// Calling Close(ctx) cleanly drains and stops all room dispatchers with zero goroutine leaks.
type WaitingRoomManager struct {
	cfg         WaitingRoomConfig
	activeGauge prometheus.Gauge
	queueGauge  prometheus.Gauge
	shedTotal   prometheus.Counter

	mu     sync.RWMutex
	closed bool
	rooms  map[string]*productRoom

	stopCtx    context.Context
	stopCancel context.CancelFunc
	wg         sync.WaitGroup
}

// NewWaitingRoomManager constructs a WaitingRoomManager and registers Prometheus metrics
// (waiting_room_active_slots, waiting_room_queue_depth, waiting_room_load_shed_total).
func NewWaitingRoomManager(cfg WaitingRoomConfig) (*WaitingRoomManager, error) {
	if cfg.MaxActivePerProduct <= 0 {
		cfg.MaxActivePerProduct = defaultMaxActivePerProduct
	}
	if cfg.MaxQueueDepth <= 0 {
		cfg.MaxQueueDepth = defaultMaxQueueDepth
	}
	if cfg.WaitTimeout <= 0 {
		cfg.WaitTimeout = defaultWaitTimeout
	}
	if cfg.Registerer == nil {
		cfg.Registerer = prometheus.DefaultRegisterer
	}

	activeGauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "waiting_room_active_slots",
		Help: "Number of active reservation slots currently held across waiting rooms.",
	})
	queueGauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "waiting_room_queue_depth",
		Help: "Number of requests currently queued in waiting room FIFO channels.",
	})
	shedTotal := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "waiting_room_load_shed_total",
		Help: "Total number of requests shed (429) due to full waiting room queue or timeout.",
	})

	for _, col := range []prometheus.Collector{activeGauge, queueGauge, shedTotal} {
		if err := cfg.Registerer.Register(col); err != nil {
			var already prometheus.AlreadyRegisteredError
			if !errors.As(err, &already) {
				return nil, fmt.Errorf("waiting_room: register metric: %w", err)
			}
		}
	}

	stopCtx, stopCancel := context.WithCancel(context.Background())
	return &WaitingRoomManager{
		cfg:         cfg,
		activeGauge: activeGauge,
		queueGauge:  queueGauge,
		shedTotal:   shedTotal,
		rooms:       make(map[string]*productRoom),
		stopCtx:     stopCtx,
		stopCancel:  stopCancel,
	}, nil
}

// Acquire obtains an active reservation slot for productID, queueing FIFO in waitQueue
// up to WaitTimeout if all activeSlots are currently busy.
// Returns a release callback (which MUST be called once downstream finishes) or
// domain.ErrWaitingRoomShed when waitQueue is full or WaitTimeout elapses.
func (m *WaitingRoomManager) Acquire(ctx context.Context, productID string) (func(), error) {
	if productID == "" {
		productID = "default"
	}
	room, err := m.getOrCreateRoom(productID)
	if err != nil {
		return nil, err
	}

	// Fast path when no FIFO backlog exists and an active slot is immediately available.
	if len(room.waitQueue) == 0 {
		select {
		case room.activeSlots <- struct{}{}:
			room.activeGauge.Inc()
			return m.makeRelease(room), nil
		default:
		}
	}

	ticket := &waitTicket{
		state:   ticketPending,
		granted: make(chan struct{}),
	}

	select {
	case room.waitQueue <- ticket:
		room.queueGauge.Inc()
	default:
		room.shedTotal.Inc()
		return nil, domain.ErrWaitingRoomShed
	}

	timer := time.NewTimer(m.cfg.WaitTimeout)
	defer timer.Stop()

	select {
	case <-ticket.granted:
		return m.makeRelease(room), nil
	case <-timer.C:
		ticket.mu.Lock()
		if ticket.state == ticketGranted {
			ticket.mu.Unlock()
			<-ticket.granted
			return m.makeRelease(room), nil
		}
		ticket.state = ticketAborted
		ticket.mu.Unlock()
		room.shedTotal.Inc()
		return nil, domain.ErrWaitingRoomShed
	case <-ctx.Done():
		ticket.mu.Lock()
		if ticket.state == ticketGranted {
			ticket.mu.Unlock()
			<-ticket.granted
			return m.makeRelease(room), nil
		}
		ticket.state = ticketAborted
		ticket.mu.Unlock()
		return nil, ctx.Err()
	case <-m.stopCtx.Done():
		ticket.mu.Lock()
		if ticket.state == ticketGranted {
			ticket.mu.Unlock()
			<-ticket.granted
			return m.makeRelease(room), nil
		}
		ticket.state = ticketAborted
		ticket.mu.Unlock()
		return nil, domain.ErrWaitingRoomShed
	}
}

// Close shuts down all room dispatcher goroutines and waits for them to exit cleanly.
func (m *WaitingRoomManager) Close(ctx context.Context) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	m.stopCancel()
	m.mu.Unlock()

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *WaitingRoomManager) makeRelease(room *productRoom) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			<-room.activeSlots
			room.activeGauge.Dec()
		})
	}
}

func (m *WaitingRoomManager) getOrCreateRoom(productID string) (*productRoom, error) {
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, domain.ErrWaitingRoomShed
	}
	r, ok := m.rooms[productID]
	m.mu.RUnlock()
	if ok {
		return r, nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, domain.ErrWaitingRoomShed
	}
	if r, ok := m.rooms[productID]; ok {
		return r, nil
	}

	r = &productRoom{
		activeSlots: make(chan struct{}, m.cfg.MaxActivePerProduct),
		waitQueue:   make(chan *waitTicket, m.cfg.MaxQueueDepth),
		activeGauge: m.activeGauge,
		queueGauge:  m.queueGauge,
		shedTotal:   m.shedTotal,
	}
	m.rooms[productID] = r

	m.wg.Add(1)
	go m.runDispatcher(r)
	return r, nil
}

func (m *WaitingRoomManager) runDispatcher(room *productRoom) {
	defer m.wg.Done()
	for {
		var ticket *waitTicket
		select {
		case <-m.stopCtx.Done():
			return
		case ticket = <-room.waitQueue:
			room.queueGauge.Dec()
		}

		ticket.mu.Lock()
		aborted := ticket.state == ticketAborted
		ticket.mu.Unlock()
		if aborted {
			continue
		}

		select {
		case <-m.stopCtx.Done():
			return
		case room.activeSlots <- struct{}{}:
			room.activeGauge.Inc()
		}

		ticket.mu.Lock()
		if ticket.state == ticketAborted {
			// Caller timed out/canceled while waiting for slot; release immediately.
			ticket.mu.Unlock()
			<-room.activeSlots
			room.activeGauge.Dec()
			continue
		}
		ticket.state = ticketGranted
		close(ticket.granted)
		ticket.mu.Unlock()
	}
}
